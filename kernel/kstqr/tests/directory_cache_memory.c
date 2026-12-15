/* SPDX-License-Identifier: GPL-3.0-only */
#define _POSIX_C_SOURCE 200809L
#include <assert.h>
#include <errno.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
typedef uint8_t u8;
typedef uint64_t u64;
typedef struct {
	u8 bytes[32];
} stqr_object_id;
typedef struct {
	u8 bytes[16];
} stqr_id;
typedef struct {
	stqr_id subscription;
	u64 cursor;
} stqr_proof;
typedef struct {
	u64 length;
	stqr_proof proof;
} stqr_info;
struct ks_entry {
	stqr_object_id id;
	char name[256];
	u8 kind;
};
struct ks_node {
	stqr_object_id identity, guard;
	unsigned kind, depth;
	bool inherited, lower, removed;
	void *view;
	u64 size;
	u8 head_digest[32];
};
struct cached_inode {
	stqr_object_id id;
	void *raw;
	size_t size;
	stqr_info info;
	stqr_id subscription;
	u64 cursor;
	struct ks_entry *directory;
	size_t directory_count;
	u8 directory_head[32];
	bool valid, ready, loading;
	int lru;
};
struct ks_cache {
	pthread_mutex_t lock;
	struct cached_inode *entry;
	bool available;
	size_t bytes;
	int lru;
};
struct ks_fs {
	struct ks_cache *cache;
	size_t cache_budget;
};
#define READ_ONCE(x) (x)
#define KS_DIR_LIMIT (16U << 20)
#define GFP_NOFS 0
#define min(a, b) ((a) < (b) ? (a) : (b))
#define mutex_lock pthread_mutex_lock
#define mutex_unlock pthread_mutex_unlock
#define list_move_tail(a, b) ((void)(a), (void)(b))
static size_t alloc_bytes, alloc_calls, large_frees;
static bool fail_large;
static void *sq_alloc(size_t n)
{
	if (fail_large && n >= 65536)
		return NULL;
	size_t *h = calloc(1, sizeof(size_t) + (n ? n : 1));
	if (!h)
		return NULL;
	*h = n;
	alloc_bytes += n;
	alloc_calls++;
	return h + 1;
}
static void sq_free(void *p)
{
	if (p)
		free((size_t *)p - 1);
}
static void kfree(void *p)
{
	if (p)
		assert(*((size_t *)p - 1) < 65536);
	sq_free(p);
}
/* The old contiguous allocator deliberately models the reported failure. */
static void *kmemdup(const void *p, size_t n, int flags)
{
	(void)flags;
	if (n >= 65536)
		return NULL;
	void *q = sq_alloc(n);
	if (q)
		memcpy(q, p, n);
	return q;
}
static struct cached_inode *find(struct ks_cache *c, stqr_object_id id)
{
	return c->entry && !memcmp(c->entry->id.bytes, id.bytes, 32) ? c->entry : NULL;
}
static bool zero(const void *p, size_t n)
{
	const u8 *b = p;
	while (n--)
		if (*b++)
			return false;
	return true;
}
static bool nullid(stqr_object_id id) { return zero(id.bytes, 32); }
static int sq_hash(unsigned bits, const void *p, size_t n, u8 *out)
{
	assert(bits == 256 && n == 32);
	memcpy(out, p, 32);
	return 0;
}
struct buf {
	u8 *p;
	size_t n, at;
	int err;
};
static const u8 *take(struct buf *b, size_t n)
{
	if (b->err || n > b->n - b->at) {
		b->err = -EUCLEAN;
		return NULL;
	}
	const u8 *p = b->p + b->at;
	b->at += n;
	return p;
}
static u64 readnum(struct buf *b, unsigned n)
{
	const u8 *p = take(b, n);
	u64 x = 0;
	if (p)
		for (unsigned i = 0; i < n; i++)
			x |= (u64)p[i] << (8 * i);
	return x;
}
static const u8 *readblob(struct buf *b, size_t *n)
{
	*n = readnum(b, 2);
	return take(b, *n);
}
static int done(struct buf *b) { return b->err ? b->err : b->at == b->n ? 0 : -EUCLEAN; }
static void drop(struct buf *b) { sq_free(b->p); }
static bool valid_name(const char *n) { return *n && !strchr(n, '/'); }
static u8 current_head[32], body[128];
static size_t body_size;
static int read_error, guard_error;
static unsigned guarded_reads;
static int get_object(struct ks_fs *f, stqr_object_id id, void **p, size_t *n, stqr_info *info)
{
	(void)id;
	(void)info;
	if (guard_error)
		return guard_error;
	*n = 32;
	*p = sq_alloc(32);
	if (!*p)
		return -ENOMEM;
	pthread_mutex_lock(&f->cache->lock);
	memcpy(*p, current_head, 32);
	pthread_mutex_unlock(&f->cache->lock);
	guarded_reads++;
	return 0;
}
static int ks_read_observed(struct ks_fs *f, const struct ks_node *n, void *p, size_t z, u64 off,
			    u8 *h)
{
	(void)f;
	(void)n;
	assert(!off && z == body_size);
	if (read_error)
		return read_error;
	memcpy(p, body, z);
	memcpy(h, current_head, 32);
	return 0;
}
struct ks_snapshot {stqr_object_id id;void *raw;size_t raw_len;stqr_info info;struct ks_node node;};
static int raw_cache_error, raw_cache_calls, forgets;
static int copy_entry(struct ks_cache *,struct cached_inode *,void **,size_t *,stqr_info *);
static int ks_cache_get(struct ks_fs*f,stqr_object_id id,void**p,size_t*n,stqr_info*i){raw_cache_calls++;if(raw_cache_error)return raw_cache_error;return copy_entry(f->cache,find(f->cache,id),p,n,i);}
#include "directory_cache_actual.h"
#include "directory_objects_actual.h"
static int ks_cache_peek(struct ks_fs*f,stqr_object_id id,void**p,size_t*n,stqr_info*i){return ks_cache_get(f,id,p,n,i);}
static void ks_cache_forget(struct ks_fs*f,stqr_object_id id){(void)f;(void)id;forgets++;}
#include "snapshot_fetch_actual.h"
static void make_body(const char *name)
{
	size_t n = strlen(name);
	memset(body, 0, sizeof(body));
	memcpy(body, "STDR\1\0", 6);
	body[6] = 1;
	body[14] = (u8)n;
	memcpy(body + 16, name, n);
	body[16 + n] = 91;
	body_size = 16 + n + 32;
}
static struct ks_fs fs;
static struct ks_cache cache;
static struct cached_inode entry;
static struct ks_node node;
static void install(void)
{
	entry.valid = entry.ready = true;
	entry.loading = false;
	cache.available = true;
	entry.id = node.identity;
	entry.raw = sq_alloc(32);
	entry.size = 32;
	memcpy(entry.raw, current_head, 32);
	cache.bytes = sizeof(entry) + 32;
	cache.entry = &entry;
}
static void populate(size_t count)
{
	struct ks_entry *a = sq_alloc((count + 1) * sizeof(*a));
	assert(a);
	for (size_t i = 0; i < count; i++) {
		snprintf(a[i].name, 256, "name-%06zu", i);
		a[i].id.bytes[0] = (u8)(i % 250 + 1);
	}
	ks_cache_directory_put(&fs, &node, a, count);
	sq_free(a);
	assert(entry.directory && entry.directory_count == count);
}
static void cleanup(void)
{
	discard_directory(&cache, &entry);
	sq_free(entry.raw);
	entry.raw = NULL;
}
static void *invalidate(void *arg)
{
	(void)arg;
	pthread_mutex_lock(&cache.lock);
	discard_directory(&cache, &entry);
	entry.valid = false;
	pthread_mutex_unlock(&cache.lock);
	return NULL;
}
int main(void)
{
	setvbuf(stdout, NULL, _IONBF, 0);
	pthread_mutex_init(&cache.lock, NULL);
	fs.cache = &cache;
	fs.cache_budget = 2U << 20;
	node.kind = 2;
	node.depth = 1;
	node.identity.bytes[0] = 1;
	current_head[0] = 7;
	memcpy(node.head_digest, current_head, 32);
	make_body("name-000100");
	node.size = body_size;
	install();
	populate(512);
	size_t start = alloc_bytes;
	unsigned reads = guarded_reads;
	for (unsigned i = 0; i < 100; i++) {
		stqr_object_id id;
		bool found = false;
		assert(!ks_directory_lookup(&fs, &node, "name-000100", 11, &id, &found) && found &&
		       id.bytes[0] == 101);
	}
	size_t warmed = alloc_bytes - start;
	printf("LOOKUP_COPY warmed_bytes=%zu old_decoded_copy_bytes=%zu lookups=100\n", warmed,
	       100 * (512 + 1) * sizeof(struct ks_entry));
#ifndef UNSAFE_GUARD_CONTROL
	assert(warmed == 100 * 32 && guarded_reads == reads + 100);
#else
	(void)reads;
#endif /* IDs borrowed, exact head guards retained. */
#ifndef UNSAFE_GUARD_CONTROL
	/* Compare the old owned-copy path with the actual overlay point lookup
	 * against the same immutable directory, including negative bindings. */
	size_t before = alloc_bytes;
	unsigned guards = guarded_reads;
	for (unsigned i = 0; i < 100; i++) {
		struct ks_entry *copy;
		size_t count;
		assert(!ks_directory(&fs, &node, &copy, &count) && count == 512);
		sq_free(copy);
	}
	size_t copied = alloc_bytes - before;
	unsigned old_reads = guarded_reads - guards;
	before = alloc_bytes;
	guards = guarded_reads;
	stqr_object_id child;
	for (unsigned i = 0; i < 100; i++) {
		if (i & 1)
			assert(ov_lower_child(&fs, &node, "missing", &child) == -ENOENT);
		else
			assert(!ov_lower_child(&fs, &node, "name-000100", &child) && child.bytes[0] == 101);
	}
	printf("OVERLAY_LOOKUP bytes=%zu/%zu guards=%u/%u\n", copied, alloc_bytes - before,
	       old_reads, guarded_reads - guards);
	assert(alloc_bytes - before == 100 * 32 && old_reads == 100 && guarded_reads - guards == 100);
	guard_error = -ENOENT;
	assert(ov_lower_child(&fs, &node, "missing", &child) == -EIO);
	guard_error = 0;
#endif
	struct ks_entry *out = NULL;
	size_t count = 0;
	assert(!ks_cache_directory_get(&fs, &node, &out, &count) && count == 512);
	out[0].name[0] = 'X';
	assert(entry.directory[0].name[0] == 'n');
	sq_free(out); /* mutable callers own copies */
	fail_large = true;
#ifndef OPTIONAL_ERROR_CONTROL
	assert(ks_cache_directory_get(&fs, &node, &out, &count) == -ENODATA);
#endif
	read_error = -EIO;
	assert(ks_directory(&fs, &node, &out, &count) ==
	       -EIO); /* optional failure falls through; real error retained */
	read_error = 0;
	assert(!ks_directory(&fs, &node, &out, &count) && count == 1);
	sq_free(out);
	fail_large = false;
	void *oldraw = entry.raw;
	size_t oldsize = entry.size;
	entry.size = 128U << 10;
	entry.raw = sq_alloc(entry.size);
	assert(entry.raw);
	memset(entry.raw, 71, entry.size);
	void *raw = NULL;
	size_t n = 0;
	stqr_info info;
	assert(!copy_entry(&cache, &entry, &raw, &n, &info) && n == entry.size &&
	       ((u8 *)raw)[n - 1] == 71);
	sq_free(raw);
	sq_free(entry.raw);
	entry.raw = oldraw;
	entry.size = oldsize;
	assert(!copy_entry(&cache, &entry, &raw, &n, &info) && n == 32);
	sq_free(raw);
	/* Actual snapshot caller falls back ONLY for optional cache-copy failure. */
	raw_cache_error=-ENOMEM;
	struct ks_snapshot snapshot;
	assert(!snapshot_fetch(&fs,node.identity,&snapshot));sq_free(snapshot.raw);
	guard_error=-EIO;assert(snapshot_fetch(&fs,node.identity,&snapshot)==-EIO);
	guard_error=-ENOMEM;assert(snapshot_fetch(&fs,node.identity,&snapshot)==-ENOMEM);
	guard_error=0;
	int before_forget=forgets;
	assert(!ks_validate_open_cache(&fs,node.identity)&&forgets==before_forget+1);
	guard_error=-EIO;assert(ks_validate_open_cache(&fs,node.identity)==-EIO);
	guard_error=0;raw_cache_error=-EACCES;
	assert(snapshot_fetch(&fs,node.identity,&snapshot)==-EACCES);
	raw_cache_error=0;
	/* Cached absence cannot survive a changed owner head. Full read resolves the new name. */
	current_head[0]++;
	stqr_object_id id;
	bool found = false;
	assert(!ks_directory_lookup(&fs, &node, "new-child", 9, &id, &found) &&
	       !found); /* body currently another name */
	make_body("new-child");
	node.size = body_size;
	assert(!ks_directory_lookup(&fs, &node, "new-child", 9, &id, &found) && found &&
	       id.bytes[0] == 91);
	guard_error = -EACCES;
	assert(ks_directory_lookup(&fs, &node, "new-child", 9, &id, &found) == -EACCES && !found);
	guard_error = 0;
	cache.available = false;
	read_error = -EIO;
	assert(ks_directory_lookup(&fs, &node, "new-child", 9, &id, &found) == -EIO);
	read_error = 0;
	cache.available = true;
	/* Nonterminated qstr suffix must not match a longer name. */
	current_head[0] = 7;
	make_body("name-000100");
	node.size = body_size;
	assert(!ks_directory_lookup(&fs, &node, "name-000100/suffix", 11, &id, &found) && found);
	assert(!ks_directory_lookup(&fs, &node, "name-00010", 10, &id, &found) && !found);
	/* Failed optional admission consumes no budget and never certifies data. */
	struct ks_entry *saved = sq_alloc((512 + 1) * sizeof(*saved));
	assert(saved);
	memcpy(saved, entry.directory, (512 + 1) * sizeof(*saved));
	discard_directory(&cache, &entry);
	size_t before_budget = cache.bytes;
	fail_large = true;
	ks_cache_directory_put(&fs, &node, saved, 512);
	assert(!entry.directory && cache.bytes == before_budget);
	fail_large = false;
	sq_free(saved);
	populate(512);
	/* A real invalidation retires the blob under the search lock; concurrent borrowed searches
	 * never escape it. */
	pthread_t t;
	assert(!pthread_create(&t, NULL, invalidate, NULL));
	for (unsigned i = 0; i < 100; i++) {
		int err = ks_directory_lookup(&fs, &node, "name-000100", 11, &id, &found);
		assert(!err && found);
	}
	assert(!pthread_join(t, NULL));
	assert(!entry.directory && !entry.valid);
	cleanup();
	assert(cache.bytes == sizeof(entry) + 32);
	(void)large_frees;
	puts("DIRECTORY_CACHE_MEMORY_PASS");
	return 0;
}
