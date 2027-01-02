// SPDX-License-Identifier: GPL-3.0-only
#include "kstqr.h"
#include "port.h"
#include <linux/delay.h>
#include <linux/completion.h>
#include <linux/hashtable.h>
#include <linux/kthread.h>
#include <linux/slab.h>
#include <linux/mm.h>
#include <linux/version.h>
#include <linux/fsnotify.h>
#include "adaptive.h"
/* Retained inode descriptors, raw snapshots and decoded directories share
 * metadata_cache_bytes. Hash bucket count is unrelated to entry admission.
 * SDK subscription bookkeeping is separately owned by the connection. */
struct cached_inode {
	struct hlist_node hash, subscription_hash;
	struct list_head lru;
	stqr_object_id id;
	stqr_id subscription;
	stqr_info info;
	u64 cursor;
	void *raw;
	size_t size;
	struct ks_entry *directory;
	size_t directory_count;
	u8 directory_head[32];
	bool valid, ready, early, loading;
};
struct ks_cache {
	struct ks_fs *fs;
	struct mutex lock, wire;
	DECLARE_HASHTABLE(objects, 8);
	DECLARE_HASHTABLE(subscriptions, 8);
	struct list_head lru;
	stqr_client *client;
	struct task_struct *reader;
	struct delayed_work resize;
	u64 last_misses;
	size_t bytes;
	unsigned count;
	bool available, shared;
	struct workqueue_struct *notices;
	struct list_head writers;
	size_t pending;
};
static struct mutex *cache_wire(struct ks_cache *c)
{
 return c->shared ? &c->fs->rpc[0].lock : &c->wire;
}
struct ks_subscribe_result {
 struct completion done;
 int error;
 void *data;
 size_t size;
 stqr_info info;
};
static void subscribe_completed(void *arg,int error,int status,void *data,size_t size,const stqr_info *info)
{
 struct ks_subscribe_result *r=arg;(void)status;
 r->error=error;r->data=data;r->size=size;if(info)r->info=*info;complete(&r->done);
}
static u32 object_hash(stqr_object_id id)
{
	return (u32)id.bytes[0] | (u32)id.bytes[9] << 8 | (u32)id.bytes[18] << 16 |
	       (u32)id.bytes[31] << 24;
}
static u32 subscription_hash(stqr_id id)
{
	return (u32)id.bytes[0] | (u32)id.bytes[5] << 8 | (u32)id.bytes[10] << 16 |
	       (u32)id.bytes[15] << 24;
}
static struct cached_inode *find(struct ks_cache *c, stqr_object_id id)
{
	struct cached_inode *e;
	hash_for_each_possible(c->objects, e, hash,
			       object_hash(id)) if (!memcmp(e->id.bytes, id.bytes, 32)) return e;
	return NULL;
}
static void discard_directory(struct ks_cache *c, struct cached_inode *e)
{
	if (!e->directory)
		return;
	c->bytes -= (e->directory_count + 1) * sizeof(*e->directory);
	sq_free(e->directory);
	e->directory = NULL;
	e->directory_count = 0;
}
static void discard_data(struct ks_cache *c, struct cached_inode *e)
{
	discard_directory(c, e);
	c->bytes -= e->size;
	sq_free(e->raw);
	e->raw = NULL;
	e->size = 0;
	e->valid = false;
}
#ifdef CONFIG_FSNOTIFY
/* Only a live one-shot INVALIDATE can start a comparison. Neither eviction,
 * reconnect nor the VFS invalidation queue carries evidence of a write. */
struct ks_notice {
	struct work_struct work;
	struct ks_cache *cache;
	stqr_object_id id;
	void *raw;
	size_t size, count, charge;
	struct ks_entry *directory;
	unsigned writers;
	u32 local_mask;
};
static bool watched(struct ks_cache *c)
{
	if (!c->notices || c->fs->lower || c->fs->parent || READ_ONCE(c->fs->stopping))
		return false;
#if LINUX_VERSION_CODE >= KERNEL_VERSION(7, 0, 0)
	return fsnotify_sb_has_watchers(c->fs->sb);
#elif LINUX_VERSION_CODE < KERNEL_VERSION(6, 9, 0)
	return atomic_long_read(&c->fs->sb->s_fsnotify_connectors);
#else
	return true;
#endif
}
static void release_notice(struct ks_notice *n)
{
	n->cache->pending -= n->charge;
	sq_free(n->raw);
	sq_free(n->directory);
	kfree(n);
}
static void compare_notice(struct work_struct *work)
{
	struct ks_notice *n = container_of(work, struct ks_notice, work);
	struct ks_cache *c = n->cache;

	ks_notify_change(c->fs, n->id, n->raw, n->size, n->directory, n->count, n->local_mask);
	mutex_lock(&c->lock);
	release_notice(n);
	mutex_unlock(&c->lock);
}
/* Transfer the retiring image, never copy it under the wire lock. Bound the
 * backlog independently of how often the LRU refills during a write burst. */
static void notice_change(struct ks_cache *c, struct cached_inode *e)
{
	struct ks_notify_writer *w;
	struct ks_notice *n;
	size_t charge = sizeof(*n) + e->size;
	if (!e->valid || !watched(c) || e->size < 4 || !memcmp(e->raw, "STFL", 4))
		return;
	if (e->directory)
		charge += (e->directory_count + 1) * sizeof(*e->directory);
	if (c->pending + charge > c->fs->cache_budget)
		return;
	n = kzalloc(sizeof(*n), GFP_NOFS);
	if (!n)
		return;
	INIT_WORK(&n->work, compare_notice);
	n->cache = c;
	n->id = e->id;
	n->raw = e->raw;
	n->size = e->size;
	n->directory = e->directory;
	n->count = e->directory_count;
	n->charge = charge;
	c->pending += charge;
	c->bytes -= charge - sizeof(*n);
	e->raw = NULL;
	e->size = 0;
	e->directory = NULL;
	e->directory_count = 0;
	/* On an ordered connection our own push precedes the CAS reply.
	 * Wait for its outcome without ever blocking the socket reader. */
	list_for_each_entry(w, &c->writers, link) {
		if (!w->notice && !memcmp(w->id.bytes, e->id.bytes, 32)) {
			w->notice = n;
			n->writers++;
		}
	}
	if (!n->writers)
		queue_work(c->notices, &n->work);
}
void ks_notify_complete(struct ks_fs *f, struct ks_notify_writer *w, bool success,
			const void *before, size_t before_size, const void *after, size_t after_size)
{
	struct ks_cache *c = f->cache;
	struct ks_notice *n;
	mutex_lock(&c->lock);
	list_del(&w->link);
	n = w->notice;
	if (n) {
		/* A local data write can overlap a remote chmod before comparison.
		 * Suppress only the event classes our successful CAS actually changed;
		 * marking the entire invalidation local would swallow the remote edit. */
		if (success)
			n->local_mask |= ks_notify_local_mask(w->id, before, before_size, after, after_size);
		if (!--n->writers) {
			if (c->notices)
				queue_work(c->notices, &n->work);
			else
				release_notice(n);
		}
	}
	mutex_unlock(&c->lock);
}
void ks_notify_stop(struct ks_fs *f)
{
	struct ks_cache *c = f->cache;
	struct workqueue_struct *q;
	if (!c)
		return;
	mutex_lock(&c->lock);
	q = c->notices;
	c->notices = NULL;
	mutex_unlock(&c->lock);
	if (q)
		destroy_workqueue(q);
}
#else
void ks_notify_complete(struct ks_fs *f, struct ks_notify_writer *w, bool success,
			const void *before, size_t before_size, const void *after, size_t after_size) {}
void ks_notify_stop(struct ks_fs *f) {}
static void notice_change(struct ks_cache *c, struct cached_inode *e) {}
#endif
/* Runs under wire serialization, and takes only the data lock. Never waits for
 * a folio or calls the native RPC pool while processing a notification. */
static void update(void *arg, const stqr_update *u)
{
	struct ks_cache *c = arg;
	struct cached_inode *e;
	mutex_lock(&c->lock);
	if (!u) {
		/* Every entry has one unique SID and one loading lifetime. Marking
		 * that lifetime early permanently rejects an ACK started before loss,
		 * even if another fresh subscription restores availability first. */
		list_for_each_entry(e, &c->lru, lru) {
			e->early = true;
			discard_data(c, e);
		}
		c->available = false;
		ks_queue_invalidation(c->fs, NULL);
		goto out;
	}
	hash_for_each_possible(c->subscriptions, e, subscription_hash,
			       subscription_hash(u->subscription))
		if (!memcmp(e->subscription.bytes, u->subscription.bytes, 16))
	{
		if (!e->ready) {
			e->early = true;
			goto out;
		}
		/* INVALIDATE is one-shot. Never install data from a push. */
		if (u->change == STQR_UPDATE_INVALIDATED)
			notice_change(c, e);
		discard_data(c, e);
		ks_queue_invalidation(c->fs, &e->id);
		break;
	}
out:
	mutex_unlock(&c->lock);
}
/* Caller holds wire. Forget the unique ID locally before submitting the
 * no-reply retirement. Late updates find no entry, so cache eviction needs no
 * unsubscribe barrier and must not wait for a round trip under VFS locks. */
static void remove_entry(struct ks_cache *c, struct cached_inode *e, bool known_absent)
{
	stqr_id sid = e->subscription;
	stqr_object_id id = e->id;
	bool invalidate;
	mutex_lock(&c->lock);
	/* Only a confirmed missing-object probe can be quiet: it never supplied
	 * coverage for mapped bytes. A successful snapshot rejected for budget,
	 * a transport failure, or any ready/early-notified entry must still
	 * invalidate. Otherwise a later mmap fault could reuse an obsolete size. */
	invalidate = !known_absent || e->ready || e->early;
	discard_data(c, e);
	hash_del(&e->hash);
	hash_del(&e->subscription_hash);
	list_del(&e->lru);
	c->count--;
	c->bytes -= sizeof(*e);
	mutex_unlock(&c->lock);
	kfree(e);
	if (invalidate)
		ks_queue_invalidation(c->fs, &id);
	(void)stqr_unsubscribe_discard(c->client, sid);
}

void ks_cache_forget(struct ks_fs *f, stqr_object_id id)
{
	struct ks_cache *c = f->cache;
	struct cached_inode *e;
	if (!c)
		return;
    /* Mutations may already hold the shared framing lock. Invalidating the
     * RAM snapshot needs only the cache data lock, never an unsubscribe RPC.
     * The next miss refreshes the subscription through the normal path. */
    if(c->shared) {
        mutex_lock(&c->lock);e=find(c,id);
        if(e)discard_data(c,e);
        mutex_unlock(&c->lock);ks_queue_invalidation(f,&id);return;
    }
	mutex_lock(cache_wire(c));
	mutex_lock(&c->lock);
	e = find(c, id);
	mutex_unlock(&c->lock);
	if (e)
		remove_entry(c, e, false);
	mutex_unlock(cache_wire(c));
}
static int copy_entry(struct ks_cache *c, struct cached_inode *e, void **p, size_t *n,
		      stqr_info *info)
{
	if (!c->available || !e || !e->valid)
		return -ENODATA;
	*p = sq_alloc(e->size);
	if (!*p)
		return -ENOMEM;
	if (e->size)
		memcpy(*p, e->raw, e->size);
	*n = e->size;
	*info = e->info;
	info->proof.subscription = e->subscription;
	info->proof.cursor = e->cursor;
	list_move_tail(&e->lru, &c->lru);
	return 0;
}
/* Certify only the bytes actually observed by the caller. Taking a newer stamp
 * after an update would incorrectly certify an old directory snapshot. */
bool ks_cache_stamp(struct ks_fs *f, stqr_object_id id, const stqr_info *observed,
		    struct ks_cache_stamp *out)
{
	struct ks_cache *c = f->cache;
	struct cached_inode *e;
	bool valid = false;
	if (!c)
		return false;
	mutex_lock(&c->lock);
	e = find(c, id);
	if (c->available && e && e->valid && e->ready &&
	    (e->cursor == observed->proof.cursor &&
	     !memcmp(e->subscription.bytes, observed->proof.subscription.bytes, 16))) {
		out->subscription = e->subscription;
		out->cursor = e->cursor;
		list_move_tail(&e->lru, &c->lru);
		valid = true;
	}
	mutex_unlock(&c->lock);
	return valid;
}
/* Associate decoded bytes with the exact live observation once. In particular,
 * an update between the caller's copy and this check must never certify those
 * old bytes with a newer cursor. Virtual transaction images cannot qualify. */
bool ks_cache_stamp_bytes(struct ks_fs *f, stqr_object_id id, const stqr_info *observed,
                          const void *bytes, size_t size, struct ks_cache_stamp *out)
{
	struct ks_cache *c = f->cache;
	struct cached_inode *e;
	bool valid = false;
	if (!c)
		return false;
	mutex_lock(&c->lock);
	e = find(c, id);
	if (c->available && e && e->valid && e->ready &&
	    e->cursor == observed->proof.cursor &&
	    !memcmp(e->subscription.bytes, observed->proof.subscription.bytes, 16) &&
	    !memcmp(e->info.runtime.bytes, observed->runtime.bytes, 16) &&
	    e->size == size && !memcmp(e->raw, bytes, size)) {
		out->subscription = e->subscription;
		out->cursor = e->cursor;
		list_move_tail(&e->lru, &c->lru);
		valid = true;
	}
	mutex_unlock(&c->lock);
	return valid;
}
bool ks_cache_stamp_current(struct ks_fs *f, stqr_object_id id, const struct ks_cache_stamp *stamp)
{
	struct ks_cache *c = f->cache;
	struct cached_inode *e;
	bool valid = false;
	if (!c)
		return false;
	mutex_lock(&c->lock);
	e = find(c, id);
	valid = c->available && e && e->valid && e->ready && e->cursor == stamp->cursor &&
		!memcmp(e->subscription.bytes, stamp->subscription.bytes, 16);
	if (valid)
		list_move_tail(&e->lru, &c->lru);
	mutex_unlock(&c->lock);
	return valid;
}
/* Caller owns the shared SDK framing lock. A separate cache connection cannot
 * establish mutation/push FIFO ordering, even if both endpoints name one node. */
bool ks_cache_cas_ordered(struct ks_fs *f, stqr_object_id id, struct ks_notify_writer *writer)
{
	struct ks_cache *c = f->cache;
	struct cached_inode *e;
	bool ordered = false;
	if (!c || !c->shared)
		return false;
	mutex_lock(&c->lock);
	e = find(c, id);
	if (c->available && e && e->valid && e->ready && !e->early && !e->loading)
		ordered = stqr_subscription_ordered(c->client, e->subscription);
#ifdef CONFIG_FSNOTIFY
	if (ordered && watched(c)) {
		writer->id = id;
		list_add(&writer->link, &c->writers);
	}
#else
	(void)writer;
#endif
	mutex_unlock(&c->lock);
	return ordered;
}
/* Byte equality alone is insufficient (B -> unseen A -> our B). The actual
 * successful ACK must share the live SID's exact negotiated socket lifetime.
 * That FIFO guarantees earlier pushes were processed before this completion.
 * Cross-owner replies/reconnect/loss/legacy peers retain conservative forget.
 * This preserves existing coverage only; it never re-arms an invalid entry. */
bool ks_cache_cas_matches(struct ks_fs *f, stqr_object_id id, const void *bytes, size_t size,
			  const stqr_info *info, const stqr_transport_scope *scope)
{
	struct ks_cache *c = f->cache;
	struct cached_inode *e;
	bool matches = false;
	if (!c || !c->shared || !info || !scope)
		return false;
	mutex_lock(&c->lock);
	e = find(c, id);
	if (c->available && e && e->valid && e->ready && !e->early && !e->loading &&
	    e->size == size && info->length == size &&
	    !memcmp(e->info.runtime.bytes, info->runtime.bytes, 16) &&
	    (!size || !memcmp(e->raw, bytes, size)))
		matches = stqr_subscription_scope_matches(c->client, e->subscription, scope);
	mutex_unlock(&c->lock);
	return matches;
}
int ks_cache_peek(struct ks_fs *f, stqr_object_id id, void **p, size_t *n, stqr_info *info)
{
	struct ks_cache *c = f->cache;
	int err;
	if (!c)
		return -ENODATA;
	mutex_lock(&c->lock);
	err = copy_entry(c, find(c, id), p, n, info);
	mutex_unlock(&c->lock);
	return err;
}
bool ks_cache_proof(struct ks_fs *f, stqr_object_id id, stqr_proof *proof)
{
	struct ks_cache *c = f->cache;
	struct cached_inode *e;
	bool found = false;
	if (!c)
		return false;
	mutex_lock(&c->lock);
	e = find(c, id);
	if (c->available && e && e->valid && e->ready && e->size >= 4 && !memcmp(e->raw, "STFS", 4)) {
		list_move_tail(&e->lru, &c->lru);
		proof->subscription = e->subscription;
		proof->cursor = e->cursor;
		found = true;
	}
	mutex_unlock(&c->lock);
	return found;
}
/* Decoded directories share the inode subscription's lifetime and existing
 * metadata budget. A hit is only a candidate: the filesystem still validates
 * the exact head at its owner before exposing these names. No extra object
 * subscriptions or object-count-sized cache is introduced. */
int ks_cache_directory_get(struct ks_fs *f, const struct ks_node *node,
			   struct ks_entry **out, size_t *count)
{
	struct ks_cache *c = f->cache;
	struct cached_inode *e;
	int err = -ENODATA;
	if (!c)
		return err;
	mutex_lock(&c->lock);
	e = find(c, node->identity);
	if (c->available && e && e->valid && e->ready && !e->loading && e->directory &&
	    !memcmp(e->directory_head, node->head_digest, 32)) {
		size_t bytes = (e->directory_count + 1) * sizeof(*e->directory);
		*out = sq_alloc(bytes);
		if (*out) {
			memcpy(*out, e->directory, bytes);
			*count = e->directory_count;
			list_move_tail(&e->lru, &c->lru);
			err = 0;
		} /* An optional copy failure is a cache miss, not filesystem failure. */
	}
	mutex_unlock(&c->lock);
	return err;
}
/* Borrow only under the data lock: invalidation cannot free the immutable
 * array until this O(log N) search has copied its single object ID. No pointer
 * escapes and no cache lock is held during the caller's owner-side head guard. */
int ks_cache_directory_lookup(struct ks_fs *f, const struct ks_node *node, const char *name,
			      size_t length, stqr_object_id *id, bool *found)
{
	struct ks_cache *c = f->cache;
	struct cached_inode *e;
	int err = -ENODATA;
	*found = false;
	if (!c)
		return err;
	mutex_lock(&c->lock);
	e = find(c, node->identity);
	if (c->available && e && e->valid && e->ready && !e->loading && e->directory &&
	    !memcmp(e->directory_head, node->head_digest, 32)) {
		size_t lo = 0, hi = e->directory_count;
		while (lo < hi) {
			size_t mid = lo + (hi - lo) / 2, n = strlen(e->directory[mid].name);
			int cmp = memcmp(e->directory[mid].name, name, min(n, length));
			if (!cmp)
				cmp = n < length ? -1 : n > length ? 1 : 0;
			if (!cmp) {
				*id = e->directory[mid].id;
				*found = true;
				break;
			}
			if (cmp < 0)
				lo = mid + 1;
			else
				hi = mid;
		}
		list_move_tail(&e->lru, &c->lru);
		err = 0;
	}
	mutex_unlock(&c->lock);
	return err;
}
void ks_cache_directory_put(struct ks_fs *f, const struct ks_node *node,
			    const struct ks_entry *entries, size_t count)
{
	struct ks_cache *c = f->cache;
	struct cached_inode *e;
	struct ks_entry *copy;
	u8 digest[32];
	size_t cost = (count + 1) * sizeof(*entries);
	/* One directory cannot displace most inode coverage. If space is tight,
	 * keep the ordinary guarded read instead of growing the configured cache. */
	if (!c || cost > READ_ONCE(f->cache_budget) / 4)
		return;
	copy = sq_alloc(cost);
	if (!copy)
		return;
	memcpy(copy, entries, cost);
	mutex_lock(&c->lock);
	e = find(c, node->identity);
	if (c->available && e && e->valid && e->ready && !e->loading && !e->directory &&
	    c->bytes <= f->cache_budget && cost <= f->cache_budget - c->bytes &&
	    !sq_hash(256, e->raw, e->size, digest) &&
	    !memcmp(digest, node->head_digest, 32)) {
		e->directory = copy;
		e->directory_count = count;
		memcpy(e->directory_head, node->head_digest, 32);
		c->bytes += cost;
		copy = NULL;
	}
	mutex_unlock(&c->lock);
	sq_free(copy);
}
int ks_cache_get(struct ks_fs *f, stqr_object_id id, void **p, size_t *n, stqr_info *info)
{
	struct ks_cache *c = f->cache;
	struct cached_inode *e;
	void *raw = NULL;
	size_t size = 0;
	u64 cursor;
	stqr_info meta;
	int err;
	bool rearmed = false;
	if (!c)
		return -ENODATA;
	mutex_lock(&c->lock);
	err = copy_entry(c, find(c, id), p, n, info);
	mutex_unlock(&c->lock);
	if (err != -ENODATA) {
		if (!err)
			atomic64_inc(&f->cache_hits);
		return err;
	}
	atomic64_inc(&f->cache_misses);
	mutex_lock(cache_wire(c));
	mutex_lock(&c->lock);
	e = find(c, id);
	err = copy_entry(c, e, p, n, info);
	mutex_unlock(&c->lock);
	if (err != -ENODATA)
		goto out;
	/* A shared SDK can lose one owner/subscription channel while other
	 * channels keep serving GETs. It has no dedicated cache reader, so a
	 * fresh INVALIDATE must be allowed to prove coverage again. Capability
	 * bits alone never re-enable cached data; only its validated ACK may. */
	if (READ_ONCE(f->stopping) ||
	    !(stqr_capabilities(c->client) & STQR_CAP_SUBSCRIPTIONS) ||
	    (!c->available && !c->shared)) {
		err = -ENODATA;
		goto out;
	}
	if(e && e->loading) {err=-ENODATA;goto out;}
    if (e)
		remove_entry(c, e, false);
	if (c->fs->cache_budget < sizeof(*e)) {
		err = -ENODATA;
		goto out;
	}
	for (;;) {
		mutex_lock(&c->lock);
		e = (sizeof(*e) > c->fs->cache_budget - c->bytes)
			? list_first_entry(&c->lru, struct cached_inode, lru)
			: NULL;
		/* Overlay namespace proofs depend on this one subscription. Evicting
		 * it solely for LRU pressure invalidates every mapped inode. Prefer
		 * the next ordinary victim while keeping the SAME byte/entry budget.
		 * A lone root remains evictable; updates, loss and explicit forget
		 * still invalidate it normally. No inode lifetime PIN is retained. */
		if (e && e->valid && e->ready && !e->loading &&
		    !memcmp(e->id.bytes, ks_root_id.bytes, sizeof(e->id.bytes)) &&
		    e->lru.next != &c->lru)
			e = list_first_entry(&e->lru, struct cached_inode, lru);
		mutex_unlock(&c->lock);
		if (!e)
			break;
        if(e->loading){err=-ENODATA;goto out;}
		remove_entry(c, e, false);
	}
	e = kzalloc(sizeof(*e), GFP_NOFS);
	if (!e) {
		/* Cache allocation is optional; the caller can perform an uncached read. */
		err = -ENODATA;
		goto out;
	}
	e->id = id;
    e->loading=true;
	err = stqr_request_id(&e->subscription);
	if (err) {
		kfree(e);
		goto out;
	}
	mutex_lock(&c->lock);
	/* A decoded directory can fill the spare bytes while we allocate. */
	if (sizeof(*e) > f->cache_budget - c->bytes) {
		mutex_unlock(&c->lock);
		kfree(e);
		err = -ENODATA;
		goto out;
	}
	list_add_tail(&e->lru, &c->lru);
	hash_add(c->objects, &e->hash, object_hash(id));
	hash_add(c->subscriptions, &e->subscription_hash, subscription_hash(e->subscription));
	c->count++;
	c->bytes += sizeof(*e);
	atomic64_inc(&f->cache_subscribes);
	mutex_unlock(&c->lock);
	if(c->shared) {
        struct ks_subscribe_result result={0};init_completion(&result.done);
        err = stqr_invalidate_async(c->client, id, e->subscription, 0, 0, 0,
                                    NULL, &cursor, subscribe_completed, &result);
        mutex_unlock(cache_wire(c));
        if(!err){wait_for_completion(&result.done);err=result.error;}
        raw=result.data;size=result.size;meta=result.info;
        mutex_lock(cache_wire(c));
    } else {
        err = stqr_invalidate(c->client, id, e->subscription, 0, 0, 0, NULL,
                              &raw, &size, &meta, &cursor);
    }
    e->loading=false;
	if (!err && size <= (1U << 20)) {
		mutex_lock(&c->lock);
		if (!e->early && (c->available || c->shared) &&
		    !READ_ONCE(f->stopping) && size <= c->fs->cache_budget - c->bytes) {
			rearmed = !c->available;
			c->available = true;
			e->raw = raw;
			e->size = size;
			e->info = meta;
			e->cursor = cursor;
			e->valid = e->ready = true;
			c->bytes += size;
			raw = NULL;
			err = copy_entry(c, e, p, n, info);
		} else
			err = -ENODATA;
		mutex_unlock(&c->lock);
		/* Fallback page faults while unavailable lacked coverage. Publish
		 * the safe fresh entry first, then invalidate those VFS pages once.
		 * Old loading ACKs remain early and cannot restore old snapshots. */
		if (rearmed)
			ks_queue_invalidation(c->fs, NULL);
	} else if (!err)
		err = -ENODATA;
	sq_free(raw);
	if (err) {
		remove_entry(c, e, err == -ENOENT);
		/* Capability/budget/transport limitations fall back to native reads. */
		if (err != -ENOMEM && err != -ENOENT)
			err = -ENODATA;
	}
out:
	mutex_unlock(cache_wire(c));
	return err;
}
/* Caller owns the shared RPC framing lock. Any page faulted while the socket
 * was unavailable lacked subscription coverage and must be invalidated again. */
void ks_cache_reconnected(struct ks_fs *f)
{
 struct ks_cache *c=f->cache;
 if(!c||!c->shared)return;
 mutex_lock(&c->lock);
 c->available=!!(stqr_capabilities(c->client)&STQR_CAP_SUBSCRIPTIONS);
 mutex_unlock(&c->lock);
 ks_queue_invalidation(f,NULL);
}
static int reader(void *arg)
{
	struct ks_cache *c = arg;
	while (!kthread_should_stop()) {
		int n = 0;
		unsigned budget = 128;
		if (mutex_trylock(cache_wire(c))) {
			if (!c->available) {
				/* Reauthentication restores capabilities after disconnect;
				 * all old snapshots remain invalid and resubscribe on demand. */
				if (!stqr_reconnect(c->client)) {
					mutex_lock(&c->lock);
					c->available = !!(stqr_capabilities(c->client) &
							  STQR_CAP_SUBSCRIPTIONS);
					mutex_unlock(&c->lock);
					/* Pages faulted via fallback while disconnected have no
					 * coverage. Drop them again once subscriptions can resume.
					 */
					ks_queue_invalidation(c->fs, NULL);
				}
			}
			while (c->available && budget-- && !kthread_should_stop() &&
			       (n = stqr_poll(c->client, 0)) > 0)
				cond_resched();
			mutex_unlock(cache_wire(c));
		}
		if (n <= 0)
			msleep_interruptible(READ_ONCE(c->available) ? 1 : 250);
	}
	return 0;
}
/* Keep eviction out of reclaim and out of the receive callback. The wire
 * lock pins descriptors across remove_entry, which retires the subscription
 * and invalidates dependent pages. Never publish a budget below live bytes. */
static void resize_cache(struct work_struct *work)
{
	struct ks_cache *c = container_of(to_delayed_work(work), struct ks_cache, resize);
	struct ks_fs *f = c->fs;
	unsigned long delay = HZ / 2;
	unsigned long available = max_t(long, 0, si_mem_available());
	u64 misses = atomic64_read(&f->cache_misses);
	size_t target;

	if (READ_ONCE(f->stopping))
		return;
	if (!mutex_trylock(cache_wire(c)))
		goto again;
	mutex_lock(&c->lock);
	target = ks_cache_target(f->cache_budget, c->bytes, misses - c->last_misses,
				 available, totalram_pages());
	c->last_misses = misses;
	for (unsigned n = 0; c->bytes > target && n < 32; n++) {
		struct cached_inode *e = list_first_entry(&c->lru, struct cached_inode, lru);

		if (!memcmp(e->id.bytes, ks_root_id.bytes, sizeof(e->id.bytes)) &&
		    e->lru.next != &c->lru)
			e = list_next_entry(e, lru);
		if (e->loading)
			break;
		mutex_unlock(&c->lock);
		remove_entry(c, e, false);
		mutex_lock(&c->lock);
	}
	/* Keep the reclaimed space free between bounded batches. */
	WRITE_ONCE(f->cache_budget, max(target, c->bytes));
	if (c->bytes > target)
		delay = HZ / 20;
	mutex_unlock(&c->lock);
	mutex_unlock(cache_wire(c));
again:
	if (!READ_ONCE(f->stopping))
		schedule_delayed_work(&c->resize, delay);
}

size_t ks_cache_bytes(struct ks_fs *f)
{
	struct ks_cache *c = f->cache;
	size_t bytes = 0;

	if (c) {
		mutex_lock(&c->lock);
		bytes = c->bytes;
		mutex_unlock(&c->lock);
	}
	return bytes;
}

int ks_cache_start(struct ks_fs *f, const char *user, const char *password, unsigned timeout)
{
	struct ks_cache *c;
	int err;
	if (!f->cache_budget || !(stqr_capabilities(f->rpc[0].client) & STQR_CAP_SUBSCRIPTIONS))
		return 0;
	c = kzalloc(sizeof(*c), GFP_KERNEL);
	if (!c)
		return -ENOMEM;
	c->fs = f;
	mutex_init(&c->lock);
	mutex_init(&c->wire);
	hash_init(c->objects);
	hash_init(c->subscriptions);
	INIT_LIST_HEAD(&c->lru);
	c->shared = f->rpc[0].receive_started &&
        (stqr_capabilities(f->rpc[0].client) & STQR_CAP_CONNECTION_SYNC);
    if (c->shared) { c->client = f->rpc[0].client; err = 0; }
    else err = stqr_dial(&c->client, f->url, user, password, f->bucket, "fs", timeout);
	if (err) {
		kfree(c);
		return err;
	}
	INIT_LIST_HEAD(&c->writers);
	if (IS_ENABLED(CONFIG_FSNOTIFY) && !f->parent)
		c->notices = alloc_ordered_workqueue("kstqr-notify", 0);
	c->available = true;
	mutex_lock(cache_wire(c));
    stqr_set_update_handler(c->client, update, c);
    mutex_unlock(cache_wire(c));
	f->cache = c;
	INIT_DELAYED_WORK(&c->resize, resize_cache);
	if (!f->cache_fixed)
		schedule_delayed_work(&c->resize, HZ / 2);
    if (c->shared) return 0;
	c->reader = kthread_run(reader, c, "kstqr-watch");
	if (IS_ERR(c->reader)) {
		err = PTR_ERR(c->reader);
		c->reader = NULL;
		ks_cache_stop(f);
		return err;
	}
	return 0;
}
void ks_cache_stop(struct ks_fs *f)
{
	struct ks_cache *c = f->cache;
	struct cached_inode *e, *next;
	if (!c)
		return;
	ks_notify_stop(f);
	cancel_delayed_work_sync(&c->resize);
	if (c->reader)
		kthread_stop(c->reader);
	WRITE_ONCE(f->stopping, true);
	cancel_work_sync(&f->invalidation_work);
	mutex_lock(cache_wire(c));
    stqr_set_update_handler(c->client, NULL, NULL);
    f->cache=NULL;
    mutex_unlock(cache_wire(c));
    if (!c->shared) stqr_close(c->client);
	list_for_each_entry_safe(e, next, &c->lru, lru)
	{
		discard_data(c, e);
		kfree(e);
	}
	f->cache = NULL;
	kfree(c);
}

int ks_cache_mark(struct ks_fs *f, stqr_commit_mark *m)
{
	struct ks_cache *c = f->cache;
	int err;
	memset(m, 0, sizeof(*m));
	if (!c)
		return 0;
	mutex_lock(cache_wire(c));
	err = stqr_pending_mark(c->client, m);
	mutex_unlock(cache_wire(c));
	return err;
}
void ks_cache_note_durable(struct ks_fs *f, const stqr_commit_mark *m)
{
	struct ks_cache *c = f->cache;
	if (!c)
		return;
	mutex_lock(cache_wire(c));
	stqr_note_durable(c->client, m);
	mutex_unlock(cache_wire(c));
}

int ks_cache_fence_add(struct ks_fs *f, stqr_fence *fence)
{
 struct ks_cache *c = f->cache;
 int err;
 if (!c) return 0;
 mutex_lock(cache_wire(c));
 err = stqr_fence_add(c->client, fence);
 mutex_unlock(cache_wire(c));
 return err;
}
void ks_cache_fence_apply(struct ks_fs *f, const stqr_fence *fence)
{
 struct ks_cache *c = f->cache;
 if (!c) return;
 mutex_lock(cache_wire(c));
 stqr_fence_apply(c->client, fence);
 mutex_unlock(cache_wire(c));
}
