/* SPDX-License-Identifier: GPL-3.0-only */
#define _GNU_SOURCE
#include <assert.h>
#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
typedef uint64_t u64;
typedef struct {
	unsigned char bytes[16];
} stqr_id;
typedef struct {
	unsigned char bytes[32];
} stqr_object_id;
typedef struct {
	stqr_id client;
	u64 owner;
} stqr_request_owner;
typedef struct {
	unsigned ignored;
} stqr_info;
struct completion {
	pthread_mutex_t lock;
	pthread_cond_t condition;
	bool done;
};
struct mutex {
	pthread_mutex_t lock;
};
struct ks_fs;
typedef struct {
	unsigned index;
	stqr_request_owner failed_owner;
	stqr_id token;
	bool pinned, unknown;
	int status;
} stqr_client;
struct ks_rpc {
	struct mutex lock;
	stqr_client *client;
	u64 reconnect_epoch;
	bool receive_started;
};
struct work_struct {
	void (*fn)(struct work_struct *);
};
struct workqueue_struct {
	unsigned dummy;
};
struct ks_fs {
	struct ks_rpc rpc[1];
	struct ks_fs *lower;
	bool references, stopping;
	struct workqueue_struct *reference_queue;
};
struct ks_file_reference;
struct ks_inode {
	struct mutex reference_lock;
	struct ks_file_reference *reference;
	stqr_object_id id;
};
struct super_block {
	struct ks_fs *s_fs_info;
};
struct inode {
	struct super_block *i_sb;
	struct ks_inode ki;
};
struct file {
	void *private_data;
};
struct ks_snapshot {
	struct {
		bool removed;
		unsigned links;
	} node;
};
#define KS_I(i) (&(i)->ki)
#define READ_ONCE(x) __atomic_load_n(&(x), __ATOMIC_ACQUIRE)
#define container_of(ptr, type, member) ((type *)((char *)(ptr) - offsetof(type, member)))
#define INIT_WORK(w, f) ((w)->fn = (f))
#define GFP_NOFS 0
static unsigned warnings, orphan_wakes, allocated, freed, data_freed, requests, expected,
    token_counter;
static struct work_struct *queued_work;
static struct ks_fs *upper_fs;
static pthread_mutex_t gate = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t changed = PTHREAD_COND_INITIALIZER;
static void mutex_lock(struct mutex *m)
{
	assert(!pthread_mutex_lock(&m->lock));
}
static void mutex_unlock(struct mutex *m)
{
	assert(!pthread_mutex_unlock(&m->lock));
}
static void init_completion(struct completion *c)
{
	assert(!pthread_mutex_init(&c->lock, NULL));
	assert(!pthread_cond_init(&c->condition, NULL));
	c->done = false;
}
static void complete(struct completion *c)
{
	pthread_mutex_lock(&c->lock);
	c->done = true;
	pthread_cond_broadcast(&c->condition);
	pthread_mutex_unlock(&c->lock);
}
static void wait_for_completion(struct completion *c)
{
	pthread_mutex_lock(&gate);
	assert(requests >= expected);
	pthread_mutex_unlock(&gate);
	pthread_mutex_lock(&c->lock);
	while (!c->done)
		pthread_cond_wait(&c->condition, &c->lock);
	pthread_mutex_unlock(&c->lock);
	pthread_cond_destroy(&c->condition);
	pthread_mutex_destroy(&c->lock);
}
static void sq_free(void *p)
{
	if (p)
		data_freed++;
	free(p);
}
static int stqr_completion_owner(stqr_client *c, stqr_request_owner *out)
{
	out->owner = c->index + 1;
	return 0;
}
#include "pair_completion_actual.h"
typedef void (*callback_t)(void *, int, int, void *, size_t, const stqr_info *);
struct pending {
	callback_t cb;
	void *arg;
	stqr_client *client;
	unsigned action;
};
static struct pending pending[2];
static int submit_error[2];
static int stqr_object_reference_async(stqr_client *c, stqr_object_id id, stqr_id token,
				       unsigned action, callback_t cb, void *arg)
{
	assert(id.bytes[0] == 7 && token.bytes[0]);
	pthread_mutex_lock(&gate);
	requests++;
	assert(!pending[c->index].cb);
	if (!c->token.bytes[0])
		c->token = token;
	else
		assert(!memcmp(c->token.bytes, token.bytes, 16));
	int e = submit_error[c->index];
	submit_error[c->index] = 0;
	if (!e)
		pending[c->index] = (struct pending){cb, arg, c, action};
	pthread_cond_broadcast(&changed);
	pthread_mutex_unlock(&gate);
	return e;
}
static int stqr_failed_owner(stqr_client *c, stqr_request_owner *out)
{
	out->owner = c->index + 1;
	return 0;
}
static struct ks_rpc *ks_rpc_lock(struct ks_fs *f, stqr_object_id id)
{
	assert(id.bytes[0] == 7);
	mutex_lock(&f->rpc[0].lock);
	return &f->rpc[0];
}
static bool ks_transport_retryable(stqr_client *c, int err)
{
	(void)c;
	return err == -ENOTCONN || err == -ECONNRESET || err == -EINPROGRESS || err == -ENOBUFS;
}
static int ks_rpc_retry(struct ks_fs *f, struct ks_rpc *r, u64 epoch, int status)
{
	(void)epoch;
	(void)status;
	pthread_mutex_lock(&gate);
	assert(!pending[0].cb && !pending[1].cb);
	pthread_mutex_unlock(&gate);
	assert(r->client->failed_owner.owner == r->client->index + 1);
	return f->stopping ? -ESHUTDOWN : r->client->unknown ? -ESTALE : 0;
}
static int stqr_status(stqr_client *c)
{
	return c->status;
}
static int legacy_reference(stqr_client *c, stqr_object_id id, stqr_id token)
{
	(void)c;
	(void)id;
	(void)token;
	assert(false);
	return -EIO;
}
#define stqr_object_pin legacy_reference
#define stqr_object_unpin legacy_reference
#define stqr_object_claim legacy_reference
#define stqr_object_release_claim legacy_reference
#define stqr_object_pin_dependency legacy_reference
#define stqr_object_unpin_dependency legacy_reference
#include "pair_single_actual.h"
#include "pair_helper_actual.h"
static void *kzalloc(size_t n, int flags)
{
	(void)flags;
	allocated++;
	return calloc(1, n);
}
static void kfree(void *p)
{
	if (p)
		freed++;
	free(p);
}
static unsigned enter_fs(struct ks_fs *f)
{
	(void)f;
	return 0;
}
static void leave_fs(struct ks_fs *f, unsigned n)
{
	(void)f;
	assert(!n);
}
static bool queue_work(struct workqueue_struct *q, struct work_struct *w)
{
	assert(q == upper_fs->reference_queue && !queued_work);
	queued_work = w;
	return true;
}
static void ks_orphan_released(struct ks_fs *f, stqr_object_id id)
{
	assert(f == upper_fs && id.bytes[0] == 7);
	orphan_wakes++;
}
#define pr_warn_ratelimited(...) ((void)++warnings)
#define WARN_ON_ONCE(x) assert(!(x))
static int generic_file_open(struct inode *i, struct file *f)
{
	(void)i;
	(void)f;
	return 0;
}
static int stqr_request_id(stqr_id *out)
{
	out->bytes[0] = (unsigned char)++token_counter;
	return 0;
}
static int ks_validate_open_cache(struct ks_fs *f, stqr_object_id id)
{
	assert(id.bytes[0] == 7 && f->rpc[0].client->pinned);
	return 0;
}
static int ks_snapshot(struct ks_fs *f, stqr_object_id id, struct ks_snapshot *s)
{
	assert(id.bytes[0] == 7 && f->rpc[0].client->pinned && f->lower->rpc[0].client->pinned);
	s->node.links = 1;
	return 0;
}
static void ks_snapshot_free(struct ks_snapshot *s)
{
	(void)s;
}
static int file_write_and_wait_range(struct file *f, long long from, long long to)
{
	(void)f;
	assert(!from && to == LLONG_MAX);
	return 0;
}
#include "pair_vfs_actual.h"
struct call {
	struct inode *inode;
	struct file *file;
	struct ks_file_reference *ref;
	struct work_struct *cleanup;
	int op, error;
	atomic_bool done;
};
static void *run_call(void *arg)
{
	struct call *c = arg;
	if (c->op == 0)
		c->error = ks_open_file(c->inode, c->file);
	else if (c->op == 1)
		c->error = ks_release_file(c->inode, c->file);
	else if (c->op == 2) {
		mutex_lock(&c->inode->ki.reference_lock);
		c->error = ks_refresh_reference(c->ref);
		mutex_unlock(&c->inode->ki.reference_lock);
	} else {
		void (*fn)(struct work_struct *) = c->cleanup->fn;
		fn(c->cleanup);
	}
	c->done = true;
	return NULL;
}
static void await_requests(unsigned n)
{
	pthread_mutex_lock(&gate);
	while (requests < n)
		pthread_cond_wait(&changed, &gate);
	assert(requests == n);
	pthread_mutex_unlock(&gate);
}
static void ack(unsigned i, int error, int status)
{
	pthread_mutex_lock(&gate);
	struct pending p = pending[i];
	assert(p.cb);
	pending[i] = (struct pending){0};
	if (error == -EINPROGRESS)
		p.client->unknown = true;
	p.client->status = status;
	if (!error)
		p.client->pinned = p.action == 0;
	pthread_mutex_unlock(&gate);
	void *data = malloc(1);
	assert(data);
	p.cb(p.arg, error, status, data, 1, NULL);
}
static void phase(unsigned n)
{
	assert(!pending[0].cb && !pending[1].cb);
	requests = 0;
	expected = n;
	submit_error[0] = submit_error[1] = 0;
}
static void setup(struct ks_fs fs[2], stqr_client clients[2], struct inode *i,
		  struct super_block *sb, struct workqueue_struct *q)
{
	memset(fs, 0, 2 * sizeof(*fs));
	memset(clients, 0, 2 * sizeof(*clients));
	memset(i, 0, sizeof(*i));
	for (unsigned n = 0; n < 2; n++) {
		clients[n].index = n;
		fs[n].rpc[0].client = &clients[n];
		fs[n].rpc[0].receive_started = true;
		fs[n].references = true;
		pthread_mutex_init(&fs[n].rpc[0].lock.lock, NULL);
	}
	fs[0].lower = &fs[1];
	fs[0].reference_queue = q;
	upper_fs = &fs[0];
	sb->s_fs_info = upper_fs;
	i->i_sb = sb;
	i->ki.id.bytes[0] = 7;
	pthread_mutex_init(&i->ki.reference_lock.lock, NULL);
	warnings = orphan_wakes = allocated = freed = data_freed = token_counter = 0;
	queued_work = NULL;
	phase(2);
}
static void cleanup_known(struct ks_fs fs[2], stqr_client clients[2], unsigned known)
{
	assert(queued_work);
	struct call c = {.op = 3, .cleanup = queued_work};
	queued_work = NULL;
	phase(known);
	pthread_t worker;
	assert(!pthread_create(&worker, NULL, run_call, &c));
	await_requests(known);
	for (unsigned n = 0; n < 2; n++)
		if (clients[n].pinned)
			ack(n, 0, 200);
	assert(!pthread_join(worker, NULL));
	assert(c.done && allocated == freed && !pending[0].cb && !pending[1].cb);
	(void)fs;
}
static void retire_with_unknown(stqr_client clients[2])
{
	assert(queued_work);
	struct call call = {.op = 3, .cleanup = queued_work};
	queued_work = NULL;
	phase(2);
	pthread_t worker;
	assert(!pthread_create(&worker, NULL, run_call, &call));
	await_requests(2);
	ack(1, 0, 200);
	assert(!orphan_wakes && !call.done);
	ack(0, -EINPROGRESS, 0);
	assert(!pthread_join(worker, NULL));
	assert(call.done && warnings == 1 && !orphan_wakes && clients[0].unknown &&
	       clients[0].token.bytes[0] && !clients[1].pinned && allocated == freed &&
	       !pending[0].cb && !pending[1].cb);
}
static void renew_pair(struct ks_fs fs[2], struct inode *inode)
{
	struct ks_file_reference *ref = inode->ki.reference;
	fs[0].rpc[0].reconnect_epoch = fs[1].rpc[0].reconnect_epoch = 1;
	phase(2);
	struct call call = {.inode = inode, .ref = ref, .op = 2};
	pthread_t worker;
	assert(!pthread_create(&worker, NULL, run_call, &call));
	await_requests(2);
	assert(!call.done && !ref->upper_epoch && !ref->lower_epoch);
	/* A later incarnation cannot certify the PIN under which renewal began. */
	mutex_lock(&fs[0].rpc[0].lock);
	fs[0].rpc[0].reconnect_epoch = 2;
	mutex_unlock(&fs[0].rpc[0].lock);
	ack(1, 0, 200);
	ack(0, 0, 200);
	assert(!pthread_join(worker, NULL) && !call.error);
	assert(ref->upper_epoch == 1 && ref->lower_epoch == 1);
	phase(1);
	call.done = false;
	assert(!pthread_create(&worker, NULL, run_call, &call));
	await_requests(1);
	assert(pending[0].cb && !pending[1].cb);
	ack(0, 0, 200);
	assert(!pthread_join(worker, NULL) && !call.error);
	assert(ref->upper_epoch == 2 && ref->lower_epoch == 1);
}
static void scenario(unsigned mode)
{
	struct ks_fs fs[2];
	stqr_client clients[2];
	struct inode inode;
	struct super_block sb;
	struct workqueue_struct q;
	struct file file = {0};
	setup(fs, clients, &inode, &sb, &q);
	if (mode == 3)
		submit_error[1] = -EINTR;
	struct call c = {.inode = &inode, .file = &file};
	pthread_t thread;
	assert(!pthread_create(&thread, NULL, run_call, &c));
	await_requests(2);
	assert(!c.done && !inode.ki.reference && !file.private_data);
	if (mode == 4) {
		fs[0].stopping = fs[1].stopping = true;
		ack(1, -EINPROGRESS, 0);
		ack(0, -EINPROGRESS, 0);
	} else {
		if (mode != 3)
			ack(1, mode == 1 ? -EOPNOTSUPP : 0, mode == 1 ? 400 : 200);
		assert(!c.done && !inode.ki.reference && !file.private_data);
		ack(0, mode == 2 ? -EINPROGRESS : 0, mode == 2 ? 0 : 200);
	}
	assert(!pthread_join(thread, NULL));
	assert(!pending[0].cb && !pending[1].cb);
	if (!mode || mode == 5) {
		assert(!c.error && file.private_data && inode.ki.reference && clients[0].pinned &&
		       clients[1].pinned);
		if (!mode)
			renew_pair(fs, &inode);
		assert(!ks_release_file(&inode, &file));
		if (mode == 5)
			retire_with_unknown(clients);
		else {
			cleanup_known(fs, clients, 2);
			assert(orphan_wakes == 1);
		}
	} else if (mode == 4) {
		assert(c.error == -ESHUTDOWN && !file.private_data && !queued_work &&
		       allocated == freed && clients[0].unknown && clients[1].unknown);
	} else {
		assert(c.error == (mode == 1 ? -EOPNOTSUPP : mode == 2 ? -ESTALE : -EINTR));
		assert(!file.private_data && !inode.ki.reference);
		cleanup_known(fs, clients, 1);
		assert(mode != 2 || clients[0].unknown);
	}
	for (unsigned n = 0; n < 2; n++) {
		pthread_mutex_destroy(&fs[n].rpc[0].lock.lock);
	}
	pthread_mutex_destroy(&inode.ki.reference_lock.lock);
}
struct direct_call {
	struct ks_fs *first, *second;
	int outcome[2];
};
static void *run_direct(void *arg)
{
	struct direct_call *c = arg;
	ks_object_reference_pair(c->first, (stqr_id){{31}}, c->second, (stqr_id){{32}},
				 (stqr_object_id){{7}}, 0, c->outcome);
	return NULL;
}
static void retry_case(bool auth)
{
	struct ks_fs fs[2];
	stqr_client clients[2];
	struct inode inode;
	struct super_block sb;
	struct workqueue_struct q;
	setup(fs, clients, &inode, &sb, &q);
	if (!auth)
		submit_error[0] = -ENOBUFS;
	struct direct_call c = {.first = &fs[0], .second = &fs[1]};
	pthread_t thread;
	assert(!pthread_create(&thread, NULL, run_direct, &c));
	await_requests(2);
	if (auth)
		ack(0, -EACCES, 403);
	ack(1, 0, 200);
	await_requests(3);
	ack(0, auth ? -EACCES : 0, auth ? 403 : 200);
	assert(!pthread_join(thread, NULL));
	assert(requests == 3 && c.outcome[0] == (auth ? -EACCES : 0) && !c.outcome[1] &&
	       !pending[0].cb && !pending[1].cb);
	for (unsigned n = 0; n < 2; n++) {
		pthread_mutex_destroy(&fs[n].rpc[0].lock.lock);
	}
	pthread_mutex_destroy(&inode.ki.reference_lock.lock);
}
static void null_side(void)
{
	struct ks_fs fs[2];
	stqr_client clients[2];
	struct inode inode;
	struct super_block sb;
	struct workqueue_struct q;
	setup(fs, clients, &inode, &sb, &q);
	phase(1);
	struct direct_call c = {.second = &fs[1]};
	pthread_t thread;
	assert(!pthread_create(&thread, NULL, run_direct, &c));
	await_requests(1);
	assert(!pending[0].cb);
	ack(1, 0, 200);
	assert(!pthread_join(thread, NULL));
	assert(!c.outcome[0] && !c.outcome[1] && !clients[0].pinned && clients[1].pinned);
	for (unsigned n = 0; n < 2; n++) {
		pthread_mutex_destroy(&fs[n].rpc[0].lock.lock);
	}
	pthread_mutex_destroy(&inode.ki.reference_lock.lock);
}
int main(void)
{
	alarm(10);
	for (unsigned n = 0; n < 6; n++)
		scenario(n);
	retry_case(false);
	retry_case(true);
	null_side();
	puts("KSTQR_REFERENCE_PAIR_PASS two_submissions_before_ACK partial_known unknown_owned "
	     "teardown_joined independent_retirement");
	return 0;
}
