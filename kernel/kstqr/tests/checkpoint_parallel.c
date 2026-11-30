/* SPDX-License-Identifier: GPL-3.0-only */
#define _GNU_SOURCE
#include <assert.h>
#include <errno.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#define REQUIRE(x)                                                                                 \
	do {                                                                                       \
		if (!(x)) {                                                                        \
			fprintf(stderr, "checkpoint-parallel:%d: %s\n", __LINE__, #x);             \
			abort();                                                                   \
		}                                                                                  \
	} while (0)
#define KS_RPC_SLOTS 2
#define STQR_CAP_CONNECTION_SYNC 1
#define GFP_NOFS 0
#define READ_ONCE(x) (x)
#define container_of(p, t, m) ((t *)((char *)(p) - offsetof(t, m)))
#include <stddef.h>
struct mutex {
	pthread_mutex_t lock;
	pthread_t owner;
	unsigned attempts;
};
static void mutex_init(struct mutex *m) { REQUIRE(!pthread_mutex_init(&m->lock, NULL)); }
static void mutex_lock(struct mutex *m)
{
	__atomic_add_fetch(&m->attempts, 1, __ATOMIC_RELEASE);
	REQUIRE(!pthread_mutex_lock(&m->lock));
	m->owner = pthread_self();
}
static void mutex_unlock(struct mutex *m)
{
	memset(&m->owner, 0, sizeof(m->owner));
	REQUIRE(!pthread_mutex_unlock(&m->lock));
}
static void mutex_destroy(struct mutex *m) { REQUIRE(!pthread_mutex_destroy(&m->lock)); }
struct completion {
	pthread_mutex_t lock;
	pthread_cond_t ready;
	bool done;
};
static void init_completion(struct completion *c)
{
	memset(c, 0, sizeof(*c));
	REQUIRE(!pthread_mutex_init(&c->lock, NULL));
	REQUIRE(!pthread_cond_init(&c->ready, NULL));
}
static void complete(struct completion *c)
{
	REQUIRE(!pthread_mutex_lock(&c->lock));
	c->done = true;
	REQUIRE(!pthread_cond_broadcast(&c->ready));
	REQUIRE(!pthread_mutex_unlock(&c->lock));
}
static void wait_for_completion(struct completion *c)
{
	REQUIRE(!pthread_mutex_lock(&c->lock));
	while (!c->done)
		REQUIRE(!pthread_cond_wait(&c->ready, &c->lock));
	REQUIRE(!pthread_mutex_unlock(&c->lock));
	REQUIRE(!pthread_cond_destroy(&c->ready));
	REQUIRE(!pthread_mutex_destroy(&c->lock));
}
struct work_struct {
	void (*fn)(struct work_struct *);
	pthread_t thread;
};
#define INIT_WORK(w, f) ((w)->fn = (f))
typedef struct {
	unsigned unused;
} stqr_info;
typedef struct {
	unsigned unused;
} stqr_request_owner;
typedef struct {
	unsigned generation;
} stqr_fence;
typedef struct {
	struct mutex *framing;
	bool modern;
} stqr_client;
struct ks_rpc {
	struct mutex lock;
	stqr_client *client;
	bool receive_started;
};
struct ks_fs {
	struct mutex sync_lock;
	struct ks_rpc rpc[KS_RPC_SLOTS];
	stqr_fence *fence;
	bool stopping;
};
typedef void (*stqr_completion)(void *, int, int, void *, size_t, const stqr_info *);
static pthread_mutex_t gate = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t changed = PTHREAD_COND_INITIALIZER;
static struct {
	stqr_completion callback;
	void *arg;
} submitted[8];
static unsigned submissions, legacy_resets, legacy_started, legacy_acks, legacy_active;
static int submission_error;
static unsigned stqr_capabilities(stqr_client *c)
{
	REQUIRE(pthread_equal(c->framing->owner, pthread_self()));
	return c->modern ? STQR_CAP_CONNECTION_SYNC : 0;
}
static void stqr_completion_owner(stqr_client *c, stqr_request_owner *o)
{
	(void)c;
	memset(o, 0, sizeof(*o));
}
static int stqr_connection_sync_async(stqr_client *c, stqr_completion cb, void *arg)
{
	REQUIRE(pthread_equal(c->framing->owner, pthread_self()));
	if (submission_error)
		return submission_error;
	REQUIRE(!pthread_mutex_lock(&gate));
	REQUIRE(submissions < 8);
	submitted[submissions].callback = cb;
	submitted[submissions++].arg = arg;
	REQUIRE(!pthread_cond_broadcast(&changed));
	REQUIRE(!pthread_mutex_unlock(&gate));
	return 0;
}
static void *work_main(void *p)
{
	struct work_struct *w = p;
	w->fn(w);
	return NULL;
}
static void ks_queue_fence_work(struct work_struct *w)
{
	REQUIRE(!pthread_create(&w->thread, NULL, work_main, w));
}
static void flush_work(struct work_struct *w) { REQUIRE(!pthread_join(w->thread, NULL)); }
static unsigned memalloc_nofs_save(void) { return 0; }
static void memalloc_nofs_restore(unsigned v) { (void)v; }
static bool ks_transport_retryable(void *p, int e)
{
	(void)p;
	(void)e;
	return false;
}
#define msleep(ms) usleep((ms) * 1000)
#define kcalloc(n, z, f) calloc(n, z)
#define kfree free
#define sq_free free
static int stqr_fence_reset(stqr_fence **f)
{
	REQUIRE(!pthread_mutex_lock(&gate));
	REQUIRE(!legacy_active);
	legacy_active = 1;
	legacy_resets++;
	if (!*f)
		*f = calloc(1, sizeof(**f));
	REQUIRE(*f);
	(*f)->generation = legacy_resets;
	REQUIRE(!pthread_cond_broadcast(&changed));
	REQUIRE(!pthread_mutex_unlock(&gate));
	return 0;
}
static int stqr_fence_add(stqr_client *c, stqr_fence *f)
{
	REQUIRE(pthread_equal(c->framing->owner, pthread_self()));
	REQUIRE(f->generation == legacy_resets);
	return 0;
}
static int ks_cache_fence_add(struct ks_fs *f, stqr_fence *x)
{
	REQUIRE(x == f->fence);
	return 0;
}
static unsigned stqr_fence_count(stqr_fence *f)
{
	(void)f;
	return 1;
}
static int stqr_fence_wait_one(stqr_fence *f, unsigned n)
{
	(void)n;
	REQUIRE(!pthread_mutex_lock(&gate));
	unsigned generation = f->generation;
	legacy_started++;
	REQUIRE(!pthread_cond_broadcast(&changed));
	while (legacy_acks < generation)
		REQUIRE(!pthread_cond_wait(&changed, &gate));
	REQUIRE(f->generation == generation);
	REQUIRE(!pthread_mutex_unlock(&gate));
	return 0;
}
static void stqr_fence_apply(stqr_client *c, stqr_fence *f)
{
	REQUIRE(pthread_equal(c->framing->owner, pthread_self()));
	REQUIRE(f->generation == legacy_resets);
}
static void ks_cache_fence_apply(struct ks_fs *f, stqr_fence *x)
{
	REQUIRE(x == f->fence);
	REQUIRE(!pthread_mutex_lock(&gate));
	REQUIRE(legacy_active);
	legacy_active = 0;
	REQUIRE(!pthread_mutex_unlock(&gate));
}
#include "checkpoint_result_actual.h"
#include "checkpoint_actual.h"
struct caller {
	struct ks_fs *fs;
	pthread_t thread;
	int error;
	unsigned done, started;
};
static void *call_checkpoint(void *p)
{
	struct caller *c = p;
	__atomic_store_n(&c->started, 1, __ATOMIC_RELEASE);
	c->error = ks_checkpoint(c->fs);
	__atomic_store_n(&c->done, 1, __ATOMIC_RELEASE);
	return NULL;
}
static bool wait_counter(unsigned *counter, unsigned count, unsigned timeout_ms)
{
	struct timespec until;
	REQUIRE(!clock_gettime(CLOCK_REALTIME, &until));
	until.tv_sec += timeout_ms / 1000;
	until.tv_nsec += (timeout_ms % 1000) * 1000000;
	if (until.tv_nsec >= 1000000000) {
		until.tv_nsec -= 1000000000;
		until.tv_sec++;
	}
	REQUIRE(!pthread_mutex_lock(&gate));
	while (*counter < count) {
		int e = pthread_cond_timedwait(&changed, &gate, &until);
		if (e == ETIMEDOUT)
			break;
		REQUIRE(!e);
	}
	bool ready = *counter >= count;
	REQUIRE(!pthread_mutex_unlock(&gate));
	return ready;
}
static void start(struct caller *c, struct ks_fs *f)
{
	*c = (struct caller){.fs = f};
	REQUIRE(!pthread_create(&c->thread, NULL, call_checkpoint, c));
}
static void join(struct caller *c)
{
	REQUIRE(!pthread_join(c->thread, NULL));
	REQUIRE(__atomic_load_n(&c->done, __ATOMIC_ACQUIRE));
}
static void setup(struct ks_fs *f, stqr_client clients[KS_RPC_SLOTS], bool modern)
{
	memset(f, 0, sizeof(*f));
	mutex_init(&f->sync_lock);
	for (unsigned i = 0; i < KS_RPC_SLOTS; i++) {
		mutex_init(&f->rpc[i].lock);
		clients[i] = (stqr_client){.framing = &f->rpc[i].lock, .modern = modern};
		f->rpc[i].client = &clients[i];
		f->rpc[i].receive_started = modern;
	}
	submissions = legacy_resets = legacy_started = legacy_acks = legacy_active = 0;
	submission_error = 0;
}
static void teardown(struct ks_fs *f)
{
	for (unsigned i = 0; i < KS_RPC_SLOTS; i++)
		mutex_destroy(&f->rpc[i].lock);
	mutex_destroy(&f->sync_lock);
	free(f->fence);
}
static void acknowledge(struct ks_fs *f, unsigned index, int error)
{
	REQUIRE(!pthread_mutex_lock(&gate));
	REQUIRE(index < submissions);
	stqr_completion cb = submitted[index].callback;
	void *arg = submitted[index].arg;
	submitted[index].callback = NULL;
	REQUIRE(cb);
	REQUIRE(!pthread_mutex_unlock(&gate));
	mutex_lock(&f->rpc[0].lock);
	cb(arg, error, error ? 503 : 200, malloc(17), 17, NULL);
	mutex_unlock(&f->rpc[0].lock);
}
static void modern_test(int first_error, int second_error)
{
	struct ks_fs f;
	stqr_client clients[KS_RPC_SLOTS];
	struct caller a, b;
	setup(&f, clients, true);
	start(&a, &f);
	REQUIRE(wait_counter(&submissions, 1, 2000));
	start(&b, &f);
	bool parallel = wait_counter(&submissions, 2, 2000);
	if (!parallel) {
		acknowledge(&f, 0, first_error);
		REQUIRE(wait_counter(&submissions, 2, 2000));
		acknowledge(&f, 1, second_error);
		join(&a);
		join(&b);
		REQUIRE(parallel);
	}
	REQUIRE(!__atomic_load_n(&a.done, __ATOMIC_ACQUIRE));
	acknowledge(&f, 1, second_error);
	join(&b);
	REQUIRE(b.error == second_error);
	REQUIRE(!__atomic_load_n(&a.done, __ATOMIC_ACQUIRE));
	acknowledge(&f, 0, first_error);
	join(&a);
	REQUIRE(a.error == first_error);
	REQUIRE(!legacy_resets);
	REQUIRE(!__atomic_load_n(&f.sync_lock.attempts, __ATOMIC_ACQUIRE));
	teardown(&f);
}
static void submission_failure(void)
{
	struct ks_fs f;
	stqr_client clients[KS_RPC_SLOTS];
	setup(&f, clients, true);
	submission_error = -EINTR;
	REQUIRE(ks_checkpoint(&f) == -EINTR);
	REQUIRE(!submissions && !legacy_resets);
	teardown(&f);
}
static void legacy_test(void)
{
	struct ks_fs f;
	stqr_client clients[KS_RPC_SLOTS];
	struct caller a, b;
	setup(&f, clients, false);
	start(&a, &f);
	REQUIRE(wait_counter(&legacy_started, 1, 2000));
	start(&b, &f);
	while (!__atomic_load_n(&b.started, __ATOMIC_ACQUIRE))
		usleep(1000);
	for (unsigned n = 0;
	     __atomic_load_n(&f.sync_lock.attempts, __ATOMIC_ACQUIRE) < 2 && n < 2000; n++)
		usleep(1000);
	REQUIRE(__atomic_load_n(&f.sync_lock.attempts, __ATOMIC_ACQUIRE) == 2);
	REQUIRE(!pthread_mutex_lock(&gate));
	REQUIRE(legacy_resets == 1 && legacy_active == 1);
	legacy_acks = 1;
	REQUIRE(!pthread_cond_broadcast(&changed));
	REQUIRE(!pthread_mutex_unlock(&gate));
	REQUIRE(wait_counter(&legacy_started, 2, 2000));
	REQUIRE(!pthread_mutex_lock(&gate));
	REQUIRE(legacy_resets == 2 && legacy_active == 1);
	legacy_acks = 2;
	REQUIRE(!pthread_cond_broadcast(&changed));
	REQUIRE(!pthread_mutex_unlock(&gate));
	join(&a);
	join(&b);
	REQUIRE(!a.error && !b.error && !submissions && !legacy_active);
	teardown(&f);
}
int main(void)
{
	alarm(15);
	modern_test(0, -EIO);
	modern_test(-EUCLEAN, 0);
	submission_failure();
	legacy_test();
	puts("KSTQR_CHECKPOINT_PARALLEL_PASS");
	return 0;
}
