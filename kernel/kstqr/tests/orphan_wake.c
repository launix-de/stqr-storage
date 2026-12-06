/* SPDX-License-Identifier: GPL-3.0-only */
#include <assert.h>
#include <errno.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
typedef uint8_t u8;
typedef uint32_t u32;
typedef struct {
	u8 bytes[32];
} stqr_object_id;
typedef struct {
	u8 bytes[16];
} stqr_id;
struct hlist_node {
	struct hlist_node *next, **pprev;
};
struct hlist_head {
	struct hlist_node *first;
};
struct spinlock {
	bool held;
};
struct work_struct {
	int unused;
};
struct delayed_work {
	struct work_struct work;
};
struct ks_fs {
	struct ks_fs *lower;
	struct spinlock orphan_wait_lock;
	struct hlist_head orphan_waiting[64];
	bool readonly, references, stopping;
	unsigned orphan_cursor, kicks;
	struct delayed_work orphan_work;
};
#define container_of(p, t, m) ((t *)((char *)(p) - offsetof(t, m)))
#define hash_for_each_possible(t, w, m, k)                                                         \
	for (struct hlist_node *_n = (t)[(k) & 63].first;                                          \
	     _n && ((w) = container_of(_n, struct ks_orphan_waiter, m), 1); _n = _n->next)
#define hash_for_each_safe(t, b, n, w, m)                                                          \
	for ((b) = 0; (b) < 64; (b)++)                                                             \
		for (struct hlist_node *_n = (t)[b].first;                                         \
		     _n &&                                                                         \
		     ((n) = _n->next, (w) = container_of(_n, struct ks_orphan_waiter, m), 1);      \
		     _n = (n))
static void add(struct hlist_head *h, struct hlist_node *n)
{
	n->next = h->first;
	n->pprev = &h->first;
	if (n->next)
		n->next->pprev = &n->next;
	h->first = n;
}
#define hash_add(t, n, k) add(&(t)[(k) & 63], n)
static void hash_del(struct hlist_node *n)
{
	*n->pprev = n->next;
	if (n->next)
		n->next->pprev = n->pprev;
}
static void spin_lock(struct spinlock *l)
{
	assert(!l->held);
	l->held = true;
}
static void spin_unlock(struct spinlock *l)
{
	assert(l->held);
	l->held = false;
}
#define GFP_NOFS 0
static bool oom;
static void *kmalloc(size_t n, int flags)
{
	(void)flags;
	return oom ? NULL : malloc(n);
}
#define kfree free
#define sq_alloc(n) calloc(1, n)
#define sq_free free
static void ks_schedule_orphans(struct ks_fs *f)
{
	assert(!f->orphan_wait_lock.held);
	if (!f->stopping)
		f->kicks++;
}
#include "orphan_wait_actual.h"
#define min_t(t, a, b) ((t)(a) < (t)(b) ? (t)(a) : (t)(b))
#define cond_resched() ((void)0)
static unsigned claims;
static bool held = true, exists = true, register_race;
static stqr_object_id busy = {{1}};
static int collect_orphan(struct ks_fs *f, stqr_object_id id)
{
	assert(!f->orphan_wait_lock.held);
	assert(!memcmp(id.bytes, busy.bytes, 32));
	claims++;
	if (!exists)
		return 0;
	if (register_race) {
		register_race = false;
		ks_orphan_released(f, id);
		held = false;
		return -EBUSY;
	}
	if (held)
		return -EBUSY;
	exists = false;
	return 0;
}
#include "orphan_collect_actual.h"
struct ks_file_reference {
	struct work_struct cleanup;
	struct ks_fs *fs;
	stqr_object_id id;
	stqr_id lower, upper;
	bool lower_pinned, upper_pinned;
};
static unsigned enter_fs(struct ks_fs *f)
{
	(void)f;
	return 0;
}
static void leave_fs(struct ks_fs *f, unsigned n)
{
	(void)f;
	(void)n;
}
static int ks_object_reference(struct ks_fs *f, stqr_object_id id, stqr_id token, unsigned action)
{
	(void)f;
	(void)id;
	(void)token;
	assert(action == 1);
	return 0;
}
static void ks_object_reference_pair(struct ks_fs *a, stqr_id ta, struct ks_fs *b, stqr_id tb,
				     stqr_object_id id, unsigned action, int outcome[2])
{
	outcome[0] = a ? ks_object_reference(a, id, ta, action) : 0;
	outcome[1] = b ? ks_object_reference(b, id, tb, action) : 0;
}
#define pr_warn_ratelimited(...) ((void)0)
#include "orphan_release_actual.h"
static void release(struct ks_fs *f, unsigned id)
{
	struct ks_file_reference *r = calloc(1, sizeof(*r));
	assert(r);
	r->fs = f;
	r->id.bytes[0] = id;
	r->upper_pinned = true;
	ks_release_reference(&r->cleanup);
}
#define READ_ONCE(x) (x)
#define HZ 100
#define system_unbound_wq NULL
#define to_delayed_work(w) container_of(w, struct delayed_work, work)
static unsigned timer_delay;
static bool queue_delayed_work(void *q, struct delayed_work *w, unsigned delay)
{
	(void)q;
	(void)w;
	timer_delay = delay;
	return true;
}
#include "orphan_worker_actual.h"
static bool scan(struct ks_fs *f)
{
	timer_delay = 0;
	ks_orphan_worker(&f->orphan_work.work);
	assert(timer_delay == 0 || timer_delay == HZ);
	return timer_delay == HZ;
}
int main(void)
{
	struct ks_fs f = {0};
	/* A foreign mount's orphan never belongs to this mount. */
	assert(!scan(&f) && claims == 0 && exists);
	ks_orphan_mark_owned(&f, busy);
	assert(f.kicks == 1);
	assert(scan(&f) && claims == 1);
	assert(orphan_wait_find(&f, busy));
	for (unsigned i = 0; i < 10000; i++)
		release(&f, 2);
	assert(f.kicks == 1 && claims == 1);
	release(&f, 1);
	assert(f.kicks == 2);
	held = false;
	assert(!scan(&f) && !exists && !orphan_wait_find(&f, busy));
	// An open writeback failure leaves the orphan for offline fsck.
	exists = held = true;
	ks_orphan_mark_owned(&f, busy);
	ks_orphan_mark_retained(&f, busy);
	assert(!scan(&f) && exists && orphan_wait_find(&f, busy));
	ks_orphan_clear_waiting(&f);
	// A last release racing registration cannot be lost: pending schedules HZ.
	exists = held = register_race = true;
	ks_orphan_mark_owned(&f, busy);
	assert(scan(&f));
	assert(!held && orphan_wait_find(&f, busy));
	assert(!scan(&f) && !exists);
	// Missing RAM ownership is never permission to free another mount's orphan.
	exists = held = oom = true;
	ks_orphan_mark_owned(&f, busy);
	assert(!scan(&f));
	oom = false;
	assert(!orphan_wait_find(&f, busy));
	held = false;
	assert(!scan(&f) && exists);
	ks_orphan_mark_owned(&f, busy);
	assert(!scan(&f) && !exists);
	// Another client removed the queue entry: prune the stale advisory node.
	exists = held = true;
	ks_orphan_mark_owned(&f, busy);
	exists = false;
	assert(!scan(&f) && !orphan_wait_find(&f, busy));
	f.stopping = true;
	release(&f, 1);
	ks_orphan_clear_waiting(&f);
	assert(!orphan_wait_find(&f, busy));
	puts("KSTQR_ORPHAN_WAKE_PASS local_owner=1 unrelated=10000 retained=1 race_retry=1 "
	     "oom_safe=1 stale_pruned=1");
	return 0;
}
