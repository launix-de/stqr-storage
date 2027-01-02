/* SPDX-License-Identifier: GPL-3.0-only */
#include <assert.h>
#include <errno.h>
#include <limits.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#define container_of(p, t, m) ((t *)((char *)(p) - offsetof(t, m)))
#define PAGECACHE_TAG_DIRTY 1
#define PAGECACHE_TAG_WRITEBACK 2
#define HZ 100
#define kfree free
#define READ_ONCE(x) (x)
#define spin_lock(x) ((void)(x))
#define spin_unlock(x) ((void)(x))
typedef int fl_owner_t;
struct list_head {
  struct list_head *next, *prev;
};
static void list_init(struct list_head *h) { h->next = h->prev = h; }
static void list_add_tail(struct list_head *n, struct list_head *h) {
  n->prev = h->prev;
  n->next = h;
  h->prev->next = n;
  h->prev = n;
}
static void list_del_init(struct list_head *n) {
  n->next->prev = n->prev;
  n->prev->next = n->next;
  list_init(n);
}
#define list_first_entry_or_null(h, t, m)                                      \
  ((h)->next == (h) ? NULL : container_of((h)->next, t, m))
struct work_struct {
  void (*run)(struct work_struct *);
};
struct delayed_work {
  struct work_struct work;
};
#define to_delayed_work(w) container_of(w, struct delayed_work, work)
struct workqueue_struct {
  struct delayed_work *pending;
  unsigned delay;
};
struct semaphore {
  unsigned available;
};
typedef struct {
  int value;
} atomic_t;
static int atomic_read(const atomic_t *a) { return a->value; }
static void atomic_inc(atomic_t *a) { a->value++; }
static void atomic_dec(atomic_t *a) { a->value--; }
#define atomic64_read atomic_read
struct ks_fs {
  struct semaphore close_slots;
  atomic_t close_pending, wb_pending;
  int close_lock, close_wait;
  struct list_head closing;
  struct delayed_work close_work;
  struct workqueue_struct *close_queue;
  bool stopping;
};
struct super_block {
  struct ks_fs *s_fs_info;
};
struct address_space {
  unsigned tags;
  int error;
  struct ks_fs *fs;
  bool blocked;
};
struct ks_inode {
  unsigned writeback_preparing;
  int writeback_lock;
};
struct inode {
  struct super_block *i_sb;
  struct address_space *i_mapping;
  unsigned holds;
  struct ks_inode ki;
};
#define KS_I(i) (&(i)->ki)
struct file {
  struct inode *inode;
  void *private_data;
  int observed_error;
};
struct ks_file_reference {
  unsigned users;
  bool retained;
};
static unsigned submissions, checkpoints, released, small_starts;
static bool close_hotpath;
static int publication_error;
static void ihold(struct inode *i) { i->holds++; }
static void iput(struct inode *i) {
  assert(i->holds);
  i->holds--;
}
static void down(struct semaphore *s) {
  assert(s->available);
  s->available--;
}
static void up(struct semaphore *s) { s->available++; }
static bool mapping_tagged(struct address_space *m, unsigned tag) {
  return (m->tags & tag) != 0;
}
static void mapping_set_error(struct address_space *m, int err) {
  m->error = err;
}
static void wake_up_all(int *w) { (void)w; }
static int __attribute__((unused))
file_check_and_advance_wb_err(struct file *f) {
  int e = f->observed_error;
  f->observed_error = 0;
  return e;
}
static struct inode *file_inode(struct file *f) { return f->inode; }
static bool queue_delayed_work(struct workqueue_struct *q,
                               struct delayed_work *w, unsigned delay) {
  if (q->pending)
    return false;
  q->pending = w;
  q->delay = delay;
  return true;
}
static bool mod_delayed_work(struct workqueue_struct *q, struct delayed_work *w,
                             unsigned delay) {
  q->pending = w;
  q->delay = delay;
  return true;
}
static void ks_close_progress(struct ks_fs *f);
static void ack(struct address_space *m, int error) {
  assert(m->tags & PAGECACHE_TAG_WRITEBACK);
  atomic_dec(&m->fs->wb_pending);
  m->tags = error ? PAGECACHE_TAG_DIRTY : 0;
  m->error = error;
  m->blocked = error != 0;
  ks_close_progress(m->fs);
}
static int filemap_flush(struct address_space *m) {
  assert(!close_hotpath);
  if (m->blocked)
    return -EAGAIN;
  submissions++;
  m->tags = PAGECACHE_TAG_WRITEBACK;
  atomic_inc(&m->fs->wb_pending);
  return 0;
}
static int file_write_and_wait_range(struct file *f, loff_t start, loff_t end) {
  (void)start;
  (void)end;
  if (close_hotpath) {
    fputs("CLOSE_WAITED_FOR_PUBLICATION\n", stderr);
    exit(7);
  }
  struct address_space *m = f->inode->i_mapping;
  if (m->tags & PAGECACHE_TAG_DIRTY) {
    m->blocked = false;
    assert(!filemap_flush(m));
  }
  if (m->tags & PAGECACHE_TAG_WRITEBACK)
    ack(m, publication_error);
  return publication_error;
}
static int ks_checkpoint(struct ks_fs *f) {
  (void)f;
  checkpoints++;
  return 0;
}
static void ks_start_small_writes(struct file *f) {
  (void)f;
  small_starts++;
}
static void ks_put_reference(struct inode *inode, struct ks_file_reference *ref,
                             bool retained) {
  (void)inode;
  assert(ref->users);
  ref->users--;
  ref->retained |= retained;
  released++;
}
#include "close_actual.h"
static void tick(struct ks_fs *f) {
  struct workqueue_struct *q = f->close_queue;
  assert(q->pending);
  struct delayed_work *w = q->pending;
  q->pending = NULL;
  w->work.run(&w->work);
}
static struct file opened(struct inode *i, struct ks_file_reference *ref) {
  struct ks_file_handle *h = calloc(1, sizeof(*h));
  assert(h);
  h->reference = ref;
  ref->users++;
  return (struct file){i, h, 0};
}
static void close_file(struct file *f) {
  close_hotpath = true;
  assert(!ks_flush_file(f, 0));
  assert(!ks_release_file(f->inode, f));
  close_hotpath = false;
  assert(!f->private_data);
}
int main(void) {
  struct workqueue_struct q = {0};
  struct ks_fs fs = {.close_slots = {64}, .close_queue = &q};
  list_init(&fs.closing);
  fs.close_work.work.run = ks_close_worker;
  struct super_block sb = {&fs};
  struct address_space map = {PAGECACHE_TAG_DIRTY, 0, &fs, false};
  struct inode inode = {.i_sb = &sb, .i_mapping = &map};
  struct ks_file_reference ref = {0};
  struct file f = opened(&inode, &ref);
  close_file(&f);
  assert(q.pending && inode.holds == 1 && ref.users == 1 &&
         fs.close_slots.available == 63 && !submissions && !checkpoints);
  tick(&fs);
  assert(!q.pending && map.tags == PAGECACHE_TAG_WRITEBACK &&
         inode.holds == 1 && ref.users == 1 && submissions == 1);
  /* The original descriptor is gone and the worker has returned while the
   * accepted reply is held back. A reopen keeps independent lifetime ownership.
   */
  struct file reopened = opened(&inode, &ref);
  ack(&map, 0);
  assert(q.pending && q.delay == 0);
  tick(&fs);
  assert(inode.holds == 0 && ref.users == 1 && fs.close_slots.available == 64 &&
         !checkpoints);
  close_file(&reopened);
  assert(!q.pending && !ref.users);
  /* Cover the interval in which the iterator cleared dirty but has not yet
   * set writeback: it is not legal to retire the inode in that interval. */
  inode.ki.writeback_preparing = 1;
  f = opened(&inode, &ref);
  close_file(&f);
  tick(&fs);
  assert(inode.holds == 1 && ref.users == 1);
  inode.ki.writeback_preparing = 0;
  ks_close_progress(&fs);
  tick(&fs);
  assert(!inode.holds && !ref.users);
  /* A failed ACK keeps dirty bytes and the orphan guard alive. Retrying is
   * delayed only while no acknowledgement can wake the retirement worker. */
  map.tags = PAGECACHE_TAG_DIRTY;
  f = opened(&inode, &ref);
  close_file(&f);
  tick(&fs);
  ack(&map, -EIO);
  tick(&fs);
  assert(map.error == -EIO && map.tags == PAGECACHE_TAG_DIRTY &&
         ref.users == 1 && inode.holds == 1 && q.pending && q.delay == HZ);
  /* dup-close reports already observed errors without submitting or waiting. */
  f = opened(&inode, &ref);
  f.observed_error = -EIO;
  close_hotpath = true;
  assert(ks_flush_file(&f, 0) == -EIO);
  assert(!ks_flush_file(&f, 0));
  close_hotpath = false;
  publication_error = -EIO;
  assert(ks_fsync(&f, 0, LLONG_MAX, 0) == -EIO && !checkpoints);
  publication_error = 0;
  assert(!ks_fsync(&f, 0, LLONG_MAX, 0) && checkpoints == 1 &&
         small_starts == 2);
  tick(&fs);
  close_file(&f);
  assert(!inode.holds && !ref.users && fs.close_slots.available == 64);
  /* Saturated handoffs coalesce to one nonwaiting dispatcher. ACK events
   * release all ownership before teardown, without polling ordinary writes. */
  struct address_space maps[64];
  struct inode inodes[64];
  struct ks_file_reference refs[64] = {0};
  for (unsigned n = 0; n < 64; n++) {
    maps[n] = (struct address_space){PAGECACHE_TAG_DIRTY, 0, &fs, false};
    inodes[n] = (struct inode){.i_sb = &sb, .i_mapping = &maps[n]};
    f = opened(&inodes[n], &refs[n]);
    close_file(&f);
  }
  assert(!fs.close_slots.available && atomic_read(&fs.close_pending) == 64);
  tick(&fs);
  assert(!q.pending);
  for (unsigned n = 0; n < 64; n++) {
    ack(&maps[n], 0);
  }
  tick(&fs);
  assert(fs.close_slots.available == 64 && !atomic_read(&fs.close_pending));
  for (unsigned n = 0; n < 64; n++)
    assert(!inodes[n].holds && !refs[n].users);
  assert(released > 64);
  puts("ASYNC_CLOSE_PASS event_completion lifetime reopen delayed_error "
       "explicit_sync bounded_drain");
  return 0;
}
