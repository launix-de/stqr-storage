/* SPDX-License-Identifier: GPL-3.0-only */
#include <assert.h>
#include <errno.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
typedef uint32_t u32;
typedef struct {
  unsigned char bytes[32];
} stqr_object_id;
typedef struct {
  int unused;
} stqr_info;
struct ks_fs {
  bool readonly;
  struct ks_fs *lower;
};
struct ks_snapshot {
  int unused;
};
static const stqr_object_id ks_root_id = {{1}};
static int initial, direct, initialized, reopened, snapshots, gets, creates,
    overlays;
static int ks_snapshot(struct ks_fs *f, stqr_object_id id,
                       struct ks_snapshot *out) {
  (void)f;
  (void)id;
  (void)out;
  return ++snapshots == 1 ? initial : reopened;
}
static int get_object(struct ks_fs *f, stqr_object_id id, void **raw, size_t *n,
                      stqr_info *i) {
  (void)f;
  (void)id;
  (void)i;
  gets++;
  *n = 1;
  *raw = malloc(1);
  return direct;
}
static int ks_initialize(struct ks_fs *f, u32 uid, u32 gid) {
  (void)f;
  assert(uid == 42 && gid == 43);
  creates++;
  return initialized;
}
static int ks_overlay_initialize(struct ks_fs *f, const char *whitelist) {
  assert(f->lower && whitelist);
  overlays++;
  return initialized;
}
#define sq_free free
#include "autoinit_actual.h"
static int run(struct ks_fs *f) {
  struct ks_snapshot root = {0};
  return ks_open_root(f, 42, 43, "allowed/", &root);
}
static void reset(void) {
  initial = -ENOENT;
  direct = -ENOENT;
  initialized = reopened = 0;
  snapshots = gets = creates = overlays = 0;
}
int main(void) {
  struct ks_fs f = {0}, lower = {0};
  reset();
  assert(run(&f) == 0);
  assert(creates == 1 && gets == 1 && snapshots == 2);
  reset();
  initial = 0;
  assert(!run(&f) && !creates && !gets && snapshots == 1);
  reset();
  f.readonly = true;
  assert(run(&f) == -ENOENT && !creates && !gets);
  f.readonly = false;
  for (unsigned i = 0; i < 4; i++) {
    int errors[] = {-EACCES, -EIO, -EINTR, -EUCLEAN};
    int error = errors[i];
    reset();
    initial = error;
    assert(run(&f) == error && !creates && !gets);
  }
  reset();
  direct = 0;
  assert(run(&f) == -ENOENT && !creates &&
         gets == 1); // existing unresolved intent
  reset();
  direct = -EACCES;
  assert(run(&f) == -EACCES && !creates);
  reset();
  direct = -EIO;
  assert(run(&f) == -EIO && !creates);
  reset();
  initialized = -EAGAIN;
  assert(!run(&f) && creates == 1 && snapshots == 2); // CAS loser opens winner
  reset();
  initialized = -EIO;
  assert(run(&f) == -EIO && creates == 1 && snapshots == 1);
  reset();
  f.lower = &lower;
  assert(!run(&f) && overlays == 1 && !creates);
  reset();
  f.readonly = true;
  assert(run(&f) == -ENOENT && !overlays);
  f.readonly = false;
  reset();
  direct = 0;
  assert(run(&f) == -ENOENT && !overlays);
  puts("KSTQR_AUTOINIT_PASS missing_only readonly concurrency_reopen "
       "errors_preserved");
  return 0;
}
