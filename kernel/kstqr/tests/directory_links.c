// SPDX-License-Identifier: GPL-3.0-only
#include <assert.h>
#include <errno.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
typedef uint32_t u32;
#define U32_MAX UINT32_MAX
#define min_t(t, a, b) ((t)(a) < (t)(b) ? (t)(a) : (t)(b))
typedef struct {
  unsigned char bytes[32];
} stqr_object_id;
struct ks_fs {
  int unused;
};
struct ks_node {
  u32 links;
  unsigned kind, depth;
  uint64_t mtime, ctime;
  stqr_object_id identity;
};
struct ks_entry {
  char name[256];
  stqr_object_id id;
  unsigned char kind;
};
struct ks_snapshot {
  struct ks_node node;
};
struct buf {
  void *p;
  size_t n;
  int err;
};
struct segment {
  size_t length;
  stqr_object_id id;
};
struct segments {
  struct segment *p;
};
static unsigned gets, frees, fail_at, blobs;
static int ks_snapshot(struct ks_fs *f, stqr_object_id id,
                       struct ks_snapshot *s) {
  (void)f;
  gets++;
  if (fail_at && gets == fail_at)
    return -EIO;
  s->node.kind = id.bytes[0];
  return 0;
}
static void ks_snapshot_free(struct ks_snapshot *s) {
  (void)s;
  frees++;
}
static void sort(void *p, size_t n, size_t z,
                 int (*cmp)(const void *, const void *), void *x) {
  (void)x;
  qsort(p, n, z, cmp);
}
static void put(struct buf *b, const void *p, size_t n) {
  (void)p;
  b->n += n;
}
static void number(struct buf *b, uint64_t v, int n) {
  (void)v;
  b->n += n;
}
static void blob(struct buf *b, const void *p, size_t n) { put(b, p, n + 8); }
static uint64_t ktime_get_real_ns(void) { return 123; }
static int blob_bytes(struct ks_fs *f, struct ks_node *n, void *p, size_t z) {
  (void)f;
  (void)n;
  (void)p;
  (void)z;
  blobs++;
  return 0;
}
static int stable_id(stqr_object_id id, unsigned a, unsigned b, size_t c,
                     stqr_object_id *out) {
  (void)id;
  (void)a;
  (void)b;
  (void)c;
  (void)out;
  return 0;
}
static int segment_add(struct segments *s, struct segment r) {
  (void)s;
  (void)r;
  return 0;
}
static int retire_pages(struct ks_fs *f, struct ks_node *a, struct ks_node *b,
                        struct segments *s) {
  (void)f;
  (void)a;
  (void)b;
  (void)s;
  return 0;
}
#define sq_free free
#include "directory_links_actual.h"
int main(void) {
  struct ks_fs f = {0};
  struct ks_entry *e = calloc(1575, sizeof(*e));
  assert(e);
  for (size_t i = 0; i < 1575; i++) {
    snprintf(e[i].name, sizeof(e[i].name), "%08zu", i);
    e[i].id.bytes[0] = 1;
  }
  struct ks_node n = {.kind = 2, .links = 2};
  struct buf b = {0};
  // The already-snapshotted removed regular child cannot affect directory
  // nlink.
  assert(!directory_image(&f, &n, e, 1574, 0, &b));
  if (gets) {
    fprintf(stderr, "unrelated child snapshots: %u\n", gets);
    return 1;
  }
  assert(n.links == 2 && blobs == 1);
  // Repeated deletion has O(N) directory serialization but zero child RPCs.
  for (size_t count = 1573; count; count--) {
    b = (struct buf){0};
    assert(!directory_image(&f, &n, e, count, 0, &b));
  }
  assert(!gets);
  // Every rename/exchange combination compared with direct 2+#subdirectory
  // counts.
  for (unsigned same = 0; same < 2; same++)
    for (unsigned ex = 0; ex < 2; ex++)
      for (unsigned sk = 1; sk <= 2; sk++)
        for (unsigned dk = 0; dk <= 2; dk++) {
          if (ex && !dk)
            continue;
          int l, r;
          directory_rename_links(same, ex, sk, dk, dk != 0, &l, &r);
          unsigned src = sk == 2, dst = dk == 2;
          int wantl = same ? (ex ? 0 : -(int)dst)
                           : (ex ? (int)dst - (int)src : -(int)src);
          int wantr = same ? 0 : (int)src - (int)dst;
          assert(l == wantl && r == wantr);
          struct ks_node left = {.links = 2 + src + (same ? dst : 0)},
                         right = {.links = 2 + dst};
          assert(!directory_links(&f, &left, e, 0, l));
          assert(!directory_links(&f, &right, e, 0, r));
          assert(left.links == (unsigned)(2 + src + (same ? dst : 0) + wantl));
        }
  n.links = U32_MAX;
  assert(directory_links(&f, &n, e, 0, 1) == -EMLINK && n.links == U32_MAX);
  n.links = 2;
  assert(directory_links(&f, &n, e, 0, -1) == -EUCLEAN && n.links == 2);
  n.links = 0;
  assert(directory_links(&f, &n, e, 0, 0) == -EUCLEAN);
  // Legacy sentinel counts the AFTER image once, independent of the requested
  // delta.
  e[2].id.bytes[0] = 2;
  e[11].id.bytes[0] = 2;
  n.links = 1;
  gets = frees = 0;
  assert(!directory_links(&f, &n, e, 16, -1));
  assert(n.links == 4 && gets == 16 && frees == 16);
  gets = frees = 0;
  assert(!directory_links(&f, &n, e, 16, 0) && gets == 0);
  n.links = 1;
  gets = frees = 0;
  fail_at = 5;
  assert(directory_links(&f, &n, e, 16, 0) == -EIO && n.links == 1 &&
         frees == 4);
  free(e);
  puts("KSTQR_DIRECTORY_LINKS_PASS current=1575 unrelated_reads=0 legacy=16");
  return 0;
}
