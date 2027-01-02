/* SPDX-License-Identifier: GPL-3.0-only */
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
typedef uint32_t u32;
#define FS_ATTRIB 4U
#define FS_MODIFY 2U
#define FS_DELETE_SELF 1024U
struct ks_node {
  bool removed;
  unsigned kind, mode, uid, gid, links, depth;
  size_t size, xattrs_size;
  uint64_t mtime;
  unsigned char digest[32];
  struct {
    unsigned char bytes[32];
  } root;
  const char *xattrs, *inline_data;
};
#include "inotify_actual.h"
#define CHECK(x, s)                                                            \
  do {                                                                         \
    if (!(x)) {                                                                \
      fputs(s "\n", stderr);                                                   \
      exit(1);                                                                 \
    }                                                                          \
  } while (0)
int main(void) {
  struct ks_node before = {.kind = 1,
                           .mode = 0644,
                           .links = 1,
                           .size = 1,
                           .mtime = 1,
                           .inline_data = "a"};
  struct ks_node own = before;
  own.inline_data = "b";
  own.mtime = 2;
  u32 local = ks_notify_node_mask(&before, &own);
  assert(local == FS_MODIFY);
  struct ks_node latest = own;
  latest.mode = 0600;
  CHECK(ks_notify_remote_mask(&before, &latest, local) == FS_ATTRIB,
        "remote chmod must survive local write");
  CHECK(!ks_notify_remote_mask(&before, &own, local),
        "own write must not echo");
  struct ks_node own_attr = before;
  own_attr.mode = 0600;
  local = ks_notify_node_mask(&before, &own_attr);
  assert(local == FS_ATTRIB);
  latest = own_attr;
  latest.inline_data = "z";
  latest.mtime = 3;
  CHECK(ks_notify_remote_mask(&before, &latest, local) == FS_MODIFY,
        "remote data must survive local chmod");
  CHECK(!ks_notify_remote_mask(&before, &own_attr, local),
        "own chmod must not echo");
  CHECK(ks_notify_remote_mask(&before, &latest, 0) == (FS_MODIFY | FS_ATTRIB),
        "remote-only changes must retain both classes");
  latest = own;
  latest.links = 0;
  CHECK(ks_notify_remote_mask(&before, &latest, FS_MODIFY) ==
            (FS_ATTRIB | FS_DELETE_SELF),
        "remote unlink must survive local write");
  local = ks_notify_node_mask(&before, &latest);
  CHECK(!ks_notify_remote_mask(&before, &latest, local),
        "own unlink must not echo");
  puts("INOTIFY_LOCAL_MASK_PASS remote_attributes remote_data remote_unlink "
       "own_echo");
  return 0;
}
