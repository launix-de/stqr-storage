/* SPDX-License-Identifier: GPL-3.0-only */
#include <assert.h>
#include <errno.h>
#include <stdint.h>
#include <string.h>
typedef unsigned char u8;
typedef uint64_t u64;
#define min_t(t, a, b) ((t)(a) < (t)(b) ? (t)(a) : (t)(b))
struct ks_fs { unsigned snapshots, reads, released; int error; u64 size; };
struct ks_node { u64 size; };
struct ks_snapshot { struct ks_node node; struct ks_fs *owner; };
struct ks_read_window { struct ks_fs *fs; int id; u64 offset; size_t length; };
static int ks_snapshot(struct ks_fs *fs, int id, struct ks_snapshot *s)
{
	assert(id == 7);
	s->owner = fs;
	s->node.size = fs->snapshots++ ? fs->size : 12;
	return 0;
}
static void ks_snapshot_free(struct ks_snapshot *s) { s->owner->released++; }
static int ks_read(struct ks_fs *fs, struct ks_node *node, u8 *p, size_t n, u64 offset)
{
	assert(offset == 4 && n == node->size - offset);
	memset(p, fs->reads++ ? 'N' : 'X', n);
	return fs->error ? fs->error : fs->reads == 1 ? -EAGAIN : 0;
}
#include "../read_window.h"
int main(void)
{
	struct ks_fs fs = {.size = 7};
	struct ks_read_window job = {&fs, 7, 4, 8};
	u8 buf[8];
	size_t n = 0;
	assert(!ks_fill_read_window(&job, buf, &n));
	assert(n == 3 && !memcmp(buf, "NNN\0\0\0\0\0", 8));
	assert(fs.snapshots == 2 && fs.released == 2);
	fs = (struct ks_fs){.size = 4};
	assert(!ks_fill_read_window(&job, buf, &n));
	assert(!n && !memcmp(buf, (u8[8]){0}, 8) && fs.reads == 1);
	fs = (struct ks_fs){.error = -EIO};
	assert(ks_fill_read_window(&job, buf, &n) == -EIO && fs.snapshots == 1);
	fs = (struct ks_fs){.error = -EAGAIN, .size = 12};
	assert(ks_fill_read_window(&job, buf, &n) == -EAGAIN);
	assert(fs.snapshots == 4 && fs.released == 4);
}
