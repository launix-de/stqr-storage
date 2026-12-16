/* SPDX-License-Identifier: GPL-3.0-only */
#include "conflict.h"
/* A size change between snapshot and guarded read makes ks_read return
 * -EAGAIN. Reacquire the head before completing locked folios. Returning
 * them not uptodate on the first conflict turns a retry into a VM I/O error. */
static int ks_fill_read_window(struct ks_read_window *job, u8 *buffer, size_t *bytes)
{
	struct ks_fs *f = job->fs;
	u64 offset = job->offset;

	unsigned delay = 0;
	for (;;) {
		struct ks_snapshot snapshot = {0};
		int err = ks_snapshot(f, job->id, &snapshot);
		size_t length = 0;

		if (!err && offset < snapshot.node.size) {
			length = min_t(u64, job->length, snapshot.node.size - offset);
			err = ks_read(f, &snapshot.node, buffer, length, offset);
		}
		ks_snapshot_free(&snapshot);
		if (err == -EAGAIN) {
			err = ks_conflict_wait(f, &delay);
			if (err)
				return err;
			continue;
		}
		if (err)
			return err;
		/* A failed attempt may have copied bytes beyond the new EOF. */
		if (length < job->length)
			memset(buffer + length, 0, job->length - length);
		*bytes = length;
		return 0;
	}
}
