// SPDX-License-Identifier: GPL-3.0-only
/* Mount-local RAM ownership for unlinked inodes. A crash loses this list;
 * offline filesystem fsck then reclaims unreachable payload. */
struct ks_orphan_waiter {
	struct hlist_node hash;
	stqr_object_id id;
	bool retained;
	stqr_object_id *remaining;
	size_t remaining_count, next_delete;
};
static u32 orphan_wait_key(stqr_object_id id)
{
	u32 key;
	memcpy(&key, id.bytes, sizeof(key));
	return key;
}
static struct ks_orphan_waiter *orphan_wait_find(struct ks_fs *f, stqr_object_id id)
{
	struct ks_orphan_waiter *w;
	hash_for_each_possible(f->orphan_waiting, w, hash, orphan_wait_key(id))
		if (!memcmp(w->id.bytes, id.bytes, sizeof(id.bytes)))
			return w;
	return NULL;
}
static void orphan_wait_set(struct ks_fs *f, stqr_object_id id, bool waiting)
{
	struct ks_orphan_waiter *fresh, *w;
	spin_lock(&f->orphan_wait_lock);
	w = orphan_wait_find(f, id);
	if (!waiting && w) {
		hash_del(&w->hash);
		sq_free(w->remaining);
		kfree(w);
	}
	spin_unlock(&f->orphan_wait_lock);
	if (!waiting || w)
		return;
	/* Allocation may sleep: no index lock is held across it or storage I/O. */
	fresh = kmalloc(sizeof(*fresh), GFP_NOFS);
	if (!fresh)
		return;
	spin_lock(&f->orphan_wait_lock);
	if (!orphan_wait_find(f, id)) {
		fresh->id = id;
		fresh->retained = false;
		fresh->remaining = NULL;
		fresh->remaining_count = fresh->next_delete = 0;
		hash_add(f->orphan_waiting, &fresh->hash, orphan_wait_key(id));
		fresh = NULL;
	}
	spin_unlock(&f->orphan_wait_lock);
	kfree(fresh);
}
void ks_orphan_released(struct ks_fs *f, stqr_object_id id)
{
	bool waiting;
	spin_lock(&f->orphan_wait_lock);
	struct ks_orphan_waiter *w = orphan_wait_find(f, id);
	waiting = w && !w->retained;
	spin_unlock(&f->orphan_wait_lock);
	if (waiting)
		ks_schedule_orphans(f);
}
/* Only the mount that unlinked the final name may reclaim this orphan.
 * This RAM record is intentionally lost on crash; offline fsck then sweeps it. */
void ks_orphan_mark_owned(struct ks_fs *f, stqr_object_id id)
{
	orphan_wait_set(f, id, true);
	ks_schedule_orphans(f);
}
void ks_orphan_mark_retained(struct ks_fs *f, stqr_object_id id)
{
	struct ks_orphan_waiter *w;
	spin_lock(&f->orphan_wait_lock);
	w = orphan_wait_find(f, id);
	if (w)
		w->retained = true;
	spin_unlock(&f->orphan_wait_lock);
}
void ks_orphan_clear_waiting(struct ks_fs *f)
{
	struct ks_orphan_waiter *w;
	struct hlist_node *next;
	unsigned bucket;
	spin_lock(&f->orphan_wait_lock);
	hash_for_each_safe(f->orphan_waiting, bucket, next, w, hash)
	{
		hash_del(&w->hash);
		sq_free(w->remaining);
		kfree(w);
	}
	spin_unlock(&f->orphan_wait_lock);
}
static int delete_orphan_object(struct ks_fs *f, stqr_object_id id)
{
	struct ks_rpc *rpc = ks_rpc_lock(f, id);
	stqr_options opt = {0};
	int err = stqr_request_id(&opt.request_id);
	ks_cache_forget(f, id);
	while (!err) {
        u64 epoch = rpc->reconnect_epoch;
        int status = 0;
		err = ks_delete_locked(rpc, id, &opt, &status);
		if (!(err == -EAGAIN ? (status == 0 || status == 503) :
              ks_transport_retryable(NULL, err)))
			break;
		err = ks_rpc_retry(f, rpc, epoch, status);
	}
	mutex_unlock(&rpc->lock);
	ks_cache_forget(f, id);
	return err == -ENOENT ? 0 : err;
}
static int collect_orphan(struct ks_fs *f, stqr_object_id id)
{
	struct ks_snapshot *s = sq_alloc(sizeof(*s));
	struct segments data = {0}, indexes = {0};
	struct ks_orphan_waiter *w;
	stqr_object_id *remaining = NULL;
	size_t remaining_count = 0;
	u64 position = 0;
	int err;
	if (!s)
		return -ENOMEM;
	if (ks_orphan_local_open(f, id)) {
		err = -EBUSY;
		goto out;
	}
	spin_lock(&f->orphan_wait_lock);
	w = orphan_wait_find(f, id);
	spin_unlock(&f->orphan_wait_lock);
	if (!w) {
		err = -ENOENT;
		goto out;
	}
	if (w->remaining)
		goto delete_pending;
	ks_cache_forget(f, id);
	err = ks_plain_snapshot(f, id, s);
	if (err == -ENOENT) {
		err = f->lower ? ks_overlay_prune_orphan(f, id) : 0;
		goto out;
	}
	if (err)
		goto out;
	if (!s->node.removed && s->node.links) {
		err = 0;
		goto out;
	}
	/* O_PATH and init_special_inode file operations do not enter our
	 * open/release hooks. Keep symlink/FIFO/socket metadata for offline
	 * recovery rather than claiming their local handle lifetime is known. */
	if (s->node.kind != 1 && s->node.kind != 2) {
		err = 0;
		goto out;
	}
	if (s->node.depth && !s->node.lower) {
		err = index_segments(f, s->node.root, s->node.size, s->node.depth, &data);
		if (!err)
			err = collect_index_ids(f, s->node.root, s->node.depth, &indexes);
	}
	if (err)
		goto out;
	/* Save the complete list in this mount's RAM before deleting the head.
	 * A failed payload DELETE can then be retried after the head is gone. */
	if (data.n >= SIZE_MAX / sizeof(*remaining) ||
	    indexes.n >= SIZE_MAX / sizeof(*remaining) - data.n - 1) {
		err = -E2BIG;
		goto out;
	}
	remaining = sq_alloc((data.n + indexes.n + 1) * sizeof(*remaining));
	if (!remaining) {
		err = -ENOMEM;
		goto out;
	}
	remaining[remaining_count++] = id;
	for (size_t i = 0; i < data.n; i++) {
		struct segment *part = &data.p[i];
		/* Legacy/random/shared references do not prove private ownership.
		 * Only canonical blocks derived from this inode may be freed online. */
		if (owns_data_block(&s->node, part, position))
			remaining[remaining_count++] = part->id;
		position += part->length;
	}
	for (size_t i = 0; i < indexes.n; i++)
		if (index_kept(&s->node, data.n, indexes.p[i].id))
			remaining[remaining_count++] = indexes.p[i].id;
	w->remaining = remaining;
	w->remaining_count = remaining_count;
	w->next_delete = 0;
	remaining = NULL;
delete_pending:
	while (w->next_delete < w->remaining_count) {
		err = delete_orphan_object(f, w->remaining[w->next_delete]);
		if (err)
			goto out;
		w->next_delete++;
	}
	err = 0;
out:
	sq_free(remaining);
	ks_snapshot_free(s);
	sq_free(s);
	sq_free(data.p);
	sq_free(indexes.p);
	return err;
}
int ks_collect_orphans(struct ks_fs *f, bool *pending)
{
	stqr_object_id *ids;
	struct ks_orphan_waiter *w;
	struct hlist_node *next;
	unsigned bucket;
	size_t count = 0, at = 0, start, batch;
	int err = 0;
	*pending = false;
	if (f->readonly) {
		return 0;
	}
	ids = sq_alloc(64 * sizeof(*ids));
	if (!ids)
		return -ENOMEM;
	spin_lock(&f->orphan_wait_lock);
	hash_for_each_safe(f->orphan_waiting, bucket, next, w, hash)
		if (!w->retained)
			count++;
	start = count ? f->orphan_cursor % count : 0;
	batch = min_t(size_t, count, 64);
	hash_for_each_safe(f->orphan_waiting, bucket, next, w, hash) {
		if (w->retained)
			continue;
		size_t rank = (at + count - start) % count;
		if (rank < batch)
			ids[rank] = w->id;
		at++;
	}
	spin_unlock(&f->orphan_wait_lock);
	*pending = batch < count;
	for (size_t index = 0; index < batch; index++) {
		err = collect_orphan(f, ids[index]);
		if (!err)
			orphan_wait_set(f, ids[index], false);
		if (err == -EBUSY || err == -EAGAIN) {
			*pending = true;
			err = 0;
		}
		if (err)
			break;
		cond_resched();
	}
	if (count)
		f->orphan_cursor = (start + batch) % count;
	sq_free(ids);
	return err;
}
