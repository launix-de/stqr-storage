// SPDX-License-Identifier: GPL-3.0-only
/* Mutable data/index pages: same addresses and redo format as the Go library.
 */
static bool owns_data_block(const struct ks_node *node, const struct segment *part,
			    u64 position)
{
	stqr_object_id owner;
	u64 base, unit = SQ_CHUNK;
	if (part->lower || nullid(part->id) || part->offset > position)
		return false;
	base = position - part->offset;
	if (!(base % unit) && !stable_id(node->identity, 0, 0, base / unit, &owner) &&
	    eqid(owner, part->id))
		return true;
	if (!(base % 4096) && !stable_id(node->identity, 0, 0, base / 4096, &owner) &&
	    eqid(owner, part->id))
		return true;
	/* Go materializes legacy lower slices into a separately derived owner
	 * namespace. Random/shared legacy IDs are never freed online. */
	return !(base % 4096) && !stable_id(node->identity, 2, 0, base / 4096, &owner) &&
	       eqid(owner, part->id);
}
static bool index_kept(const struct ks_node *node, size_t parts, stqr_object_id id)
{
	unsigned level = 0;
	size_t count = parts, slot;
	if (!node->depth)
		return false;
	do {
		count = (count + 1023) / 1024;
		level++;
		for (slot = 0; slot < count; slot++) {
			stqr_object_id want;
			if (!stable_id(node->identity, 1, level, slot, &want) && eqid(want, id))
				return true;
		}
	} while (count > 1 && level < 16);
	return false;
}
static int collect_index_ids(struct ks_fs *f, stqr_object_id id, unsigned depth,
			     struct segments *ids)
{
	struct buf b = {0};
	stqr_info info;
	struct segment mark = {.id = id, .length = 1};
	unsigned version, count, i;
	int err;
	if (!depth || nullid(id))
		return 0;
	err = segment_add(ids, mark);
	if (err || depth == 1)
		return err;
	err = get_object(f, id, (void **)&b.p, &b.n, &info);
	if (err)
		return err;
	if (b.n < 10 || memcmp(b.p, "STIX", 4)) {
		drop(&b);
		return -EUCLEAN;
	}
	take(&b, 4);
	version = readnum(&b, 2);
	count = readnum(&b, 4);
	if (version < 1 || version > 3 || !count || count > 1024) {
		drop(&b);
		return -EUCLEAN;
	}
	for (i = 0; i < count; i++) {
		stqr_object_id child;
		const u8 *p;
		bool lower = false;
		readnum(&b, 8);
		p = take(&b, 32);
		if (!p) {
			err = -EUCLEAN;
			break;
		}
		memcpy(child.bytes, p, 32);
		readnum(&b, version == 1 ? 4 : 8);
		if (version == 2)
			readnum(&b, 8);
		if (version == 3)
			lower = boolean(&b);
		if (b.err) {
			err = b.err;
			break;
		}
		if (!lower && !nullid(child)) {
			err = collect_index_ids(f, child, depth - 1, ids);
			if (err)
				break;
		}
	}
	drop(&b);
	return err;
}
/* Only the right spine changes when extending a file. Carry a split to
 * the parent in the same STIX layout used by build_segments. */
static int extend_index(struct ks_fs *f, struct ks_node *node, stqr_object_id id, u64 size,
			unsigned level, u64 slot, u64 trim, const struct segments *tail,
			struct segments *out)
{
	struct segments page = {0}, children = {0};
	stqr_object_id want;
	int err = stable_id(node->identity, 1, level, slot, &want);
	if (err)
		return err;
	if (!eqid(id, want))
		return -EOPNOTSUPP;
	err = index_segments_range(f, NULL, id, size, level, 0, size, true, &page);
	if (err)
		goto done;
	if (level > 1) {
		struct segment last = page.p[--page.n];
		if (nullid(last.id) || trim > last.length || slot > (U64_MAX - 1023) / 1024) {
			err = -EOPNOTSUPP;
			goto done;
		}
		err = extend_index(f, node, last.id, last.length, level - 1, slot * 1024 + page.n,
				   trim, tail, &children);
		tail = &children;
	} else {
		while (trim && page.n) {
			struct segment *last = &page.p[page.n - 1];
			u64 n = min(trim, last->length);
			trim -= n;
			last->length -= n;
			if (!last->length)
				page.n--;
		}
		if (trim)
			err = -EOPNOTSUPP;
	}
	for (size_t i = 0; !err && i < tail->n; i++)
		err = segment_add(&page, tail->p[i]);
	if (!err)
		err = build_level(f, node, &page, level, slot, out);
done:
	sq_free(page.p);
	sq_free(children.p);
	return err;
}

/* Data is never part of a newly generated STFT intent. A successful
 * completion is a visibility barrier. Only sync requires persistence. */
static int put_data(struct ks_fs *f, struct ks_edit_completion *job, stqr_object_id id,
		    const void *data, size_t n, u64 offset, u64 expected, bool create)
{
	job->id = id;
	job->payload = true;
	job->data = data;
	job->size = n;
	job->offset = offset;
	job->full = create || (!offset && n == SQ_CHUNK);
	job->options.accepted = 1;
	job->options.absent = create;
	job->options.has_length = expected != 0;
	job->options.length = expected;
	int err = stqr_request_id(&job->options.request_id);
	return err ? err : edit_submit(f, job);
}

/* Never write through an inherited or shared extent. On a contested
 * allocation use an independent ID until the inode CAS picks a winner. */
static int prepare_mutable_write(struct ks_fs *f, struct ks_snapshot *old, struct ks_node *next,
				 u64 off, const void *const *buffers, size_t count, bool retry,
				 bool append)
{
	struct segments before = {0}, after = {0}, root = {0};
	u64 end = off + count, size = old->node.size, length = max(size, end);
	u64 first = round_down(off, (u64)SQ_CHUNK), stop = round_down(end - 1, (u64)SQ_CHUNK);
	bool grow = old->node.depth && !old->node.lower && end > size &&
		    (first >= size || size - first < SQ_CHUNK);
	bool inplace = old->node.depth && !old->node.lower && end <= size;
	size_t capacity = (stop - first) / SQ_CHUNK + 2, nr = 0;
	struct ks_edit_completion *jobs = kcalloc(capacity, sizeof(*jobs), GFP_NOFS);
	u8 *edges[2] = {0};
	int err = 0;
	if (!jobs)
		return -ENOMEM;
	/* A sparse extension has no overlapping chunks. Append its hole and
	 * payload to the right spine without walking the old file index. */
	if (old->node.depth && first < size && (grow || inplace)) {
		u64 n = min(size, stop + SQ_CHUNK) - first;
		if (n)
			err = index_segments_range(f, NULL, old->node.root, size, old->node.depth,
						   first, n, false, &before);
		u64 at = first;
		for (size_t i = 0; !err && i < before.n; i++) {
			struct segment part = before.p[i];
			stqr_object_id want;
			err = stable_id(next->identity, 0, 0, at / SQ_CHUNK, &want);
			if (err)
				break;
			if (part.lower || part.offset ||
			    part.length != min_t(u64, SQ_CHUNK, size - at) ||
			    !eqid(part.id, want)) {
				grow = inplace = false;
				sq_free(before.p);
				before = (struct segments){0};
				break;
			}
			at += part.length;
		}
	}
	if (!err && !grow && !inplace && old->node.depth) {
		err = index_segments(old->node.lower ? f->lower : f, old->node.root, size,
				     old->node.depth, &before);
		if (!err && old->node.lower)
			for (size_t i = 0; i < before.n; i++)
				before.p[i].lower = !nullid(before.p[i].id);
		if (!err)
			err = slice_segments(&after, &before, 0, min(first, size));
	}
	if (!err && !old->node.depth && size && first) {
		struct segment prefix = {.length = size};
		err = retry ? sq_random(prefix.id.bytes, 32)
			    : stable_id(next->identity, 0, 0, 0, &prefix.id);
		if (!err)
			err = put_data(f, &jobs[nr++], prefix.id, old->node.inline_data, size, 0, 0,
				       true);
		if (!err)
			err = segment_add(&after, prefix);
	}
	if (!err && first > size)
		err = segment_add(&after, (struct segment){.length = first - size});
	for (u64 at = first; !err && at <= stop; at += SQ_CHUNK) {
		struct segment part = {.length = min_t(u64, SQ_CHUNK, length - at)};
		u64 a = max(at, off), z = min(end, at + part.length);
		size_t prior = at < size ? min_t(u64, size - at, SQ_CHUNK) : 0;
		const u8 *src = (const u8 *)buffers[(a - off) / KS_WRITEBACK_BYTES] +
				(a - off) % KS_WRITEBACK_BYTES;
		bool extend = part.length > prior;
		err = stable_id(next->identity, 0, 0, at / SQ_CHUNK, &part.id);
		if (err)
			break;
		if (append && grow && prior && !retry) {
			/* A POSIX append may not choose EOF twice after a lost reply. Use the
			 * existing whole-image retry proof only for its shared partial tail. */
			stqr_options opt = {.accepted = 1};
			stqr_info info;
			void *raw = NULL;
			size_t n = 0;
			err = get_object(f, part.id, &raw, &n, &info);
			if (!err && n != prior)
				err = -EAGAIN;
			if (!err)
				err = stqr_request_id(&opt.request_id);
			if (!err) {
				struct ks_rpc *rpc = ks_rpc_lock(f, part.id);
				err = edit_cas(f, rpc, part.id, &opt, raw, n, src, z - a, a - at,
					       false);
				mutex_unlock(&rpc->lock);
			}
			sq_free(raw);
		} else if (inplace || (grow && prior && !retry)) {
			err = put_data(f, &jobs[nr++], part.id, src, z - a, a - at,
				       extend ? prior : 0, false);
		} else {
			if (retry)
				err = sq_random(part.id.bytes, 32);
			if (err)
				break;
			if (z - a != part.length) {
				u8 *buf = edges[at != first] = sq_alloc(part.length);
				if (!buf) {
					err = -ENOMEM;
					break;
				}
				memset(buf, 0, part.length);
				if (prior)
					err = ks_read(f, &old->node, buf, prior, at);
				if (err)
					break;
				memcpy(buf + (a - at), src, z - a);
				src = buf;
			}
			err = put_data(f, &jobs[nr++], part.id, src, part.length, 0, 0, true);
		}
		if (!err && !inplace)
			err = segment_add(&after, part);
	}
	for (size_t i = 0; i < nr; i++)
		if (jobs[i].submitted) {
			int rc = edit_complete(f, &jobs[i]);
			if (!err || err == -EAGAIN)
				if (rc)
					err = rc;
		}
	kfree(jobs);
	sq_free(edges[0]);
	sq_free(edges[1]);
	if (!err && grow) {
		err = extend_index(f, next, old->node.root, size, next->depth, 0, size - min(first, size),
				   &after, &root);
		if (err == -EOPNOTSUPP) {
			/* Older trees may use arbitrary page IDs or end in a hole. Repack
			 * their index once, keeping the already submitted payload. */
			struct segments all = {0}, merged = {0};
			err = index_segments(f, old->node.root, size, old->node.depth, &all);
			if (!err)
				err = slice_segments(&merged, &all, 0, min(first, size));
			for (size_t i = 0; !err && i < after.n; i++)
				err = segment_add(&merged, after.p[i]);
			if (!err)
				err = build_segments(f, next, &merged);
			sq_free(all.p);
			sq_free(merged.p);
			goto done;
		}
		if (!err && root.n > 1) {
			struct segments top = {0};
			err = next->depth >= 16
				  ? -EFBIG
				  : build_level(f, next, &root, ++next->depth, 0, &top);
			sq_free(root.p);
			root = top;
		}
		if (!err) {
			next->root = root.p[0].id;
			next->size = end;
		}
	} else if (!err && !inplace) {
		if (stop + SQ_CHUNK < size)
			err = slice_segments(&after, &before, stop + SQ_CHUNK, size);
		if (!err)
			err = build_segments(f, next, &after);
	}
done:
	sq_free(root.p);
	sq_free(before.p);
	sq_free(after.p);
	return err;
}
static int prepare_mutable_resize(struct ks_fs *f, struct ks_snapshot *old, struct ks_node *next,
				  u64 size)
{
	struct segments before = {0}, after = {0};
	int err = 0;
	if (old->node.depth) {
		err = index_segments(old->node.lower ? f->lower : f, old->node.root, old->node.size,
				     old->node.depth, &before);
		if (!err && old->node.lower)
			for (size_t j = 0; j < before.n; j++)
				if (!nullid(before.p[j].id))
					before.p[j].lower = true;
	} else if (old->node.size) {
		struct segment part = {.length = old->node.size};
        struct ks_edit_completion job = {0};
        err=sq_random(part.id.bytes,32);
        if (!err) err=put_data(f,&job,part.id,old->node.inline_data,part.length,0,0,true);
        if (!err) err=edit_complete(f,&job);
		if (!err)
			err = segment_add(&before, part);
	}
	if (!err)
		err = slice_segments(&after, &before, 0, min(size, old->node.size));
    /* The visible extent bounds reads. Detach the suffix without rewriting
     * it under readers of an older inode. Re-extension adds a zero hole. */
	if (!err && size > old->node.size) {
		struct segment gap = {.length = size - old->node.size};
		err = segment_add(&after, gap);
	}
 if (!err)err=build_segments(f,next,&after);
 sq_free(before.p);
 sq_free(after.p);
 return err;
}
