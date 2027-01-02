// SPDX-License-Identifier: GPL-3.0-only
/* Included by vfs.c. Remote writes have no local VFS syscall. Compare two
 * committed images on the receiving mount, never invent open/close events. */
#ifdef CONFIG_FSNOTIFY
#include <linux/delay.h>

static bool ks_notify_content_changed(const struct ks_node *old, const struct ks_node *new)
{
	return old->size != new->size || old->mtime != new->mtime || old->depth != new->depth ||
		memcmp(old->digest, new->digest, 32) || memcmp(old->root.bytes, new->root.bytes, 32) ||
		(!old->depth && old->size && memcmp(old->inline_data, new->inline_data, old->size));
}
static u32 ks_notify_node_mask(const struct ks_node *old, const struct ks_node *new)
{
	u32 mask = 0;
	if (old->mode != new->mode || old->uid != new->uid || old->gid != new->gid ||
	    old->links != new->links || old->xattrs_size != new->xattrs_size ||
	    (old->xattrs_size && memcmp(old->xattrs, new->xattrs, old->xattrs_size)))
		mask |= FS_ATTRIB;
	if (old->kind == 1 && ks_notify_content_changed(old, new))
		mask |= FS_MODIFY;
	if ((old->links && !new->links) || (!old->removed && new->removed))
		mask |= FS_DELETE_SELF;
	return mask;
}
static u32 ks_notify_remote_mask(const struct ks_node *old, const struct ks_node *new,
				u32 local_mask)
{
	return ks_notify_node_mask(old, new) & ~local_mask;
}
u32 ks_notify_local_mask(stqr_object_id id, const void *before, size_t before_size,
			 const void *after, size_t after_size)
{
	struct ks_node *nodes = kmalloc_array(2, sizeof(*nodes), GFP_NOFS);
	u32 mask = FS_ATTRIB | FS_MODIFY | FS_DELETE_SELF | FS_CREATE | FS_DELETE | FS_MOVE;
	if (nodes && !ks_decode_cached(id, before, before_size, &nodes[0]) &&
	    !ks_decode_cached(id, after, after_size, &nodes[1])) {
		mask = ks_notify_node_mask(&nodes[0], &nodes[1]);
		/* VFS supplies the native namespace events for our directory edit. */
		if (nodes[1].kind == 2 && ks_notify_content_changed(&nodes[0], &nodes[1]))
			mask |= FS_CREATE | FS_DELETE | FS_MOVE;
	}
	kfree(nodes);
	return mask;
}

static void ks_name_event(struct inode *dir, struct ks_entry *e, u32 mask, u32 cookie)
{
	struct qstr name = QSTR_INIT(e->name, strlen(e->name));
	struct inode *child = ilookup5(dir->i_sb, ks_inode_hash(e->id), inode_match, e->id.bytes);
	if (e->kind == 2)
		mask |= FS_ISDIR;
	if (!child) {
		/* Linux 6.8 derives the superblock from the event data. As in
		 * fsnotify_create(), a negative dentry can describe a name
		 * before lookup. Keep it unhashed and local to this event. */
		struct dentry *parent = d_find_alias(dir);
		struct dentry *entry;

		if (!parent)
			return;
		entry = d_alloc(parent, &name);
		if (entry) {
			fsnotify_name(mask, entry, FSNOTIFY_EVENT_DENTRY, dir, &entry->d_name, cookie);
			dput(entry);
		}
		dput(parent);
		return;
	}
	fsnotify_name(mask, child, FSNOTIFY_EVENT_INODE, dir, &name, cookie);
	if (mask & FS_MOVED_TO)
		fsnotify_inode(child, FS_MOVE_SELF);
	iput(child);
}

/* Entries are sorted. Only an unambiguous single identity moved within this
 * directory can carry a rename cookie. Coalesced changes use create/delete. */
static void ks_diff_names(struct inode *dir, struct ks_entry *a, size_t na,
			  struct ks_entry *b, size_t nb)
{
	struct ks_entry *from = NULL, *to = NULL;
	size_t i = 0, j = 0;
	unsigned removed = 0, added = 0;
	while (i < na || j < nb) {
		int cmp = i == na ? 1 : j == nb ? -1 : strcmp(a[i].name, b[j].name);
		bool changed = !cmp && memcmp(a[i].id.bytes, b[j].id.bytes, 32);
		if (cmp < 0) {
			if (removed++)
				ks_name_event(dir, from, FS_DELETE, 0);
			from = &a[i];
		}
		if (cmp > 0 || changed) {
			if (added++)
				ks_name_event(dir, to, FS_CREATE, 0);
			to = &b[j];
		}
		i += cmp <= 0;
		j += cmp >= 0;
	}
	if (removed == 1 && added == 1 && !memcmp(from->id.bytes, to->id.bytes, 32)) {
		u32 cookie = fsnotify_get_cookie();
		ks_name_event(dir, from, FS_MOVED_FROM, cookie);
		ks_name_event(dir, to, FS_MOVED_TO, cookie);
	} else {
		if (from)
			ks_name_event(dir, from, FS_DELETE, 0);
		if (to)
			ks_name_event(dir, to, FS_CREATE, 0);
	}
}

static void ks_notify_directory(struct ks_fs *f, struct inode *dir, struct ks_node *old,
				struct ks_node *new, struct ks_entry *entries, size_t count,
				bool local)
{
	struct ks_entry *next, *inline_old = NULL;
	size_t n;
	if (ks_directory(f, new, &next, &n))
		return;
	if (!local) {
		if (!entries && !old->depth && !ks_directory(f, old, &inline_old, &count))
			entries = inline_old;
		if (entries)
			ks_diff_names(dir, entries, count, next, n);
	}
	sq_free(inline_old);
	sq_free(next);
}

/* Re-arm INVALIDATE before delivery, including on local edits where the VFS
 * supplies the events. A transient STFL marker is not a committed image.
 * Leave a stalled transaction to normal recovery, never help it from here. */
static int ks_notify_rearm(struct ks_fs *f, stqr_object_id id, struct ks_snapshot *s)
{
	for (unsigned attempt = 0; attempt < 8 && !READ_ONCE(f->stopping); attempt++) {
		int err = ks_cache_get(f, id, &s->raw, &s->raw_len, &s->info);
		if (err != -ENODATA && err)
			return err;
		if (!err && (s->raw_len != 38 || memcmp(s->raw, "STFL", 4))) {
			err = ks_decode_cached(id, s->raw, s->raw_len, &s->node);
			if (!err) {
				s->node.identity = id;
				sq_hash(256, s->raw, s->raw_len, s->node.head_digest);
			}
			return err;
		}
		ks_snapshot_free(s);
		msleep(1U << attempt);
	}
	return -EAGAIN;
}

void ks_notify_change(struct ks_fs *f, stqr_object_id id, const void *raw, size_t len,
		      struct ks_entry *entries, size_t count, u32 local_mask)
{
	struct ks_snapshot s = {0};
	struct ks_node *old = NULL, *new = &s.node;
	struct inode *i;
	struct dentry *alias = NULL;
	unsigned flags, mask = 0;
	int err;

	if (READ_ONCE(f->stopping))
		return;
	flags = enter_fs(f);
	i = ilookup5(f->sb, ks_inode_hash(id), inode_match, id.bytes);
	if (!i)
		goto out;
	alias = d_find_alias(i);
	if (!READ_ONCE(i->i_fsnotify_mask)) {
		bool parent_watched = false;
		if (alias) {
			struct dentry *parent = dget_parent(alias);
			parent_watched = fsnotify_inode_watches_children(d_inode(parent));
			dput(parent);
		}
		if (!parent_watched)
			goto out;
	}
	old = kmalloc(sizeof(*old), GFP_NOFS);
	if (!old || ks_decode_cached(id, raw, len, old))
		goto out;
	err = ks_notify_rearm(f, id, &s);
	if (err == -ENOENT && !(local_mask & FS_DELETE_SELF))
		fsnotify_inode(i, FS_DELETE_SELF);
	if (err)
		goto out;
	if (S_ISDIR(i->i_mode) && !new->removed && READ_ONCE(i->i_fsnotify_mask))
		ks_notify_directory(f, i, old, new, entries, count,
				    local_mask & (FS_CREATE | FS_DELETE | FS_MOVE));
	mask = ks_notify_remote_mask(old, new, local_mask);
	if (mask & (FS_ATTRIB | FS_MODIFY)) {
		if (alias)
			fsnotify_dentry(alias, mask & (FS_ATTRIB | FS_MODIFY));
		else
			fsnotify_inode(i, mask & (FS_ATTRIB | FS_MODIFY));
	}
	if (mask & FS_DELETE_SELF)
		fsnotify_inode(i, FS_DELETE_SELF);
out:
	kfree(old);
	ks_snapshot_free(&s);
	dput(alias);
	iput(i);
	leave_fs(f, flags);
}
#endif
