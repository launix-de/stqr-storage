// SPDX-License-Identifier: GPL-3.0-only
#include "kstqr.h"
#include "block.h"
#include "conflict.h"
#include "port.h"
#include <linux/backing-dev.h>
#include <linux/file.h>
#include <linux/fsnotify.h>
#include <linux/fs_context.h>
#include <linux/fs_parser.h>
#include <linux/hex.h>
#include <linux/ktime.h>
#include <linux/migrate.h>
#include <linux/mm.h>
#include <linux/module.h>
#include <linux/namei.h>
#include <linux/nsproxy.h>
#include <linux/pagemap.h>
#include <linux/sched/mm.h>
#include <linux/seq_file.h>
#include <linux/splice.h>
#include <linux/statfs.h>
#include <linux/uio.h>
#include <linux/writeback.h>
#include <linux/version.h>
#if LINUX_VERSION_CODE < KERNEL_VERSION(6, 9, 0)
#define inode_state_read_once(inode) READ_ONCE((inode)->i_state)
#endif
#include <linux/xattr.h>
#include <linux/posix_acl.h>
#include "adaptive.h"
#include <net/net_namespace.h>
#define KS_READ_BYTES (1U << 20)
#define KS_READ_FOLIOS (KS_READ_BYTES / PAGE_SIZE)
#define KS_MAGIC 0x53545152
struct ks_context {
	char *url, *username, *password;
 char *bucket_name,*lower_name;
	stqr_id bucket, lower;
	char *whitelist, *device;
	struct file *boot_lifetime;
	unsigned timeout, cache_bytes;
	bool create, readonly, bd, log_format, cache_fixed;
};
static const struct inode_operations ks_dir_ops, ks_file_ops, ks_symlink_ops;
static const struct xattr_handler *const ks_xattrs[];
static const struct file_operations ks_dir_fops, ks_file_fops;
static const struct address_space_operations ks_aops;
static unsigned enter_fs(struct ks_fs *f)
{
	unsigned flags = memalloc_nofs_save();
	(void)f;
	return flags;
}
static void leave_fs(struct ks_fs *f, unsigned flags)
{
	(void)f;
	memalloc_nofs_restore(flags);
}
static umode_t node_mode(const struct ks_node *n)
{
	unsigned type = S_IFREG;
	switch (n->kind) {
	case 2:
		type = S_IFDIR;
		break;
	case 3:
		type = S_IFLNK;
		break;
	case 4:
		type = S_IFIFO;
		break;
	case 5:
		type = S_IFSOCK;
		break;
	}
	return type | n->mode;
}
static void update_inode(struct inode *i, const struct ks_node *n, const stqr_info *info)
{
	struct ks_fs *f = i->i_sb->s_fs_info;
	struct ks_cache_stamp stamp = {0};
	bool covered = n->kind == 1 &&
		ks_cache_stamp(n->inherited && f->lower ? f->lower : f, KS_I(i)->id, info, &stamp);
	stqr_proof proof = info->proof;

	mutex_lock(&KS_I(i)->metadata_lock);
	if (n->kind == 1 && (!covered || memcmp(&KS_I(i)->data_stamp, &stamp, sizeof(stamp))))
		WRITE_ONCE(KS_I(i)->invalidate, true);
	KS_I(i)->data_stamp = stamp;
	if (n->directory_proof)
		KS_I(i)->directory_proof = *n->directory_proof;
	else
		memset(&KS_I(i)->directory_proof, 0, sizeof(KS_I(i)->directory_proof));
	/* Only a live subscription proves cached contents across calls. */
	if (!proof.cursor || memcmp(&KS_I(i)->proof, &proof, sizeof(proof)))
		WRITE_ONCE(KS_I(i)->invalidate, true);
	KS_I(i)->proof = proof;
	KS_I(i)->upper_absent = n->upper_absent;
	/* ACLs have the same lifetime as the observed inode attributes. */
	if (n->xattrs_size > 4)
		forget_all_cached_acls(i);
	else {
		set_cached_acl(i, ACL_TYPE_ACCESS, NULL);
		set_cached_acl(i, ACL_TYPE_DEFAULT, NULL);
	}
	i->i_mode = node_mode(n);
	set_nlink(i, n->removed ? 0 : n->links);
	i_uid_write(i, n->uid);
	i_gid_write(i, n->gid);
	if (!mapping_tagged(i->i_mapping, PAGECACHE_TAG_DIRTY) &&
	    !mapping_tagged(i->i_mapping, PAGECACHE_TAG_WRITEBACK)) {
		i_size_write(i, n->size);
		inode_set_mtime_to_ts(i, ns_to_timespec64(n->mtime));
		inode_set_atime_to_ts(i, ns_to_timespec64(n->atime));
		inode_set_ctime_to_ts(i, ns_to_timespec64(n->ctime));
	} else if (!f->lower) {
		/* Size and timestamps still describe local dirty data. */
		KS_I(i)->proof.cursor = 0;
	}
	WRITE_ONCE(KS_I(i)->revalidate, false);
	i->i_blocks = DIV_ROUND_UP_ULL(n->size, 512);
	mutex_unlock(&KS_I(i)->metadata_lock);
}
static int inode_match(struct inode *i, void *data) { return !memcmp(KS_I(i)->id.bytes, data, 32); }
static int inode_set(struct inode *i, void *data)
{
	struct ks_fs *f = i->i_sb->s_fs_info;
	memcpy(KS_I(i)->id.bytes, data, 32);
	spin_lock(&f->inode_lock);
	list_add_tail(&KS_I(i)->mount_list, &f->inodes);
	spin_unlock(&f->inode_lock);
	return 0;
}
static unsigned long ks_inode_hash(stqr_object_id id)
{
	unsigned long hash = 0;
	for (unsigned k = 0; k < 32; k++)
		hash = hash * 31 + id.bytes[k];
	return hash;
}
static unsigned long ks_ino(stqr_object_id id)
{
	unsigned long ino;
	if (!memcmp(id.bytes, ks_root_id.bytes, 32))
		return 1;
	memcpy(&ino, id.bytes, sizeof(ino));
	return ino < 2 ? ks_inode_hash(id) | 2 : ino;
}
static struct inode *get_inode(struct super_block *sb, stqr_object_id id, const struct ks_node *n,
			       const stqr_info *info)
{
	struct inode *i;
	i = iget5_locked(sb, ks_inode_hash(id), inode_match, inode_set, id.bytes);
	if (!i)
		return ERR_PTR(-ENOMEM);
	if (inode_state_read_once(i) & I_NEW) {
		i->i_ino = ks_ino(id);
		i->i_op = n->kind == 2	 ? &ks_dir_ops
			  : n->kind == 3 ? &ks_symlink_ops
					 : &ks_file_ops;
		i->i_fop = n->kind == 2 ? &ks_dir_fops : &ks_file_fops;
		i->i_mapping->a_ops = &ks_aops;
		mapping_set_stable_writes(i->i_mapping);
		if (n->kind == 4 || n->kind == 5)
			init_special_inode(i, node_mode(n), 0);
		update_inode(i, n, info);
		unlock_new_inode(i);
	} else
		update_inode(i, n, info);
	return i;
}
/* Both namespace layers must still have uninterrupted subscription coverage. */
static bool overlay_proof_current(struct ks_fs *f, const struct ks_directory_proof *p)
{
	return p->valid && ks_cache_stamp_current(f, ks_root_id, &p->root) &&
	       (!p->has_lower || ks_cache_stamp_current(f->lower, p->lower_id, &p->lower));
}
/* Plain STFS attributes are already decoded in the VFS inode. Match the
 * exact subscription and cursor while holding metadata_lock, so a concurrent
 * refresh cannot substitute its observation. Overlays need both layers.
 * Page contents still require the independent page_stamp check below. */
static bool ks_plain_attrs_current(struct inode *i)
{
	struct ks_fs *f = i->i_sb->s_fs_info;
	struct ks_inode *ki = KS_I(i);
	stqr_proof live;
	bool valid;

	if (f->lower)
		return false;
	mutex_lock(&ki->metadata_lock);
	valid = i->i_nlink && ki->proof.cursor && !ki->revalidate &&
		!mapping_tagged(i->i_mapping, PAGECACHE_TAG_DIRTY) &&
		!mapping_tagged(i->i_mapping, PAGECACHE_TAG_WRITEBACK) &&
		ks_cache_proof(f, ki->id, &live) &&
		!memcmp(&ki->proof, &live, sizeof(live));
	mutex_unlock(&ki->metadata_lock);
	return valid;
}
static int refresh_inode(struct inode *i)
{
	struct ks_fs *f = i->i_sb->s_fs_info;
	bool attrs_current = false;
	if (ks_plain_attrs_current(i))
		return 0;
	if (f->lower && S_ISDIR(i->i_mode)) {
		struct ks_directory_proof before, after;
		mutex_lock(&KS_I(i)->metadata_lock);
		before = KS_I(i)->directory_proof;
		attrs_current = overlay_proof_current(f, &before);
		mutex_unlock(&KS_I(i)->metadata_lock);
		if (attrs_current)
			return 0;
		int cached = ks_overlay_refresh_directory_attrs(f, KS_I(i)->id, &before, &after);
		if (cached < 0)
			return cached;
		if (cached) {
			mutex_lock(&KS_I(i)->metadata_lock);
			/* A concurrent metadata refresh may already describe a different
			 * row. Never certify those attributes using our earlier cut. */
			if (!memcmp(&KS_I(i)->directory_proof, &before, sizeof(before))) {
				KS_I(i)->directory_proof = after;
				attrs_current = true;
			}
			mutex_unlock(&KS_I(i)->metadata_lock);
			if (attrs_current)
				return 0;
		}
	}
	struct ks_snapshot s;
	int err = ks_snapshot(i->i_sb->s_fs_info, KS_I(i)->id, &s);
	if (!err) {
		update_inode(i, &s.node, &s.info);
		ks_snapshot_free(&s);
	}
	return err;
}
struct ks_dentry {
	struct ks_directory_proof overlay;
	stqr_proof parent_proof;
};
/* A directory resize invalidates the requested length as well as the
 * guard. Fetch both again and retain only the matching parent proof. */
static int ks_lookup_current(struct ks_fs *f, stqr_object_id parent, const struct qstr *name,
			     struct ks_snapshot *s, stqr_object_id *id, bool *found)
{
	unsigned delay = 0;
	for (;;) {
		int err = ks_snapshot(f, parent, s);
		if (!err)
			err = ks_directory_lookup(f, &s->node, name->name, name->len, id, found);
		if (err != -EAGAIN)
			return err;
		ks_snapshot_free(s);
		err = ks_conflict_wait(f, &delay);
		if (err)
			return err;
	}
}

static struct dentry *ks_lookup(struct inode *parent, struct dentry *d, unsigned flags)
{
	struct ks_fs *f = parent->i_sb->s_fs_info;
	struct ks_snapshot s = {0}, child = {0};
	struct ks_directory_proof lookup_proof = {0};
	struct ks_entry plain, *entries = NULL;
	struct inode *i = NULL;
	size_t n, k;
	unsigned saved = enter_fs(f);
	int err;
	(void)flags;
	if (f->lower) {
		stqr_object_id id;
		err = ks_overlay_lookup(f, KS_I(parent)->id, d->d_name.name, &id, &lookup_proof);
		if (err == -ENOENT) {
			err = 0;
			n = 0;
		} else if (!err) {
			entries = sq_alloc(sizeof(*entries));
			if (!entries)
				err = -ENOMEM;
			else {
				strscpy(entries[0].name, d->d_name.name, 256);
				entries[0].id = id;
				n = 1;
			}
		}
	} else {
		bool found;
		err = ks_lookup_current(f, KS_I(parent)->id, &d->d_name, &s, &plain.id, &found);
		if (!err) {
			entries = &plain;
			n = found ? 1 : 0;
			strscpy(plain.name, d->d_name.name, sizeof(plain.name));
		}
	}
	if (!err)
		for (k = 0; k < n; k++)
			if (!strcmp(entries[k].name, d->d_name.name)) {
				err = ks_snapshot(f, entries[k].id, &child);
				if (!err && child.node.removed)
					err = -ENOENT;
				if (!err) {
					i = get_inode(parent->i_sb, entries[k].id, &child.node,
						      &child.info);
					if (IS_ERR(i)) {
						err = PTR_ERR(i);
						i = NULL;
					}
				}
				break;
			}
	if (!err) {
		struct ks_dentry *proof = kmalloc(sizeof(*proof), GFP_NOFS);
		if (proof) {
			proof->overlay = lookup_proof;
			proof->parent_proof = s.info.proof;
			d->d_fsdata = proof;
		}
	}
	ks_snapshot_free(&s);
	ks_snapshot_free(&child);
	if (entries != &plain)
		sq_free(entries);
	leave_fs(f, saved);
	if (err)
		return ERR_PTR(err);
	return d_splice_alias(i, d);
}
/* Returning zero tells VFS to invalidate this dentry and can detach
 * submounts. A failed attribute refresh says nothing about name identity. */
static int ks_refresh_binding(struct dentry *d)
{
	int err = d_inode(d) ? refresh_inode(d_inode(d)) : 0;

	return err ? err : 1;
}
static int ks_revalidate_common(struct inode *parent, const struct qstr *name, struct dentry *d,
				unsigned flags)
{
	struct ks_dentry *proof;
	struct ks_fs *f = parent->i_sb->s_fs_info;
	stqr_proof cached_proof;
	if (flags & LOOKUP_RCU)
		return -ECHILD;
	if (f->lower) {
		struct ks_directory_proof binding = {0}, observed = {0};
		stqr_object_id id;
		int err;
		spin_lock(&d->d_lock);
		if (d->d_fsdata)
			binding = ((struct ks_dentry *)d->d_fsdata)->overlay;
		spin_unlock(&d->d_lock);
		if (!(flags & LOOKUP_REVAL) && overlay_proof_current(f, &binding))
			return ks_refresh_binding(d);
		/* A stale proof requires a fresh name check, not invalidation of an
		 * unchanged directory alias. Spliced aliases can retain the old proof. */
		err = ks_overlay_lookup(f, KS_I(parent)->id, d->d_name.name, &id, &observed);
		if (err && err != -ENOENT)
			return err;
		if (d_inode(d) &&
		    (err == -ENOENT || memcmp(id.bytes, KS_I(d_inode(d))->id.bytes, 32)))
			return 0;
		if (!d_inode(d) && err != -ENOENT)
			return 0;
		spin_lock(&d->d_lock);
		if (d->d_fsdata)
			((struct ks_dentry *)d->d_fsdata)->overlay = observed;
		spin_unlock(&d->d_lock);
		return ks_refresh_binding(d);
	}

	stqr_proof parent_proof = {0};
	spin_lock(&d->d_lock);
	proof = d->d_fsdata;
	if (proof)
		parent_proof = proof->parent_proof;
	spin_unlock(&d->d_lock);
	if ((flags & LOOKUP_REVAL) || !proof || !ks_cache_proof(f, KS_I(parent)->id, &cached_proof) ||
	    memcmp(&cached_proof, &parent_proof, sizeof(cached_proof))) {
		struct ks_snapshot s = {0};
		stqr_object_id child_id;
		bool found = false, same = !d_inode(d);
		int err = ks_lookup_current(f, KS_I(parent)->id, name, &s, &child_id, &found);
		if (!err && found)
			same = d_inode(d) && !memcmp(child_id.bytes,
						     KS_I(d_inode(d))->id.bytes, 32);
		if (!found && d_inode(d))
			same = false;
		/* A sibling edit changes the parent proof, not this binding. Dropping
		 * an unchanged dentry can detach a live file bind mount. */
		if (!err && same) {
			spin_lock(&d->d_lock);
			if (d->d_fsdata)
				((struct ks_dentry *)d->d_fsdata)->parent_proof = s.info.proof;
			spin_unlock(&d->d_lock);
		}
		ks_snapshot_free(&s);
		if (err || !same)
			return err ? err : 0;
	}
	/* Re-establish child coverage without discarding an unchanged binding. */
	return ks_refresh_binding(d);
}
#if LINUX_VERSION_CODE < KERNEL_VERSION(6, 9, 0)
static int ks_revalidate(struct dentry *d, unsigned flags)
{
	return ks_revalidate_common(d_inode(d->d_parent), &d->d_name, d, flags);
}
#else
static int ks_revalidate(struct inode *parent, const struct qstr *name, struct dentry *d,
			 unsigned flags)
{
	return ks_revalidate_common(parent, name, d, flags);
}
#endif
static void ks_dentry_release(struct dentry *d) { kfree(d->d_fsdata); }
static const struct dentry_operations ks_dentry_ops = {.d_revalidate = ks_revalidate,
						       .d_release = ks_dentry_release};
static int ks_iterate(struct file *file, struct dir_context *ctx)
{
	struct inode *i = file_inode(file);
	struct ks_fs *f = i->i_sb->s_fs_info;
	struct ks_snapshot s = {0};
	struct ks_entry *entries = NULL;
	static const u8 types[] = {DT_UNKNOWN, DT_REG, DT_DIR, DT_LNK, DT_FIFO, DT_SOCK};
	size_t n, k;
	unsigned saved, delay = 0;
	int err;

	if (!dir_emit_dots(file, ctx))
		return 0;
	saved = enter_fs(f);
	for (;;) {
		err = ks_snapshot(f, KS_I(i)->id, &s);
		if (!err)
			err = ks_directory(f, &s.node, &entries, &n);
		ks_snapshot_free(&s);
		if (err != -EAGAIN)
			break;
		err = ks_conflict_wait(f, &delay);
		if (err)
			break;
	}
	leave_fs(f, saved);
	/* Legacy entries without a type hint use DT_UNKNOWN. A caller needing
	 * attributes can stat the entry without making every listing do so. */
	for (k = ctx->pos - 2; !err && k < n; k++) {
		u8 kind = entries[k].kind;

		if (!dir_emit(ctx, entries[k].name, strlen(entries[k].name),
			      ks_ino(entries[k].id), kind < ARRAY_SIZE(types) ? types[kind] : DT_UNKNOWN))
			break;
		ctx->pos = k + 3;
	}
	sq_free(entries);
	return err;
}
static int create_common(struct mnt_idmap *idmap, struct inode *parent, struct dentry *d,
			 umode_t mode, unsigned kind, const char *target)
{
	struct ks_fs *f = parent->i_sb->s_fs_info;
	struct posix_acl *access = NULL, *def = NULL;
	stqr_object_id id;
	struct ks_snapshot s;
	u32 uid = from_kuid(&init_user_ns, current_fsuid());
	u32 gid = from_kgid(&init_user_ns, current_fsgid());
	struct inode *i = NULL;
	unsigned saved;
	int err;
	if (idmap != &nop_mnt_idmap)
		return -EOPNOTSUPP;
	if (parent->i_mode & S_ISGID) {
		gid = i_gid_read(parent);
		if (kind == 2)
			mode |= S_ISGID;
	}
	if (kind != 3) {
		if (kind == 2)
			mode |= S_IFDIR;
		err = posix_acl_create(parent, &mode, &def, &access);
		if (err)
			return err;
	}
	saved = enter_fs(f);
	err = ks_newnode(f, KS_I(parent)->id, d->d_name.name, mode, uid, gid, kind, target,
			 access, def, &id);
	posix_acl_release(access);
	posix_acl_release(def);
	if (!err) {
		err = ks_snapshot(f, id, &s);
		if (!err) {
			i = get_inode(parent->i_sb, id, &s.node, &s.info);
			ks_snapshot_free(&s);
			if (IS_ERR(i))
				err = PTR_ERR(i);
		}
	}
	if (!err) {
		d_instantiate(d, i);
		refresh_inode(parent);
	}
	leave_fs(f, saved);
	return err;
}
static int ks_create_file(struct mnt_idmap *idmap, struct inode *parent, struct dentry *d,
			  umode_t mode, bool excl)
{
	(void)excl;
	return create_common(idmap, parent, d, mode, 1, NULL);
}
#if LINUX_VERSION_CODE < KERNEL_VERSION(6, 9, 0)
static int ks_mkdir(struct mnt_idmap *idmap, struct inode *parent, struct dentry *d,
		    umode_t mode)
{
	return create_common(idmap, parent, d, mode, 2, NULL);
}
#else
static struct dentry *ks_mkdir(struct mnt_idmap *idmap, struct inode *parent, struct dentry *d,
			       umode_t mode)
{
	int err = create_common(idmap, parent, d, mode, 2, NULL);
	return err ? ERR_PTR(err) : NULL;
}
#endif
static int ks_symlink(struct mnt_idmap *idmap, struct inode *parent, struct dentry *d,
		      const char *target)
{
	return create_common(idmap, parent, d, 0777, 3, target);
}
static int ks_mknod(struct mnt_idmap *idmap, struct inode *parent, struct dentry *d, umode_t mode,
		    dev_t dev)
{
	unsigned kind;
	switch (mode & S_IFMT) {
	case S_IFREG:
		kind = 1;
		break;
	case S_IFIFO:
		kind = 4;
		break;
	case S_IFSOCK:
		kind = 5;
		break;
	default:
		return -EOPNOTSUPP;
	}
	if (dev)
		return -EOPNOTSUPP;
	return create_common(idmap, parent, d, mode, kind, NULL);
}
static int ks_link_vfs(struct dentry *old, struct inode *parent, struct dentry *d)
{
	struct ks_fs *f = parent->i_sb->s_fs_info;
	struct ks_snapshot s;
	struct inode *i;
	unsigned saved = enter_fs(f);
	int err = ks_link(f, KS_I(parent)->id, d->d_name.name, KS_I(d_inode(old))->id);
	if (!err) {
		err = ks_snapshot(f, KS_I(d_inode(old))->id, &s);
		if (!err) {
			i = get_inode(parent->i_sb, s.id, &s.node, &s.info);
			ks_snapshot_free(&s);
			if (IS_ERR(i))
				err = PTR_ERR(i);
			else
				d_instantiate(d, i);
		}
		if (!err)
			refresh_inode(parent);
	}
	leave_fs(f, saved);
	return err;
}
static const char *ks_get_link(struct dentry *d, struct inode *i, struct delayed_call *done)
{
	struct ks_fs *f = i->i_sb->s_fs_info;
	struct ks_snapshot s;
	unsigned saved;
	int err;
	char *target = NULL;
	if (!d)
		return ERR_PTR(-ECHILD);
	saved = enter_fs(f);
	err = ks_snapshot(f, KS_I(i)->id, &s);
	if (!err) {
		if (s.node.kind != 3)
			err = -EINVAL;
		else {
			target = kmemdup_nul(s.node.inline_data, s.node.size, GFP_NOFS);
			if (!target)
				err = -ENOMEM;
		}
		ks_snapshot_free(&s);
	}
	leave_fs(f, saved);
	if (err)
		return ERR_PTR(err);
	set_delayed_call(done, kfree_link, target);
	return target;
}
static int remove_common(struct inode *parent, struct dentry *d, bool dir)
{
	struct ks_fs *f = parent->i_sb->s_fs_info;
	unsigned saved = enter_fs(f);
	int err = ks_remove(f, KS_I(parent)->id, d->d_name.name, dir);
	if (!err) {
		refresh_inode(d_inode(d));
		refresh_inode(parent);
		if (!d_inode(d)->i_nlink)
			ks_orphan_mark_owned(f, KS_I(d_inode(d))->id);
	}
	leave_fs(f, saved);
	return err;
}
static int ks_unlink(struct inode *parent, struct dentry *d)
{
	return remove_common(parent, d, false);
}
static int ks_rmdir(struct inode *parent, struct dentry *d)
{
	return remove_common(parent, d, true);
}
static int capture_path(struct dentry *d, stqr_object_id *ids, size_t *length)
{
	struct dentry *at = dget(d);
	*length = 0;
	for (;;) {
		struct dentry *parent;
		if (*length == 1024) {
			dput(at);
			return -E2BIG;
		}
		ids[(*length)++] = KS_I(d_inode(at))->id;
		parent = dget_parent(at);
		if (parent == at) {
			dput(parent);
			dput(at);
			return 0;
		}
		dput(at);
		at = parent;
	}
}
static int ks_rename_vfs(struct mnt_idmap *idmap, struct inode *old, struct dentry *od,
			 struct inode *new, struct dentry *nd, unsigned flags)
{
	struct ks_fs *f = old->i_sb->s_fs_info;
	stqr_object_id *paths;
	size_t from_length, to_length;
	unsigned saved;
	int err;
	if (idmap != &nop_mnt_idmap)
		return -EOPNOTSUPP;
	paths = sq_alloc(2048 * sizeof(*paths));
	if (!paths)
		return -ENOMEM;
	err = capture_path(od->d_parent, paths, &from_length);
	if (!err)
		err = capture_path(nd->d_parent, paths + 1024, &to_length);
	if (err) {
		sq_free(paths);
		return err;
	}
	saved = enter_fs(f);
	err = ks_rename(f, KS_I(old)->id, od->d_name.name, KS_I(new)->id, nd->d_name.name, flags,
			paths, from_length, paths + 1024, to_length);
	if (!err) {
		if (!(flags & RENAME_EXCHANGE) && d_inode(nd)) {
			refresh_inode(d_inode(nd));
			if (!d_inode(nd)->i_nlink)
				ks_orphan_mark_owned(f, KS_I(d_inode(nd))->id);
		}
		refresh_inode(old);
		if (new != old)
			refresh_inode(new);
	}
	leave_fs(f, saved);
	sq_free(paths);
	return err;
}
static int ks_getattr(struct mnt_idmap *idmap, const struct path *path, struct kstat *stat,
		      u32 mask, unsigned flags)
{
	struct inode *i = d_inode(path->dentry);
	struct ks_fs *f = i->i_sb->s_fs_info;
	unsigned saved = enter_fs(f);
	int err = refresh_inode(i);
	(void)flags;
	if (!err)
		generic_fillattr(idmap, mask, i, stat);
	leave_fs(f, saved);
	return err;
}
static int ks_setattr_vfs(struct mnt_idmap *idmap, struct dentry *d, struct iattr *attr)
{
	struct inode *i = d_inode(d);
	struct ks_fs *f = i->i_sb->s_fs_info;
	bool resize = attr->ia_valid & ATTR_SIZE;
	unsigned saved;
	int err;
	if (idmap != &nop_mnt_idmap)
		return -EOPNOTSUPP;
	err = setattr_prepare(idmap, d, attr);
	if (err)
		return err;
	/* Publish before explicit metadata updates so late data writeback cannot
	 * overwrite an application's timestamps. Shrink must also drain pages
	 * before discarding them. Growth keeps every queued batch inside EOF and
	 * deliberately retains the existing journald/mmap growth fast path. */
	if (resize)
		filemap_invalidate_lock(i->i_mapping);
	if (!resize || attr->ia_size < i_size_read(i) ||
	    (attr->ia_valid & (ATTR_MTIME_SET | ATTR_ATIME_SET))) {
		err = filemap_write_and_wait(i->i_mapping);
		if (err)
			goto out_resize;
	}
	saved = enter_fs(f);
	err = ks_setattr(f, KS_I(i)->id, attr);
	if (!err)
		err = refresh_inode(i);
	leave_fs(f, saved);
	if (!err && resize) {
		truncate_setsize(i, attr->ia_size);
		saved = enter_fs(f);
		WRITE_ONCE(KS_I(i)->invalidate, false);
		leave_fs(f, saved);
	}
out_resize:
	if (resize)
		filemap_invalidate_unlock(i->i_mapping);
	return err;
}
/* Refresh ordinary reads without discarding locally dirty mmap data. No RPC
 * mutex is held while waiting for writeback or locking page-cache folios.
 */
/* Metadata refreshes may precede a read (for example dentry revalidation).
 * page_stamp describes the bytes actually allowed into the page cache and is
 * only advanced after those bytes are discarded, never by a metadata lookup. */
static bool ks_pages_still_covered(struct inode *i)
{
	struct ks_fs *f = i->i_sb->s_fs_info;
	struct ks_inode *ki = KS_I(i);
	bool covered;
	mutex_lock(&ki->metadata_lock);
	covered = !memcmp(&ki->page_stamp, &ki->data_stamp, sizeof(ki->page_stamp)) &&
		(ks_cache_stamp_current(f, ki->id, &ki->data_stamp) ||
		 (f->lower && ks_cache_stamp_current(f->lower, ki->id, &ki->data_stamp)));
	if (covered) {
		WRITE_ONCE(ki->invalidate, false);
		WRITE_ONCE(ki->revalidate, false);
	}
	mutex_unlock(&ki->metadata_lock);
	return covered;
}
static int ks_revalidate_cache(struct file *file)
{
	struct inode *i = file_inode(file);
	struct ks_fs *f = i->i_sb->s_fs_info;
	struct address_space *mapping = i->i_mapping;
	unsigned saved;
	int err;
	if (mapping_tagged(mapping, PAGECACHE_TAG_DIRTY) ||
	    mapping_tagged(mapping, PAGECACHE_TAG_WRITEBACK))
		return 0;
	saved = enter_fs(f);
	err = refresh_inode(i);
	leave_fs(f, saved);
	if (err || ks_pages_still_covered(i))
		return err;
	inode_lock(i);
	filemap_invalidate_lock(mapping);
	err = filemap_write_and_wait(mapping);
	if (!err) {
		truncate_inode_pages(mapping, 0);
		saved = enter_fs(f);
		err = refresh_inode(i);
		if (!err) {
			mutex_lock(&KS_I(i)->metadata_lock);
			KS_I(i)->page_stamp = KS_I(i)->data_stamp;
			WRITE_ONCE(KS_I(i)->invalidate, false);
			WRITE_ONCE(KS_I(i)->revalidate, false);
			mutex_unlock(&KS_I(i)->metadata_lock);
		}
		leave_fs(f, saved);
	}
	filemap_invalidate_unlock(mapping);
	inode_unlock(i);
	return err;
}

/* Sample once per quarter second, including on mounts with caching disabled.
 * Concurrent samplers are harmless. Never walk VM zones for each page hit. */
static bool ks_read_pressure(struct file *file)
{
	struct ks_fs *f = file_inode(file)->i_sb->s_fs_info;
	unsigned long now = jiffies, check = READ_ONCE(f->pressure_check);

	if (!check || time_after_eq(now, check)) {
		WRITE_ONCE(f->read_pressure, si_mem_available() < (long)(totalram_pages() / 8));
		WRITE_ONCE(f->pressure_check, now + HZ / 4);
	}
	return READ_ONCE(f->read_pressure);
}

static ssize_t ks_read_iter(struct kiocb *iocb, struct iov_iter *to)
{
	struct file *file = iocb->ki_filp;
	struct file_ra_state *ra = &file->f_ra;
	unsigned limit;
	int err;

	if (iocb->ki_flags & IOCB_NOWAIT)
		return -EAGAIN;
	if (iocb->ki_flags & IOCB_DIRECT)
		return -EOPNOTSUPP;
	if (!iov_iter_count(to))
		return 0;
	err = ks_revalidate_cache(file);
	if (err)
		return err;
	/* Preserve explicit fadvise overrides and the VM's sequential ramp. */
	limit = ks_read_pressure(file) ? (64U << 10) / PAGE_SIZE : KS_READ_FOLIOS;
	if (!(file->f_mode & FMODE_RANDOM) && READ_ONCE(ra->ra_pages) <= KS_READ_FOLIOS &&
	    READ_ONCE(ra->ra_pages) != limit)
		WRITE_ONCE(ra->ra_pages, limit);
	return generic_file_read_iter(iocb, to);
}
/* Transfer coverage of complete pages only across our own append. An
 * intervening change, an overlay or a lost subscription requires a refault. */
static loff_t ks_refresh_append(struct inode *i, const struct ks_append_result *append, u64 old_size)
{
	struct ks_fs *f = i->i_sb->s_fs_info;
	struct ks_inode *ki = KS_I(i);
	struct ks_snapshot s;
	loff_t keep = 0;

	if (ks_snapshot(f, ki->id, &s))
		return 0;
	update_inode(i, &s.node, &s.info);
	if (append->before.cursor && !memcmp(append->after, s.node.head_digest, 32)) {
		struct ks_cache_stamp live;
		mutex_lock(&ki->metadata_lock);
		if (!memcmp(&ki->page_stamp, &append->before, sizeof(append->before)) &&
		    ks_cache_stamp(f, ki->id, &s.info, &live) &&
		    !memcmp(&ki->data_stamp, &live, sizeof(live))) {
			ki->page_stamp = live;
			WRITE_ONCE(ki->invalidate, false);
			keep = round_down(old_size, (u64)PAGE_SIZE);
		}
		mutex_unlock(&ki->metadata_lock);
	}
	ks_snapshot_free(&s);
	return keep;
}

/* Append must choose its offset against the shared remote inode, not only
 * this mount's cached EOF. Preserve the atomic accepted append transaction. */
static ssize_t ks_write_iter_append(struct kiocb *iocb, struct iov_iter *from)
{
	struct inode *i = file_inode(iocb->ki_filp);
	struct ks_fs *f = i->i_sb->s_fs_info;
	struct address_space *mapping = i->i_mapping;
	unsigned saved;
	void *buffer;
	ssize_t total = 0, checked;
	int err = 0;
	if (iocb->ki_flags & IOCB_NOWAIT)
		return -EAGAIN;
	if (iocb->ki_flags & IOCB_DIRECT)
		return -EOPNOTSUPP;
	if (f->lower) {
		err = ks_overlay_check_write(f, KS_I(i)->id);
		if (err)
			return err;
	}

	if (f->readonly)
		return -EROFS;
	size_t chunk = min_t(size_t, iov_iter_count(from), 1U << 20);
	buffer = sq_alloc(chunk);
	if (!buffer)
		return -ENOMEM;
	inode_lock(i);
	checked = generic_write_checks(iocb, from);
	if (checked > 0)
		err = file_remove_privs(iocb->ki_filp);
	inode_unlock(i);
	if (checked <= 0) {
		total = checked;
		goto out;
	}
	if (err)
		goto out;
	while (iov_iter_count(from)) {
		size_t n = min_t(size_t, chunk, iov_iter_count(from)), copied;
		u64 position = iocb->ki_pos;
		/* The source can itself be a kstqr mapping. Fault it before taking
		 * inode/invalidation/RPC locks needed by its fault handler.
		 */
		copied = copy_from_iter(buffer, n, from);
		if (copied != n) {
			iov_iter_revert(from, copied);
			err = -EFAULT;
			break;
		}
		inode_lock(i);
		filemap_invalidate_lock(mapping);
		err = filemap_write_and_wait(mapping);
		if (!err) {
			const void *source = buffer;
			struct ks_append_result append = {0};
			loff_t keep = 0;

			saved = enter_fs(f);
			err = ks_write(f, KS_I(i)->id, &position, &source, n, &append);
			if (!err) {
				iocb->ki_pos = position;
				total += n;
				keep = ks_refresh_append(i, &append, position - n);
				truncate_inode_pages(mapping, keep);
			}
			leave_fs(f, saved);
		}
		filemap_invalidate_unlock(mapping);
		inode_unlock(i);
		if (err) {
			iov_iter_revert(from, n);
			break;
		}
	}
out:
	sq_free(buffer);
	if (total && (iocb->ki_flags & (IOCB_DSYNC | IOCB_SYNC))) {
		int synced = ks_checkpoint(f);
		if (synced)
			return synced;
	}
	return total ? total : err;
}
struct ks_file_reference {
	struct ks_fs *fs;
	struct list_head small_write;
	struct inode *inode;
	stqr_object_id id;
	bool retained;
	unsigned users;
};
/* Allocated at open, so final fput never needs an allocation to preserve dirty
 * bytes and orphan protection until background publication completes. */
struct ks_file_handle {
	struct ks_file_reference *reference;
	struct inode *inode;
	struct list_head closing;
};
/* Completion-driven, coalesced wakeup; no close worker occupies a thread while
 * waiting for an accepted reply. Also wake on unrelated completion: it may
 * release the mount-wide writeback credit needed by another closing inode. */
static void ks_close_progress(struct ks_fs *f)
{
	if (atomic_read(&f->close_pending))
		mod_delayed_work(f->close_queue, &f->close_work, 0);
}
/* Only open groups with a successful small buffered write are candidates.
 * A dirty final release hands its reference to completion-driven retirement;
 * an open file or that handoff protects the group until publication. */
static void ks_note_small_write(struct file *file)
{
	struct ks_file_handle *handle = file->private_data;
	struct ks_file_reference *ref = handle->reference;
	struct ks_fs *f = ref->fs;

	spin_lock(&f->inode_lock);
	if (list_empty(&ref->small_write))
		list_add_tail(&ref->small_write, &f->small_writes);
	spin_unlock(&f->inode_lock);
}

/* Ordinary writes dirty Linux folios; completion does not wait for object
 * publication. Copy sources before taking inode/folio locks: the source may
 * itself fault a kstqr mapping, including this file. Keep staging bounded for
 * large writes and consume user iterators only in their submitting task. */
static ssize_t ks_write_iter_sync(struct kiocb *iocb, struct iov_iter *from)
{
	struct inode *inode = file_inode(iocb->ki_filp);
	struct ks_fs *f = inode->i_sb->s_fs_info;
	struct kiocb local = *iocb;
	ssize_t total = 0;
	size_t chunk;
	void *buffer;
	int err = 0;

	if (iocb->ki_flags & IOCB_APPEND)
		return ks_write_iter_append(iocb, from);
	if (iocb->ki_flags & IOCB_NOWAIT)
		return -EAGAIN;
	if (iocb->ki_flags & IOCB_DIRECT)
		return -EOPNOTSUPP;
	if (f->readonly)
		return -EROFS;
	if (!iov_iter_count(from))
		return 0;
	if (f->lower) {
		err = ks_overlay_check_write(f, KS_I(inode)->id);
		if (err)
			return err;
	}
	err = ks_revalidate_cache(iocb->ki_filp);
	if (err)
		return err;
	chunk = min_t(size_t, iov_iter_count(from), 1U << 20);
	buffer = sq_alloc(chunk);
	if (!buffer)
		return -ENOMEM;
	/* Sync once for the completed syscall, after dropping all write locks. */
	local.ki_flags &= ~(IOCB_DSYNC | IOCB_SYNC);
	while (iov_iter_count(from)) {
		size_t n = min_t(size_t, chunk, iov_iter_count(from));
		size_t copied = copy_from_iter(buffer, n, from);
		struct kvec vector = {.iov_base = buffer, .iov_len = n};
		struct iov_iter source;
		ssize_t written;

		if (copied != n) {
			iov_iter_revert(from, copied);
			err = -EFAULT;
			break;
		}
		iov_iter_kvec(&source, ITER_SOURCE, &vector, 1, n);
		written = generic_file_write_iter(&local, &source);
		if (written < 0) {
			iov_iter_revert(from, n);
			err = written;
			break;
		}
		iocb->ki_pos = local.ki_pos;
		total += written;
		if (written != n) {
			iov_iter_revert(from, n - written);
			break;
		}
	}
	sq_free(buffer);
	if (total && !(iocb->ki_flags & (IOCB_DSYNC | IOCB_SYNC)) &&
	    i_size_read(inode) <= PAGE_SIZE)
		ks_note_small_write(iocb->ki_filp);
	return total ? generic_write_sync(iocb, total) : err;
}

/* Asynchronous kiocbs retain their file and copied source until completion.
 * Userspace iterators must be consumed in the submitting task, never retained
 * by a work item. The completion callback runs with no inode/RPC locks held. */
struct ks_write_request {
 struct work_struct work;
 struct kiocb *iocb;
 struct file *file;
 void *data;
 size_t length;
};
static void ks_write_request_worker(struct work_struct *work)
{
 struct ks_write_request *job = container_of(work, struct ks_write_request, work);
 struct kiocb local = *job->iocb;
 struct kvec vector = { .iov_base = job->data, .iov_len = job->length };
 struct iov_iter source;
 ssize_t result;
 local.ki_complete = NULL;
 iov_iter_kvec(&source, ITER_SOURCE, &vector, 1, job->length);
 result = ks_write_iter_sync(&local, &source);
 job->iocb->ki_pos = local.ki_pos;
 job->iocb->ki_complete(job->iocb, result);
 fput(job->file);
 sq_free(job->data);
 kfree(job);
}
static ssize_t ks_write_iter(struct kiocb *iocb, struct iov_iter *from)
{
 struct ks_write_request *job;
 size_t length;
 if (is_sync_kiocb(iocb)) return ks_write_iter_sync(iocb, from);
 if (iocb->ki_flags & IOCB_NOWAIT) return -EAGAIN;
 if (iocb->ki_flags & IOCB_DIRECT) return -EOPNOTSUPP;
 length = min_t(size_t, iov_iter_count(from), 1U << 20);
 if (!length) return 0;
 job = kzalloc(sizeof(*job), GFP_KERNEL);
 if (!job) return -ENOMEM;
 job->data = sq_alloc(length);
 if (!job->data) { kfree(job); return -ENOMEM; }
 if (!copy_from_iter_full(job->data, length, from)) {
  sq_free(job->data); kfree(job); return -EFAULT;
 }
 job->iocb = iocb; job->file = get_file(iocb->ki_filp); job->length = length;
 INIT_WORK(&job->work, ks_write_request_worker);
 /* This bounded submit pool is separate from the dirty-folio
  * completion budget. get_file above pins the mount until final fput. */
 queue_work(((struct ks_fs *)file_inode(job->file)->i_sb->s_fs_info)->write_queue, &job->work);
 return -EIOCBQUEUED;
}
/* Queue contiguous windows without waiting in the caller. A bounded worker
 * pool allocates the payload buffers only when it runs; queued jobs retain
 * locked folios, not an extra MiB buffer per speculative read. No disk format
 * or object identity changes are involved. */
struct ks_read_window {
 struct work_struct work;
 struct ks_fs *fs;
 stqr_object_id id;
 loff_t offset;
 size_t length;
 u64 queued;
 unsigned count;
 struct folio *folios[];
};
#include "read_window.h"
static void ks_read_window_worker(struct work_struct *work)
{
 struct ks_read_window *job = container_of(work, struct ks_read_window, work);
 struct ks_fs *f = job->fs;
 u64 started = ktime_get_ns();
 size_t pos = 0, bytes = 0;
 unsigned saved = enter_fs(f);
 void *buffer = sq_alloc(job->length);
 int err = buffer ? ks_fill_read_window(job, buffer, &bytes) : -ENOMEM;
 atomic64_inc(&f->read_windows);
 atomic64_add(started - job->queued, &f->read_queue_ns);
 if (err)
  pr_warn_ratelimited("kstqr: read window offset=%lld length=%zu failed: %d\n",
                      job->offset, job->length, err);
 if (!err) atomic64_add(bytes, &f->read_bytes);
 atomic64_add(ktime_get_ns() - started, &f->read_ns);
 // All filesystem/RPC work finishes before releasing the last locked folio;
 // inode eviction may proceed immediately after that unlock.
 for (unsigned n = 0; n < job->count; n++) {
  struct folio *folio = job->folios[n];
  size_t length = folio_size(folio);
  if (!err) {
   memcpy_to_folio(folio, 0, (u8 *)buffer + pos, length);
   folio_mark_uptodate(folio);
  }
  pos += length;
  folio_unlock(folio);
  folio_put(folio);
 }
 sq_free(buffer);
 leave_fs(f, saved);
 kfree(job);
}
static void ks_readahead(struct readahead_control *rac)
{
 struct inode *i = rac->mapping->host;
 struct ks_fs *f = i->i_sb->s_fs_info;
 while (readahead_count(rac)) {
  unsigned capacity = min_t(unsigned, readahead_count(rac), KS_READ_FOLIOS);
  struct ks_read_window *job = kzalloc(struct_size(job, folios, capacity), GFP_NOFS);
  struct folio *folio;
  if (!job) return; // VFS falls back to read_folio for unconsumed folios.
  job->fs = f;
  job->id = KS_I(i)->id;
  job->queued = ktime_get_ns();
  while (job->length < KS_READ_BYTES && job->count < capacity &&
         (folio = readahead_folio(rac))) {
   if (!job->count)
    job->offset = folio_pos(folio);
   folio_get(folio);
   job->folios[job->count++] = folio;
   job->length += folio_size(folio);
  }
  if (!job->count) { kfree(job); return; }
  INIT_WORK(&job->work, ks_read_window_worker);
  queue_work(f->read_queue, &job->work);
 }
}
static int ks_read_folio(struct file *file, struct folio *folio)
{
	struct inode *inode = folio->mapping->host;
	struct ks_fs *f = inode->i_sb->s_fs_info;
	struct ks_read_window *job = kzalloc(struct_size(job, folios, 1), GFP_NOFS);
	(void)file;
	if (!job) {
		folio_unlock(folio);
		return -ENOMEM;
	}
	job->fs = f;
	job->id = KS_I(inode)->id;
	job->offset = folio_pos(folio);
	job->length = folio_size(folio);
	job->queued = ktime_get_ns();
	job->count = 1;
	folio_get(folio);
	job->folios[0] = folio;
	INIT_WORK(&job->work, ks_read_window_worker);
	queue_work(f->read_queue, &job->work);
	return 0;
}
/* Called with the inode locked by generic_file_write_iter. A partial write
 * must retain existing bytes in an uncached page; pages beyond the local EOF
 * start as zeroes. Read the remote snapshot directly, without recursively
 * faulting this mapping or depending on the read worker pool. */
static int ks_write_begin_folio(
#if LINUX_VERSION_CODE >= KERNEL_VERSION(6, 9, 0)
				const struct kiocb *iocb,
#endif
				struct address_space *mapping, loff_t pos, unsigned len,
				struct folio **foliop, void **fsdata)
{
	struct inode *inode = mapping->host;
	struct ks_fs *f = inode->i_sb->s_fs_info;
#if LINUX_VERSION_CODE < KERNEL_VERSION(6, 9, 0)
	struct page *page = grab_cache_page_write_begin(mapping, pos >> PAGE_SHIFT);
	struct folio *folio = page ? page_folio(page) : ERR_PTR(-ENOMEM);
#else
	struct folio *folio = write_begin_get_folio(iocb, mapping, pos >> PAGE_SHIFT, len);
#endif
	struct ks_read_window window = { .fs = f, .id = KS_I(inode)->id };
	size_t bytes;
	void *data;
	unsigned saved;
	int err = 0;

	(void)fsdata;
	if (IS_ERR(folio))
		return PTR_ERR(folio);
	if (!folio_test_uptodate(folio) && folio_pos(folio) >= i_size_read(inode)) {
		/* No remote bytes to preserve, including on a short user copy. */
		folio_zero_range(folio, 0, folio_size(folio));
		folio_mark_uptodate(folio);
	} else if (!folio_test_uptodate(folio) &&
		   (pos != folio_pos(folio) || len != folio_size(folio))) {
		data = sq_alloc(folio_size(folio));
		if (!data) {
			err = -ENOMEM;
			goto out;
		}
		saved = enter_fs(f);
		window.offset = folio_pos(folio);
		window.length = folio_size(folio);
		err = ks_fill_read_window(&window, data, &bytes);
		leave_fs(f, saved);
		if (!err) {
			memcpy_to_folio(folio, 0, data, folio_size(folio));
			folio_mark_uptodate(folio);
		}
		sq_free(data);
	}
out:
	if (err) {
		folio_unlock(folio);
		folio_put(folio);
	} else
		*foliop = folio;
	return err;
}
#if LINUX_VERSION_CODE < KERNEL_VERSION(6, 9, 0)
static int ks_write_begin(struct file *file, struct address_space *mapping, loff_t pos,
			  unsigned len, struct page **pagep, void **fsdata)
{
	struct folio *folio;
	int err;
	(void)file;
	err = ks_write_begin_folio(mapping, pos, len, &folio, fsdata);
	if (!err)
		*pagep = &folio->page;
	return err;
}
#else
static int ks_write_begin(const struct kiocb *iocb, struct address_space *mapping,
			  loff_t pos, unsigned len, struct folio **foliop, void **fsdata)
{
	return ks_write_begin_folio(iocb, mapping, pos, len, foliop, fsdata);
}
#endif
static int ks_write_end_folio(struct address_space *mapping, loff_t pos, unsigned len,
			      unsigned copied, struct folio *folio, void *fsdata)
{
	struct inode *inode = mapping->host;
	struct ks_fs *f = inode->i_sb->s_fs_info;

	(void)fsdata;
	/* A cold full overwrite skipped the read. A short copy must be
	 * retried before any byte of that folio becomes visible. */
	if (!folio_test_uptodate(folio)) {
		if (pos == folio_pos(folio) && copied == len && len == folio_size(folio))
			folio_mark_uptodate(folio);
		else
			copied = 0;
	}
	if (copied) {
		/* A metadata refresh cannot replace the locally extended EOF in the
		 * interval between publishing its size and setting the dirty tag. */
		mutex_lock(&KS_I(inode)->metadata_lock);
		folio_mark_dirty(folio);
		if (!f->lower)
			KS_I(inode)->proof.cursor = 0;
		if (pos + copied > i_size_read(inode))
			i_size_write(inode, pos + copied);
		inode->i_blocks = DIV_ROUND_UP_ULL(i_size_read(inode), 512);
		mutex_unlock(&KS_I(inode)->metadata_lock);
	}
	folio_unlock(folio);
	folio_put(folio);
	return copied;
}
#if LINUX_VERSION_CODE < KERNEL_VERSION(6, 9, 0)
static int ks_write_end(struct file *file, struct address_space *mapping, loff_t pos,
			unsigned len, unsigned copied, struct page *page, void *fsdata)
{
	(void)file;
	return ks_write_end_folio(mapping, pos, len, copied, page_folio(page), fsdata);
}
#else
static int ks_write_end(const struct kiocb *iocb, struct address_space *mapping,
			loff_t pos, unsigned len, unsigned copied, struct folio *folio,
			void *fsdata)
{
	(void)iocb;
	return ks_write_end_folio(mapping, pos, len, copied, folio, fsdata);
}
#endif

#define KS_WRITEBACK_FOLIOS (KS_WRITEBACK_BYTES / PAGE_SIZE)
struct ks_write_batch {
    struct list_head pending;
    struct work_struct work;
    struct inode *inode;
	void *data;
	loff_t start;
	size_t length, limit;
	unsigned count;
	bool sync;
	struct folio *folios[];
};
/* Reserve a slot before allocating or copying. A sparse inode cannot
 * monopolize the mount. Reclaim never sleeps waiting for a network ACK. */
static int ks_wb_slot(struct ks_fs *f, struct ks_inode *ki, bool sync)
{
	if (sync ? down_killable(&ki->wb_slots) : down_trylock(&ki->wb_slots))
		return sync ? -EINTR : -EAGAIN;
	if (sync ? down_killable(&f->wb_slots) : down_trylock(&f->wb_slots)) {
		up(&ki->wb_slots);
		return sync ? -EINTR : -EAGAIN;
	}
	atomic64_inc(&f->wb_pending);
	return 0;
}

static void ks_wb_release(struct ks_fs *f, struct ks_inode *ki)
{
	atomic64_dec(&f->wb_pending);
	up(&f->wb_slots);
	up(&ki->wb_slots);
}

static int ks_wb_blocked(struct ks_inode *ki)
{
	int err;
	spin_lock(&ki->writeback_lock);
	err = ks_writeback_blocked(&ki->wb_retry, ktime_to_ms(ktime_get()));
	spin_unlock(&ki->writeback_lock);
	return err;
}

/* Folios are unlocked before the RPC. Their writeback bits and our references
 * remain held until ACK/error completion. In particular, completion must never
 * take their locks: truncate and page_mkwrite may hold those locks waiting for
 * writeback. The writeback bit prevents removal from the mapping until we finish.
 */
static void ks_write_batch_worker(struct work_struct *work)
{
	struct ks_write_batch *batch = container_of(work, struct ks_write_batch, work);
	struct inode *i = batch->inode;
	struct address_space *mapping = i->i_mapping;
	struct ks_fs *f = i->i_sb->s_fs_info;
	u64 position = batch->start, started = ktime_get_ns();
	unsigned saved;
	int err;
	struct ks_inode *ki = KS_I(i);
	struct ks_write_batch *jobs[2] = {batch}, *next;
	const void *buffers[2] = {batch->data};
	size_t length = batch->length;
	unsigned count = 1;
	/* Borrow an adjacent batch from this inode's FIFO without copying data
	 * or waiting for more writes. Only the head has a scheduled worker.
	 * An aligned boundary keeps each chunk in exactly one source buffer. */
	spin_lock(&ki->writeback_lock);
	if (!(position % (1U << 20)) && length == KS_WRITEBACK_BYTES &&
	    !list_is_last(&batch->pending, &ki->writeback_pending)) {
		next = list_next_entry(batch, pending);
		if (next->start == position + length) {
			jobs[count] = next;
			buffers[count++] = next->data;
			length += next->length;
		}
	}
	spin_unlock(&ki->writeback_lock);
	/* A synchronous caller can retry immediately after a repair. */
	err = batch->sync || (count == 2 && next->sync) ? 0 : ks_wb_blocked(ki);
	if (!err) {
		saved = enter_fs(f);
		err = ks_write(f, ki->id, &position, buffers, length, NULL);
		leave_fs(f, saved);
		spin_lock(&ki->writeback_lock);
		ks_writeback_result(&ki->wb_retry, ktime_to_ms(ktime_get()), err);
		spin_unlock(&ki->writeback_lock);
		if (err) {
			spin_lock(&f->wb_diag_lock);
			f->wb_last_ino = i->i_ino;
			f->wb_last_offset = batch->start;
			f->wb_last_error = err;
			spin_unlock(&f->wb_diag_lock);
			pr_warn_ratelimited("kstqr: writeback ino=%lu offset=%lld length=%zu error=%d\n",
					    i->i_ino, batch->start, length, err);
		}
	}
	atomic64_add(ktime_get_ns() - started, &f->writeback_ns);
	if (err) {
		atomic64_add(count, &f->writeback_errors);
		mapping_set_error(mapping, err);
	} else {
		atomic64_add(length, &f->wb_acked);
	}
	for (unsigned j = 0; j < count; j++) {
		batch = jobs[j];
		for (unsigned n = 0; n < batch->count; n++) {
			struct folio *folio = batch->folios[n];
			if (err)
				folio_mark_dirty(folio);
			folio_end_writeback(folio);
			folio_put(folio);
		}
	}
	spin_lock(&ki->writeback_lock);
	for (unsigned j = 0; j < count; j++)
		list_del(&jobs[j]->pending);
	next = list_first_entry_or_null(&ki->writeback_pending, struct ks_write_batch, pending);
	if (next)
		queue_work(f->writeback_queue, &next->work);
	spin_unlock(&ki->writeback_lock);
	for (unsigned j = 0; j < count; j++) {
		sq_free(jobs[j]->data);
		ks_wb_release(f, ki);
		iput(i);
		kfree(jobs[j]);
	}
	ks_close_progress(f);
}
static void ks_cancel_write_batch(struct writeback_control *wbc,
				  struct ks_write_batch *batch)
{
 unsigned n;

 for (n = 0; n < batch->count; n++) {
  folio_redirty_for_writepage(wbc, batch->folios[n]);
  folio_end_writeback(batch->folios[n]);
  folio_put(batch->folios[n]);
 }
 batch->count = 0;
 batch->length = 0;
}
static int ks_flush_write_batch(struct address_space *mapping, struct writeback_control *wbc,
                                struct ks_write_batch *batch)
{
 struct ks_fs *f = mapping->host->i_sb->s_fs_info;
 struct ks_write_batch *job;
 int error;
 if (!batch->count) return 0;
 job = kmemdup(batch, struct_size(batch, folios, batch->count), GFP_NOFS);
 if (!job) {
  error = -ENOMEM;
  goto fail;
 }
 job->inode = igrab(mapping->host);
 /* Folio writeback references keep the inode alive until this point. */
 if (WARN_ON_ONCE(!job->inode)) {
  error = -EIO;
  goto fail;
 }
 /* The slot bounds this buffer until completion, including sparse writes. */
 job->sync = wbc->sync_mode == WB_SYNC_ALL;
 batch->data = NULL;
 atomic64_inc(&f->writeback_batches);
 atomic64_add(batch->count,&f->writeback_folios);
 atomic64_add(batch->length,&f->writeback_bytes);
 batch->count=0;batch->length=0;
 INIT_WORK(&job->work,ks_write_batch_worker);
 /* Sparse ranges share a single inode head. Serialize before dispatch
  * so a large file cannot occupy a worker per waiting range. */
 struct ks_inode *ki = KS_I(job->inode);
 spin_lock(&ki->writeback_lock);
 list_add_tail(&job->pending, &ki->writeback_pending);
 if (list_is_first(&job->pending, &ki->writeback_pending))
  queue_work(f->writeback_queue, &job->work);
 spin_unlock(&ki->writeback_lock);
 return 0;
fail:
 kfree(job);
 mapping_set_error(mapping, error);
 ks_cancel_write_batch(wbc, batch);
 ks_wb_release(f, KS_I(mapping->host));
 return error;
}
/* Both writeback_iter and write_cache_pages hand us a locked, clean folio.
 * The callback must either redirty and unlock it or start writeback before
 * unlocking it. The RPC worker clears the writeback bit after publication. */
static int ks_writeback_folio(struct address_space *mapping, struct writeback_control *wbc,
			      struct ks_write_batch *batch, struct folio *folio)
{
		loff_t size = i_size_read(mapping->host), offset = folio_pos(folio);
		size_t n = offset < size ? min_t(u64, folio_size(folio), size - offset) : 0;
		int error = 0;
		if (batch->count &&
		    (!n || offset != batch->start + batch->length ||
		     n > batch->limit - batch->length || batch->count == batch->limit / PAGE_SIZE))
			error = ks_flush_write_batch(mapping, wbc, batch);
		if (!error && n > batch->limit)
			error = -E2BIG;
		if (!error && n && !batch->count) {
			struct ks_fs *f = mapping->host->i_sb->s_fs_info;
			struct ks_inode *ki = KS_I(mapping->host);
			error = ks_wb_slot(f, ki, wbc->sync_mode == WB_SYNC_ALL);
			if (!error) {
				error = wbc->sync_mode == WB_SYNC_ALL ? 0 : ks_wb_blocked(ki);
				if (!error && !batch->data) {
					batch->data = kvmalloc(batch->limit, GFP_NOFS);
					if (!batch->data)
						error = -ENOMEM;
				}
				if (error)
					ks_wb_release(f, ki);
			}
		}
		if (error) {
			folio_redirty_for_writepage(wbc, folio);
			folio_unlock(folio);
			return error;
		}
		/* The iterator has cleared dirty state and protected writable PTEs.
		 * Copy while locked; later stores fault and wait for our writeback bit. */
		if (n < folio_size(folio))
			folio_zero_range(folio, n, folio_size(folio) - n);
		folio_start_writeback(folio);
		if (!n) {
			folio_end_writeback(folio);
			folio_unlock(folio);
			return 0;
		}
		if (!batch->count)
			batch->start = offset;
		folio_get(folio);
		memcpy_from_folio(batch->data + batch->length, folio, 0, n);
		batch->folios[batch->count++] = folio;
		batch->length += n;
		folio_unlock(folio);
		if (batch->length == batch->limit || batch->count == batch->limit / PAGE_SIZE)
			return ks_flush_write_batch(mapping, wbc, batch);
		return 0;
	}
#if LINUX_VERSION_CODE < KERNEL_VERSION(6, 9, 0)
struct ks_writeback_context {
	struct address_space *mapping;
	struct ks_write_batch *batch;
	int first_error;
};
static int ks_writepage_compat(struct folio *folio, struct writeback_control *wbc, void *data)
{
	struct ks_writeback_context *ctx = data;
	int err = ks_writeback_folio(ctx->mapping, wbc, ctx->batch, folio);
	if (err && !ctx->first_error)
		ctx->first_error = err;
	return err;
}
#endif
static int ks_writepages(struct address_space *mapping, struct writeback_control *wbc)
{
	struct ks_fs *f = mapping->host->i_sb->s_fs_info;
	int blocked = ks_wb_blocked(KS_I(mapping->host));
	if (blocked && wbc->sync_mode != WB_SYNC_ALL) {
		wbc->pages_skipped++;
		atomic64_inc(&f->wb_deferred);
		return 0;
	}
	unsigned capacity = clamp_t(unsigned long, READ_ONCE(mapping->nrpages), 1,
				     KS_WRITEBACK_FOLIOS);
	struct ks_write_batch *batch = kzalloc(struct_size(batch, folios, capacity), GFP_NOFS);
	int error = 0, first_error = 0;
	if (!batch)
		return -ENOMEM;
	batch->limit = (size_t)capacity * PAGE_SIZE;
	/* Protect the clean-folio -> writeback transition from close retirement. */
	spin_lock(&KS_I(mapping->host)->writeback_lock);
	KS_I(mapping->host)->writeback_preparing++;
	spin_unlock(&KS_I(mapping->host)->writeback_lock);
#if LINUX_VERSION_CODE < KERNEL_VERSION(6, 9, 0)
	{
		struct ks_writeback_context ctx = {.mapping = mapping, .batch = batch};
		error = write_cache_pages(mapping, wbc, ks_writepage_compat, &ctx);
		first_error = ctx.first_error;
	}
#else
	{
		struct folio *folio = NULL;
		while ((folio = writeback_iter(mapping, wbc, folio, &error))) {
			int err = ks_writeback_folio(mapping, wbc, batch, folio);
			if (err && !first_error)
				first_error = err;
			error = err;
		}
	}
#endif
	if (error && !first_error)
		first_error = error;
	error = ks_flush_write_batch(mapping, wbc, batch);
	if (error && !first_error)
		first_error = error;
	sq_free(batch->data);
	kfree(batch);
	spin_lock(&KS_I(mapping->host)->writeback_lock);
	KS_I(mapping->host)->writeback_preparing--;
	spin_unlock(&KS_I(mapping->host)->writeback_lock);
	if (!atomic64_read(&f->wb_pending) &&
	    !mapping_tagged(mapping, PAGECACHE_TAG_DIRTY) &&
	    !mapping_tagged(mapping, PAGECACHE_TAG_WRITEBACK))
		ks_close_progress(f);
	if (first_error == -EAGAIN && wbc->sync_mode != WB_SYNC_ALL) {
		atomic64_inc(&f->wb_deferred);
		return 0;
	}
	return first_error;
}
static vm_fault_t ks_page_mkwrite(struct vm_fault *vmf)
{
	struct file *file = vmf->vma->vm_file;
	struct inode *i = file_inode(file);
	struct address_space *mapping = i->i_mapping;
	struct folio *folio = page_folio(vmf->page);
	vm_fault_t result = VM_FAULT_NOPAGE;
	int err;
	struct ks_fs *f = i->i_sb->s_fs_info;
	if (f->lower && ks_overlay_check_write(f, KS_I(i)->id))
		return VM_FAULT_SIGBUS;
	if (sb_rdonly(i->i_sb))
		return VM_FAULT_SIGBUS;
	sb_start_pagefault(i->i_sb);
	balance_dirty_pages_ratelimited(mapping);
	err = file_update_time(file);
	if (err) {
		result = vmf_error(err);
		goto out;
	}
	filemap_invalidate_lock_shared(mapping);
	if (folio_lock_killable(folio))
		goto out_invalidate;
	if (folio->mapping != mapping || folio_mkwrite_check_truncate(folio, i) < 0)
		goto out_folio;
	if (folio_wait_writeback_killable(folio))
		goto out_folio;
	if (!folio_test_uptodate(folio)) {
		result = VM_FAULT_SIGBUS;
		goto out_folio;
	}
	folio_mark_dirty(folio);
	result = VM_FAULT_LOCKED;
	goto out_invalidate;
out_folio:
	folio_unlock(folio);
out_invalidate:
	filemap_invalidate_unlock_shared(mapping);
out:
	sb_end_pagefault(i->i_sb);
	return result;
}
static void ks_tune_fault(struct vm_fault *vmf)
{
	struct file *file = vmf->vma->vm_file;
	struct file_ra_state *ra = &file->f_ra;

	if (vmf->vma->vm_flags & (VM_RAND_READ | VM_SEQ_READ) ||
	    file->f_mode & FMODE_RANDOM || READ_ONCE(ra->ra_pages) > KS_READ_FOLIOS)
		return;
	WRITE_ONCE(ra->ra_pages, ks_fault_pages(vmf->pgoff, READ_ONCE(ra->start),
					       READ_ONCE(ra->size), ks_read_pressure(file)));
}

/* Eviction deliberately leaves inode metadata stale instead of resubscribing
 * from the invalidator. A fault must refresh that metadata before filemap_fault
 * tests i_size, otherwise a remote truncate could return zeroes past EOF rather
 * than SIGBUS. Fault-around must defer while that refresh is outstanding. */
static vm_fault_t ks_filemap_fault(struct vm_fault *vmf)
{
	struct file *file = vmf->vma->vm_file;
	if (READ_ONCE(KS_I(file_inode(file))->invalidate) ||
	    READ_ONCE(KS_I(file_inode(file))->revalidate)) {
		int err;
		/* NOWAIT faults retain their fault lock on RETRY and must not
		 * enter metadata I/O. Ordinary retryable faults release either
		 * mmap_lock or the per-VMA lock before returning to the VM. */
		if ((vmf->flags & FAULT_FLAG_ALLOW_RETRY) &&
		    (vmf->flags & FAULT_FLAG_RETRY_NOWAIT))
			return VM_FAULT_RETRY;
		if (fault_flag_allow_retry_first(vmf->flags)) {
			/* Refresh can wait for metadata transport, writeback and inode
			 * invalidation. Do not hold the process mmap/per-VMA lock across
			 * that wait: unrelated mmap/brk work must remain runnable. Pin
			 * the file first; the VMA may disappear as soon as we unlock.
			 * Retry re-finds the mapping and checks permissions/errors. A
			 * successful refresh clears stale flags, avoiding a second RPC.
			 */
			struct file *pinned = get_file(file);
			release_fault_lock(vmf);
			ks_revalidate_cache(pinned);
			fput(pinned);
			return VM_FAULT_RETRY;
		}
		err = ks_revalidate_cache(file);
		if (err) {
			if ((vmf->flags & FAULT_FLAG_ALLOW_RETRY) &&
			    (err == -EINTR || err == -ERESTARTSYS || err == -EAGAIN)) {
				/* Do not turn a cancelled metadata refresh into SIGBUS.
				 * The caller will handle signals and re-find the VMA.
				 * No VMA or file access is valid after this release. */
				release_fault_lock(vmf);
				return VM_FAULT_RETRY;
			}
			/* Nonretryable GUP callers require the fault lock retained
			 * and translate this error to errno; RETRY or fake success
			 * would violate their locking/page-resolution contract. */
			return vmf_error(err);
		}
	}
	ks_tune_fault(vmf);
	return filemap_fault(vmf);
}
static vm_fault_t ks_filemap_map_pages(struct vm_fault *vmf, pgoff_t start, pgoff_t end)
{
	if (READ_ONCE(KS_I(file_inode(vmf->vma->vm_file))->invalidate) ||
	    READ_ONCE(KS_I(file_inode(vmf->vma->vm_file))->revalidate))
		return 0;
	return filemap_map_pages(vmf, start, end);
}
static const struct vm_operations_struct ks_vm_ops = {
    .fault = ks_filemap_fault, .map_pages = ks_filemap_map_pages, .page_mkwrite = ks_page_mkwrite};
static int ks_mmap(struct file *file, struct vm_area_struct *vma)
{
	struct inode *i = file_inode(file);
	int err;
	struct ks_fs *f = i->i_sb->s_fs_info;
	if (f->lower && (vma->vm_flags & VM_SHARED) && (vma->vm_flags & VM_WRITE)) {
		err = ks_overlay_check_write(f, KS_I(i)->id);
		if (err)
			return err;
	}

	if ((vma->vm_flags & VM_SHARED) && (vma->vm_flags & VM_WRITE) && sb_rdonly(i->i_sb))
		return -EROFS;
	if ((vma->vm_flags & VM_SHARED) && (vma->vm_flags & VM_MAYWRITE)) {
		inode_lock(i);
		err = file_remove_privs(file);
		inode_unlock(i);
		if (err)
			return err;
	}
	err = ks_revalidate_cache(file);
	if (err)
		return err;
	err = generic_file_mmap(file, vma);
	if (!err)
		vma->vm_ops = &ks_vm_ops;
	return err;
}
/* Let independent small writes share an explicit checkpoint. Ordinary
 * close queues its own mapping for publication. WB_SYNC_NONE leaves the normal
 * FIFO, retry and errseq paths intact. Never wait for another file's
 * checkpoint or consume its errors. */
static void ks_start_small_writes(struct file *file)
{
	struct ks_file_handle *handle = file->private_data;
	struct ks_file_reference *ref = handle ? handle->reference : NULL;
	struct inode *pending[15]; /* Up to 16 files including the caller. */
	unsigned int count = 0;
	struct ks_fs *f;

	if (!ref || !(file->f_mode & FMODE_WRITE))
		return;
	f = ref->fs;
	spin_lock(&f->inode_lock);
	if (!list_empty(&ref->small_write)) {
		list_del_init(&ref->small_write);
		while (count < ARRAY_SIZE(pending) && !list_empty(&f->small_writes)) {
			struct ks_file_reference *other =
				list_first_entry(&f->small_writes, struct ks_file_reference, small_write);
			list_del_init(&other->small_write);
			pending[count++] = igrab(other->inode);
		}
	}
	spin_unlock(&f->inode_lock);

	for (unsigned int j = 0; j < count; j++) {
		struct inode *i = pending[j];
		if (!i)
			continue;
		if (i_size_read(i) <= PAGE_SIZE && mapping_tagged(i->i_mapping, PAGECACHE_TAG_DIRTY)) {
			int err = filemap_flush(i->i_mapping);
			if (err)
				mapping_set_error(i->i_mapping, err);
		}
		iput(i);
	}
}
static int ks_fsync(struct file *file, loff_t start, loff_t end, int datasync)
{
	int err;
	(void)datasync;
	ks_start_small_writes(file);
	err = file_write_and_wait_range(file, start, end);
	return err ? err : ks_checkpoint(file_inode(file)->i_sb->s_fs_info);
}
/* close reports already observed writeback errors, but does not publish or
 * checkpoint dirty pages. Explicit fsync/syncfs remain the waiting boundaries. */
static int ks_flush_file(struct file *file, fl_owner_t owner)
{
    (void)owner;
    return file_check_and_advance_wb_err(file);
}
static void ks_put_reference(struct inode *inode, struct ks_file_reference *ref, bool retain)
{
	struct ks_inode *ki = KS_I(inode);
	bool last;
	mutex_lock(&ki->reference_lock);
	ref->retained |= retain;
	last = --ref->users == 0;
	if (last) {
		spin_lock(&ref->fs->inode_lock);
		list_del_init(&ref->small_write);
		spin_unlock(&ref->fs->inode_lock);
		if (ref->retained)
			ks_orphan_mark_retained(inode->i_sb->s_fs_info, ki->id);
		WARN_ON_ONCE(ki->reference != ref);
		/* A new open gets fresh token identities even while this detached
		 * group's asynchronous UNPIN is still awaiting its owner. */
		ki->reference = NULL;
	}
	mutex_unlock(&ki->reference_lock);
	if (last) {
		ks_orphan_released(inode->i_sb->s_fs_info, ki->id);
		kfree(ref);
	}
}

bool ks_orphan_local_open(struct ks_fs *f, stqr_object_id id)
{
	struct inode *inode = ilookup5(f->sb, ks_inode_hash(id), inode_match, id.bytes);
	bool open = false;
	if (!inode)
		return false;
	mutex_lock(&KS_I(inode)->reference_lock);
	open = KS_I(inode)->reference != NULL;
	mutex_unlock(&KS_I(inode)->reference_lock);
	iput(inode);
	return open;
}
/* Sharing is valid within an acknowledged transport incarnation. A reused
 * group after reconnect re-establishes its original idempotent tokens before a
 * new file joins it; it never assumes an accepted PIN survived a node restart.
 * Capture the epoch before submitting: a disconnect after the ACK must not
 * certify an older PIN as belonging to its replacement connection. A retry
 * may conservatively require one extra renewal on the next open.
 * Caller owns the inode reference lock, not the RPC framing lock. */
static int ks_open_file(struct inode *inode, struct file *file)
{
	struct ks_fs *f = inode->i_sb->s_fs_info;
	struct ks_inode *ki = KS_I(inode);
	struct ks_file_reference *ref;
	struct ks_file_handle *handle;
	struct ks_snapshot snapshot = {0};
	stqr_object_id id = ki->id;
	unsigned saved;
	int err = generic_file_open(inode, file);
	if (err)
		return err;
	handle = kzalloc(sizeof(*handle), GFP_NOFS);
	if (!handle)
		return -ENOMEM;
	saved = enter_fs(f);
	mutex_lock(&ki->reference_lock);
	ref = ki->reference;
	if (ref) {
		if (ref->users == UINT_MAX) {
			err = -EMFILE;
			goto unlock;
		}
		ref->users++;
	} else {
		ref = kzalloc(sizeof(*ref), GFP_NOFS);
		if (!ref) {
			err = -ENOMEM;
			goto unlock;
		}
		ref->fs = f;
		ref->inode = inode;
		INIT_LIST_HEAD(&ref->small_write);
		ref->id = id;
		ref->users = 1;
		ki->reference = ref;
	}
	mutex_unlock(&ki->reference_lock);
	/* Register before checking the namespace so unlink defers reclamation.
	 * A live subscription covering this linked inode validates a reopen. */
	if (ks_plain_attrs_current(inode))
		goto opened;
	err = ks_validate_open_cache(f, id);
	if (!err && f->lower)
		err = ks_validate_open_cache(f->lower, id);
	if (!err && !ks_plain_attrs_current(inode)) {
		err = ks_snapshot(f, id, &snapshot);
		/* Rename can replace the selected inode between path lookup and
		 * open. The old inode is gone, but the name may still exist.
		 * Ask VFS to retry the path with LOOKUP_REVAL before reporting
		 * absence. No file operation has been published at this point. */
		if (err == -ENOENT || (!err && (snapshot.node.removed || !snapshot.node.links)))
			err = -ESTALE;
	}
	ks_snapshot_free(&snapshot);
opened:
	if (err)
		ks_put_reference(inode, ref, false);
	else {
		handle->reference = ref;
		file->private_data = handle;
	}
	leave_fs(f, saved);
	if (err)
		kfree(handle);
	return err;
unlock:
	mutex_unlock(&ki->reference_lock);
	leave_fs(f, saved);
	kfree(handle);
	return err;
}
static bool ks_close_busy(struct inode *inode)
{
	bool busy;
	spin_lock(&KS_I(inode)->writeback_lock);
	busy = mapping_tagged(inode->i_mapping, PAGECACHE_TAG_DIRTY) ||
		mapping_tagged(inode->i_mapping, PAGECACHE_TAG_WRITEBACK) ||
		KS_I(inode)->writeback_preparing;
	spin_unlock(&KS_I(inode)->writeback_lock);
	return busy;
}
static void ks_close_worker(struct work_struct *work)
{
	struct ks_fs *f = container_of(to_delayed_work(work), struct ks_fs, close_work);
	unsigned budget = atomic_read(&f->close_pending);
	bool retry = false;
	while (budget--) {
		struct ks_file_handle *handle;
		struct inode *inode;
		bool busy;
		int err;
		spin_lock(&f->close_lock);
		handle = list_first_entry_or_null(&f->closing, struct ks_file_handle, closing);
		if (handle)
			list_del_init(&handle->closing);
		spin_unlock(&f->close_lock);
		if (!handle)
			break;
		inode = handle->inode;
		/* WB_SYNC_NONE only submits work. The original owner connection's
		 * accepted completion eventually wakes us via ks_close_progress. */
		err = mapping_tagged(inode->i_mapping, PAGECACHE_TAG_DIRTY) ?
			filemap_flush(inode->i_mapping) : 0;
		if (err && err != -EAGAIN)
			mapping_set_error(inode->i_mapping, err);
		busy = ks_close_busy(inode);
		if (!busy || READ_ONCE(f->stopping)) {
			ks_put_reference(inode, handle->reference, busy);
			iput(inode);
			kfree(handle);
			atomic_dec(&f->close_pending);
			up(&f->close_slots);
			wake_up_all(&f->close_wait);
		} else {
			spin_lock(&f->close_lock);
			list_add_tail(&handle->closing, &f->closing);
			spin_unlock(&f->close_lock);
			/* Allocation failure/backoff may leave no in-flight callback.
			 * Retry only that exceptional case; ordinary completion is event driven. */
			retry |= err || !atomic64_read(&f->wb_pending);
		}
	}
	if (retry && atomic_read(&f->close_pending))
		queue_delayed_work(f->close_queue, &f->close_work, HZ);
}
static int ks_release_file(struct inode *inode, struct file *file)
{
	struct ks_file_handle *handle = file->private_data;
	struct ks_fs *f = inode->i_sb->s_fs_info;
	if (!handle)
		return 0;
	file->private_data = NULL;
	if (!ks_close_busy(inode)) {
		ks_put_reference(inode, handle->reference, false);
		kfree(handle);
		return 0;
	}
	/* Only a full bounded queue applies backpressure. mmap/AIO retain struct
	 * file until this final release, and the worker then owns its inode and
	 * reference group independently of the descriptor's lifetime. */
	down(&f->close_slots);
	ihold(inode);
	handle->inode = inode;
	spin_lock(&f->close_lock);
	list_add_tail(&handle->closing, &f->closing);
	atomic_inc(&f->close_pending);
	spin_unlock(&f->close_lock);
	ks_close_progress(f);
	return 0;
}

void ks_schedule_orphans(struct ks_fs *f)
{
	if (!f->readonly && !READ_ONCE(f->stopping))
		queue_delayed_work(system_unbound_wq, &f->orphan_work, 0);
}
static void ks_orphan_worker(struct work_struct *work)
{
	struct ks_fs *f = container_of(to_delayed_work(work), struct ks_fs, orphan_work);
	bool pending = false;
	unsigned saved;
	int err;
	if (READ_ONCE(f->stopping))
		return;
	saved = enter_fs(f);
	err = ks_collect_orphans(f, &pending);
	leave_fs(f, saved);
	if (err)
		pr_warn_ratelimited("kstqr: orphan cleanup deferred: %d\n", err);
	if ((pending || (err && err != -EACCES && err != -EOPNOTSUPP)) &&
	    !READ_ONCE(f->stopping))
		queue_delayed_work(system_unbound_wq, &f->orphan_work, HZ);
}
static const struct address_space_operations ks_aops = {.read_folio = ks_read_folio,
#ifdef CONFIG_MIGRATION
							.migrate_folio = migrate_folio,
#endif
							.readahead = ks_readahead,
							.write_begin = ks_write_begin,
							.write_end = ks_write_end,
							.writepages = ks_writepages,
							.dirty_folio = filemap_dirty_folio};
/* sendfile/splice bypass read_iter but must obey the same foreground metadata
 * fence before reusing clean page-cache bytes after a notification. */
static ssize_t ks_splice_read(struct file *file, loff_t *pos, struct pipe_inode_info *pipe,
			      size_t length, unsigned int flags)
{
	int err = ks_revalidate_cache(file);
	return err ? err : filemap_splice_read(file, pos, pipe, length, flags);
}

static const struct file_operations ks_file_fops = {
    .owner = THIS_MODULE,
    .open = ks_open_file,
    .flush = ks_flush_file,
    .release = ks_release_file,
    .llseek = generic_file_llseek,
    .read_iter = ks_read_iter,
    .splice_read = ks_splice_read,
    .splice_write = iter_file_splice_write,
    .write_iter = ks_write_iter,
    .fsync = ks_fsync,
    .mmap = ks_mmap,
};
static const struct file_operations ks_dir_fops = {
    .owner = THIS_MODULE,
    .open = ks_open_file,
    .release = ks_release_file,
    .llseek = generic_file_llseek,
    .read = generic_read_dir,
    .iterate_shared = ks_iterate,
    .fsync = ks_fsync,
};
static struct posix_acl *ks_get_inode_acl(struct inode *i, int type, bool rcu)
{
	struct ks_fs *f = i->i_sb->s_fs_info;
	struct posix_acl *acl;
	unsigned saved;

	if (rcu)
		return ERR_PTR(-ECHILD);
	saved = enter_fs(f);
	acl = ks_read_acl(f, KS_I(i)->id, type);
	leave_fs(f, saved);
	return acl;
}

static int ks_set_acl(struct mnt_idmap *idmap, struct dentry *d, struct posix_acl *acl, int type)
{
	struct inode *i = d_inode(d);
	struct ks_fs *f = i->i_sb->s_fs_info;
	umode_t mode = i->i_mode;
	bool update_mode = type == ACL_TYPE_ACCESS && acl;
	unsigned saved;
	int err;

	if (idmap != &nop_mnt_idmap)
		return -EOPNOTSUPP;
	if (update_mode) {
		err = posix_acl_update_mode(idmap, i, &mode, &acl);
		if (err)
			return err;
	}
	saved = enter_fs(f);
	err = ks_write_acl(f, KS_I(i)->id, type, acl, update_mode ? &mode : NULL);
	if (!err) {
		forget_cached_acl(i, type);
		err = refresh_inode(i);
	}
	leave_fs(f, saved);
	return err;
}

static int ks_xattr_get(const struct xattr_handler *handler, struct dentry *d, struct inode *i,
			const char *name, void *buffer, size_t size)
{
	struct ks_fs *f = i->i_sb->s_fs_info;
	unsigned saved;
	int err;
	(void)d;
	if (handler->flags && !capable(CAP_SYS_ADMIN))
		return -ENODATA;
	saved = enter_fs(f);
	err = ks_getxattr(f, KS_I(i)->id, xattr_full_name(handler, name), buffer, size);
	leave_fs(f, saved);
	return err;
}
static int ks_xattr_set(const struct xattr_handler *handler, struct mnt_idmap *idmap,
			struct dentry *d, struct inode *i, const char *name, const void *value,
			size_t size, int flags)
{
	struct ks_fs *f = i->i_sb->s_fs_info;
	unsigned saved;
	int err;
	(void)d;
	if (idmap != &nop_mnt_idmap)
		return -EOPNOTSUPP;
	if (handler->flags && !capable(CAP_SYS_ADMIN))
		return -EPERM;
	saved = enter_fs(f);
	err = ks_setxattr(f, KS_I(i)->id, xattr_full_name(handler, name), value, size, flags);
	if (!err)
		refresh_inode(i);
	leave_fs(f, saved);
	return err;
}
static ssize_t ks_listxattr_vfs(struct dentry *d, char *buffer, size_t size)
{
	struct inode *i = d_inode(d);
	struct ks_fs *f = i->i_sb->s_fs_info;
	unsigned saved = enter_fs(f);
	int err = ks_listxattr(f, KS_I(i)->id, buffer, size, capable(CAP_SYS_ADMIN));
	leave_fs(f, saved);
	return err;
}
static const struct xattr_handler ks_user_xattr = {
    .prefix = "user.", .get = ks_xattr_get, .set = ks_xattr_set};
static const struct xattr_handler ks_trusted_xattr = {
    .prefix = "trusted.", .flags = 1, .get = ks_xattr_get, .set = ks_xattr_set};
static const struct xattr_handler ks_security_xattr = {
    .prefix = "security.", .get = ks_xattr_get, .set = ks_xattr_set};
static const struct xattr_handler *const ks_xattrs[] = {&ks_user_xattr, &ks_trusted_xattr,
							&ks_security_xattr, NULL};
static const struct inode_operations ks_file_ops = {
    .get_inode_acl = ks_get_inode_acl, .set_acl = ks_set_acl,
    .getattr = ks_getattr, .setattr = ks_setattr_vfs, .listxattr = ks_listxattr_vfs};
static const struct inode_operations ks_dir_ops = {
    .get_inode_acl = ks_get_inode_acl,
    .set_acl = ks_set_acl,
    .lookup = ks_lookup,
    .symlink = ks_symlink,
    .link = ks_link_vfs,
    .mknod = ks_mknod,
    .listxattr = ks_listxattr_vfs,
    .create = ks_create_file,
    .mkdir = ks_mkdir,
    .unlink = ks_unlink,
    .rmdir = ks_rmdir,
    .rename = ks_rename_vfs,
    .getattr = ks_getattr,
    .setattr = ks_setattr_vfs,
};
static const struct inode_operations ks_symlink_ops = {.get_link = ks_get_link,
						       .getattr = ks_getattr,
						       .setattr = ks_setattr_vfs,
						       .listxattr = ks_listxattr_vfs};
void ks_queue_invalidation(struct ks_fs *f, const stqr_object_id *id)
{
	if (f->parent) {
		/* A lower inode keeps its stable ID in the overlay. Losing one
		 * leaf's coverage must not invalidate every unrelated mapped file.
		 * Only lower-root/disconnect changes lose namespace-wide proofs. */
		ks_queue_invalidation(f->parent,
				      id && memcmp(id->bytes, ks_root_id.bytes, 32) ? id : NULL);
		return;
	}
	if (f->lower && id && !memcmp(id->bytes, ks_root_id.bytes, 32))
		id = NULL;
	if (READ_ONCE(f->stopping))
		return;
	spin_lock(&f->inode_lock);
	ks_invalidation_add(&f->invalidations, id);
	spin_unlock(&f->inode_lock);
	/* Cache-pressure invalidation can scan many inodes and wait for folios.
	 * Keep it off the CPU-bound shared queue used by unrelated kernel work. */
	queue_work(system_unbound_wq, &f->invalidation_work);
}
/* An unrelated overlay/cache eviction must not throw away mapped program
 * text whose exact inode snapshot still has uninterrupted subscription coverage.
 * New subscriptions, changed cursors and missing namespace proofs do not qualify.
 */
static bool ks_cached_data_unchanged(struct inode *i, const struct ks_snapshot *snapshot)
{
	struct ks_fs *f = i->i_sb->s_fs_info;
	struct ks_cache_stamp stamp = {0};
	bool same;
	if (!S_ISREG(i->i_mode) || snapshot->node.kind != 1 ||
	    !ks_cache_stamp(snapshot->node.inherited && f->lower ? f->lower : f, KS_I(i)->id,
			    &snapshot->info, &stamp))
		return false;
	mutex_lock(&KS_I(i)->metadata_lock);
	same = !READ_ONCE(KS_I(i)->invalidate) &&
	       !memcmp(&KS_I(i)->data_stamp, &stamp, sizeof(stamp));
	mutex_unlock(&KS_I(i)->metadata_lock);
	return same;
}
/* Never refill subscriptions from invalidation. Under pressure a refill evicts
 * another entry and can keep this worker generating network traffic forever.
 * A missing namespace proof only unmaps cached pages: the next ordinary read
 * or mmap fault refreshes metadata and keeps their bytes if the exact data
 * subscription is still current. Changed/lost data coverage is discarded by
 * that same foreground path before the bytes can be observed again. */
static void ks_invalidate_one(struct inode *i)
{
	struct address_space *mapping = i->i_mapping;
	struct ks_snapshot snapshot;
	int err = ks_snapshot_cached(i->i_sb->s_fs_info, KS_I(i)->id, &snapshot);
	bool changed = false;
	if (!err) {
		bool same = ks_cached_data_unchanged(i, &snapshot);
		ks_snapshot_free(&snapshot);
		if (same)
			return;
		changed = true;
	}
	mutex_lock(&KS_I(i)->metadata_lock);
	forget_all_cached_acls(i);
	WRITE_ONCE(KS_I(i)->revalidate, true);
	if (changed)
		WRITE_ONCE(KS_I(i)->invalidate, true);
	mutex_unlock(&KS_I(i)->metadata_lock);
	if (S_ISREG(i->i_mode)) {
		filemap_invalidate_lock(mapping);
		if (!mapping_tagged(mapping, PAGECACHE_TAG_DIRTY) &&
		    !mapping_tagged(mapping, PAGECACHE_TAG_WRITEBACK))
			unmap_mapping_range(mapping, 0, 0, 0);
		filemap_invalidate_unlock(mapping);
	}
}

static void ks_invalidation_worker(struct work_struct *work)
{
	struct ks_fs *f = container_of(work, struct ks_fs, invalidation_work);
	stqr_object_id *ids = kmalloc_array(KS_INVALIDATION_CAPACITY, sizeof(*ids), GFP_NOFS);
	for (;;) {
		unsigned count;
		bool all;
		u64 generation;
		spin_lock(&f->inode_lock);
		count = f->invalidations.count;
		all = f->invalidations.all;
		if (count && ids)
			memcpy(ids, f->invalidations.ids, count * sizeof(*ids));
		if (count && !ids) {
			all = true;
			count = 0;
		}
		ks_invalidation_clear(&f->invalidations);
		generation = ++f->invalidation_generation;
		spin_unlock(&f->inode_lock);
		if (!count && !all) {
			kfree(ids);
			return;
		}
		if (!all) {
			/* The VFS already indexes our stable object IDs. A single leaf
			 * eviction must not scan every cached inode in a large rootfs. */
			for (unsigned k = 0; k < count; k++) {
				struct inode *i = ilookup5(f->sb, ks_inode_hash(ids[k]),
							       inode_match, ids[k].bytes);
				if (!i)
					continue;
				if (!(inode_state_read_once(i) & I_NEW))
					ks_invalidate_one(i);
				iput(i);
			}
			cond_resched();
			continue;
		}
		/* The retained anchor cannot be evicted or unlinked from mount_list.
		 * Resume after it instead of rescanning every processed prefix. */
		struct inode *cursor = NULL;
		for (;;) {
			struct inode *batch[32];
			struct ks_inode *ki;
			struct inode *previous = cursor;
			struct list_head *position;
			unsigned n = 0;
			spin_lock(&f->inode_lock);
			position = cursor ? KS_I(cursor)->mount_list.next : f->inodes.next;
			while (position != &f->inodes) {
				ki = list_entry(position, struct ks_inode, mount_list);
				position = position->next;
				bool match = all;
				if (inode_state_read_once(&ki->inode) & I_NEW)
					continue;
				if (ki->invalidated_generation == generation)
					continue;
				ki->invalidated_generation = generation;
				for (unsigned k = 0; !match && k < count; k++)
					match = !memcmp(ki->id.bytes, ids[k].bytes, 32);
				if (match) {
					struct inode *i = igrab(&ki->inode);
					if (i)
						batch[n++] = i;
					if (n == ARRAY_SIZE(batch))
						break;
				}
			}
			/* The batch already owns this inode; the extra reference keeps
			 * only the traversal anchor alive after its batch iput. */
			cursor = n ? igrab(batch[n - 1]) : NULL;
			spin_unlock(&f->inode_lock);
			if (previous)
				iput(previous);
			if (!n)
				break;
			for (unsigned k = 0; k < n; k++) {
				ks_invalidate_one(batch[k]);
				iput(batch[k]);
			}
			cond_resched();
		}
	}
}
static struct inode *ks_alloc_inode(struct super_block *sb)
{
	struct ks_inode *i = kzalloc(sizeof(*i), GFP_KERNEL);
	(void)sb;
	if (!i)
		return NULL;
	mutex_init(&i->metadata_lock);
	mutex_init(&i->reference_lock);
	spin_lock_init(&i->writeback_lock);
	sema_init(&i->wb_slots, 4);
	INIT_LIST_HEAD(&i->writeback_pending);
	INIT_LIST_HEAD(&i->mount_list);
	inode_init_once(&i->inode);
	return &i->inode;
}
static void ks_free_inode(struct inode *i) { kfree(KS_I(i)); }
static void ks_evict(struct inode *i)
{
	struct ks_fs *f = i->i_sb->s_fs_info;
	spin_lock(&f->inode_lock);
	list_del_init(&KS_I(i)->mount_list);
	spin_unlock(&f->inode_lock);
	truncate_inode_pages_final(&i->i_data);
	clear_inode(i);
}
static void ks_close_lower(struct ks_fs *f)
{
	if (!f)
		return;
	WRITE_ONCE(f->stopping, true);
	ks_cache_stop(f);
	stqr_fence_close(f->fence);
	f->fence = NULL;
	for (unsigned slot = 0; slot < KS_RPC_SLOTS; slot++) {
		ks_rpc_stop(&f->rpc[slot]);
		stqr_close(f->rpc[slot].client);
	}
	kfree(f->url);
	kfree(f);
}
static void ks_drain_closes(struct ks_fs *f)
{
	if (!f->close_queue)
		return;
	if (f->write_queue)
		flush_workqueue(f->write_queue);
	ks_close_progress(f);
	wait_event(f->close_wait, !atomic_read(&f->close_pending));
}
static void ks_put_super(struct super_block *sb)
{
	struct ks_fs *f = sb->s_fs_info;
	if (!f)
		return;
	ks_drain_closes(f);
	WRITE_ONCE(f->stopping, true);
	cancel_delayed_work_sync(&f->orphan_work);
	ks_orphan_clear_waiting(f);
	if (f->lower)
		WRITE_ONCE(f->lower->stopping, true);
	/* Submission workers may wait for stable folios or dirty throttling.
	 * Drain them while their independent read/writeback workers are alive. */
	if (f->write_queue) {
		destroy_workqueue(f->write_queue);
		f->write_queue = NULL;
	}
	/* Close retirement needs writeback completion events and owns inode/orphan
	 * references; drain it before destroying the writeback producer. */
	if (f->close_queue) {
		wait_event(f->close_wait, !atomic_read(&f->close_pending));
		cancel_delayed_work_sync(&f->close_work);
		destroy_workqueue(f->close_queue);
		f->close_queue = NULL;
	}
	/* Read/writeback jobs can finish by retiring a PIN or completing an
	 * interrupted intent. Keep the mount-owned retirement queue and both
	 * connections alive until all of those producers have exited. */
	if (f->writeback_queue) {
		destroy_workqueue(f->writeback_queue);
		f->writeback_queue = NULL;
	}
	if (f->read_queue) {
		destroy_workqueue(f->read_queue);
		f->read_queue = NULL;
	}
	/* Teardown cancels connection-local touches. Persistence is requested only
	 * through the VFS sync callbacks; closing a connection adds no fence. */
	WRITE_ONCE(f->stopping, true);
	ks_cache_stop(f);
	stqr_fence_close(f->fence);
	f->fence = NULL;
	cancel_work_sync(&f->invalidation_work);
	ks_close_lower(f->lower);
	f->lower = NULL;
	for (unsigned slot = 0; slot < KS_RPC_SLOTS; slot++) {
		ks_rpc_stop(&f->rpc[slot]);
		stqr_close(f->rpc[slot].client);
	}
	ks_overlay_stop(f);
	if (f->boot_lifetime)
		fput(f->boot_lifetime);
	kfree(f->url);
	kfree(f);
	sb->s_fs_info = NULL;
}
static int ks_show_options(struct seq_file *m, struct dentry *root)
{
	struct ks_fs *f = root->d_sb->s_fs_info;
	char bucket[33];
	if (f->log_format)
		seq_puts(m, ",format=fs-log");
	bin2hex(bucket, f->bucket.bytes, 16);
	bucket[32] = 0;
	seq_show_option(m, "url", f->url);
	seq_show_option(m, "bucket", bucket);
	if (f->lower) {
		bin2hex(bucket, f->lower->bucket.bytes, 16);
		bucket[32] = 0;
		seq_show_option(m, "readonly_bucket", bucket);
	}

	if (f->cache_fixed)
		seq_printf(m, ",metadata_cache_bytes=%zu", f->cache_budget);
	return 0;
}
static int ks_show_stats(struct seq_file *m, struct dentry *root)
{
	struct ks_fs *f = root->d_sb->s_fs_info;
	seq_printf(m,
		   "\tstqr: cache_hits=%lld cache_misses=%lld rpc_get=%lld rpc_range=%lld "
		   "rpc_cas=%lld read_windows=%lld read_bytes=%lld read_ns=%lld read_queue_ns=%lld writeback_batches=%lld writeback_folios=%lld "
		   "writeback_bytes=%lld writeback_errors=%lld writeback_ns=%lld "
		   "write_snapshot_ns=%lld write_prepare_ns=%lld write_publish_ns=%lld "
		   "write_retries=%lld\n",
		   atomic64_read(&f->cache_hits), atomic64_read(&f->cache_misses),
		   atomic64_read(&f->rpc_gets), atomic64_read(&f->rpc_ranges),
		   atomic64_read(&f->rpc_cas), atomic64_read(&f->read_windows),
 atomic64_read(&f->read_bytes), atomic64_read(&f->read_ns), atomic64_read(&f->read_queue_ns),
		   atomic64_read(&f->writeback_batches), atomic64_read(&f->writeback_folios),
		   atomic64_read(&f->writeback_bytes), atomic64_read(&f->writeback_errors),
		   atomic64_read(&f->writeback_ns), atomic64_read(&f->write_snapshot_ns),
		   atomic64_read(&f->write_prepare_ns), atomic64_read(&f->write_publish_ns),
		   atomic64_read(&f->write_retries));
	spin_lock(&f->wb_diag_lock);
	seq_printf(m, "\tstqr_writeback: queued=%lld deferred=%lld acked_bytes=%lld last_errno=%d last_ino=%lu last_offset=%llu\n",
		   atomic64_read(&f->wb_pending), atomic64_read(&f->wb_deferred),
		   atomic64_read(&f->wb_acked), f->wb_last_error, f->wb_last_ino, f->wb_last_offset);
	spin_unlock(&f->wb_diag_lock);
	seq_printf(m, "\tstqr_cache: budget=%zu charged=%zu subscribes=%lld\n",
		   READ_ONCE(f->cache_budget), ks_cache_bytes(f), atomic64_read(&f->cache_subscribes));
	if (f->lower)
		seq_printf(m, "\tstqr_lower: lower_cache_hits=%lld lower_cache_misses=%lld lower_rpc_get=%lld lower_rpc_range=%lld\n",
			   atomic64_read(&f->lower->cache_hits), atomic64_read(&f->lower->cache_misses),
			   atomic64_read(&f->lower->rpc_gets), atomic64_read(&f->lower->rpc_ranges));
	return 0;
}
static int ks_statfs(struct dentry *d, struct kstatfs *s)
{
	struct ks_fs *f = d->d_sb->s_fs_info;
	stqr_space space;
	int err = ks_bucket_space(f, &space);
	if (err)
		return err;
	memset(s, 0, sizeof(*s));
	s->f_type = KS_MAGIC;
	s->f_bsize = 4096;
	s->f_frsize = 4096;
	s->f_namelen = f->log_format ? 32 : 255;
	s->f_blocks = space.total / 4096;
	s->f_bfree = space.free / 4096;
	s->f_bavail = space.available / 4096;
	return 0;
}
static int ks_sync_fs(struct super_block *sb, int wait)
{
	return wait ? ks_checkpoint(sb->s_fs_info) : 0;
}
/* A forced local unmount explicitly cancels hard reconnects. Ordinary unmount
 * persistence follows the VFS sync_fs request; put_super adds no extra fence. */
static void ks_umount_begin(struct super_block *sb)
{
	struct ks_fs *f = sb->s_fs_info;
	WRITE_ONCE(f->stopping, true);
	if (f->lower)
		WRITE_ONCE(f->lower->stopping, true);
}
static const struct super_operations ks_super_ops = {
    .umount_begin = ks_umount_begin,
    .alloc_inode = ks_alloc_inode,
    .free_inode = ks_free_inode,
    .evict_inode = ks_evict,
    .put_super = ks_put_super,
    .sync_fs = ks_sync_fs,
    .show_options = ks_show_options,
    .show_stats = ks_show_stats,
    .statfs = ks_statfs,
};
#include "fslog_vfs.c"
static int ks_fill_super(struct super_block *sb, struct fs_context *fc)
{
	struct ks_context *c = fc->fs_private;
	struct ks_fs *f;
	struct ks_snapshot root;
	struct inode *inode;
	int err;
	unsigned saved;
	if (!c->url || !c->username || !c->password || (!c->bucket_name && !memcmp(c->bucket.bytes, (u8[16]){0}, 16)))
		return -EINVAL;
	if (c->log_format &&
	    (c->bd || c->device || c->create || c->whitelist || c->lower_name || c->boot_lifetime ||
	     memcmp(c->lower.bytes, (u8[16]){0}, 16)))
		return -EINVAL;
	if (current->nsproxy->net_ns != &init_net)
		return -EOPNOTSUPP;
    // Name resolution is connection bootstrap only. Persisted filesystem and
    // block metadata and all owner sessions continue to use canonical IDs.
    if(c->bucket_name || c->lower_name) {
        stqr_client *resolver=NULL;
        if(c->bucket_name) {
            err=stqr_dial_bucket(&resolver,c->url,c->username,c->password,c->bucket_name,c->log_format?"fs-log":c->bd?"bd":"fs",c->timeout);
            if(err)return err;
            stqr_bucket_id(resolver,&c->bucket);stqr_close(resolver);
        }
        if(c->lower_name) {
            if(c->bd)return -EINVAL;
            err=stqr_dial_bucket(&resolver,c->url,c->username,c->password,c->lower_name,"fs",c->timeout);
            if(err)return err;
            stqr_bucket_id(resolver,&c->lower);stqr_close(resolver);
        }
    }
	if (c->bd) {
		if (c->create || c->whitelist || c->boot_lifetime ||
		    memcmp(c->lower.bytes, (u8[16]){0}, 16))
			return -EINVAL;
		err = ks_bd_fill_super(sb, c->url, c->username, c->password, c->bucket, c->timeout,
				       c->readonly || !!(fc->sb_flags & SB_RDONLY), c->device);
		if (err && sb->s_fs_info && !sb->s_root)
			sb->s_op->put_super(sb);
		return err;
	}
	if (c->device)
		return -EINVAL;
	err = super_setup_bdi(sb);
	if (err)
		return err;
	f = kzalloc(sizeof(*f), GFP_KERNEL);
	if (!f)
		return -ENOMEM;
	for (unsigned slot = 0; slot < KS_RPC_SLOTS; slot++)
		mutex_init(&f->rpc[slot].lock);
	mutex_init(&f->sync_lock);
	mutex_init(&f->overlay_lock);
	mutex_init(&f->overlay_cache_lock);
	spin_lock_init(&f->inode_lock);
	spin_lock_init(&f->orphan_wait_lock);
	hash_init(f->orphan_waiting);
	INIT_LIST_HEAD(&f->inodes);
	INIT_LIST_HEAD(&f->small_writes);
	INIT_WORK(&f->invalidation_work, ks_invalidation_worker);
	INIT_DELAYED_WORK(&f->orphan_work, ks_orphan_worker);
	f->sb = sb;
	f->log_format = c->log_format;
	f->log_uid = from_kuid(&init_user_ns, current_fsuid());
	f->log_gid = from_kgid(&init_user_ns, current_fsgid());
	sb->s_bdi->ra_pages = KS_READ_FOLIOS;
	f->readonly = c->readonly || !!(fc->sb_flags & SB_RDONLY);
	if (f->readonly && c->create) {
		kfree(f);
		return -EINVAL;
	}
	f->cache_budget = c->cache_bytes;
	f->cache_fixed = c->cache_fixed;
	if (c->boot_lifetime)
		f->boot_lifetime = get_file(c->boot_lifetime);
	f->bucket = c->bucket;
	f->url = kstrdup(c->url, GFP_KERNEL);
	if (!f->url) {
		if (f->boot_lifetime)
			fput(f->boot_lifetime);
		kfree(f);
		return -ENOMEM;
	}
	sb->s_xattr = c->log_format ? NULL : ks_xattrs;
	if (!c->log_format)
		sb->s_flags |= SB_POSIXACL;
	sb->s_fs_info = f;
	sb->s_op = &ks_super_ops;
	sb->s_blocksize = PAGE_SIZE;
	sb->s_blocksize_bits = PAGE_SHIFT;
	sb->s_magic = KS_MAGIC;
	sb->s_maxbytes = MAX_LFS_FILESIZE;
	sb->s_time_gran = 1;
	sb->s_flags |= SB_NOATIME;
	if (f->readonly)
		sb->s_flags |= SB_RDONLY;
#if LINUX_VERSION_CODE < KERNEL_VERSION(6, 9, 0)
	sb->s_d_op = c->log_format ? &log_dentry_ops : &ks_dentry_ops;
#else
	set_default_d_op(sb, c->log_format ? &log_dentry_ops : &ks_dentry_ops);
#endif
 f->read_queue = alloc_workqueue("kstqr-read", WQ_UNBOUND | WQ_MEM_RECLAIM, 8);
 if (!f->read_queue) { ks_put_super(sb); return -ENOMEM; }
 /* Keep executable page faults independent of sparse writeback bursts. */
 sema_init(&f->wb_slots, 8);
 spin_lock_init(&f->wb_diag_lock);
 f->writeback_queue = alloc_workqueue("kstqr-writeback", WQ_UNBOUND | WQ_MEM_RECLAIM, 0);
 if (!f->writeback_queue) { ks_put_super(sb); return -ENOMEM; }
 /* Never queue AIO submitters on the pool which must complete the
  * writeback they can wait for (including O_SYNC and stable folios). */
 f->write_queue = alloc_workqueue("kstqr-write", WQ_UNBOUND | WQ_MEM_RECLAIM, 32);
 if (!f->write_queue) { ks_put_super(sb); return -ENOMEM; }
 sema_init(&f->close_slots, 64);
 spin_lock_init(&f->close_lock);
 INIT_LIST_HEAD(&f->closing);
 init_waitqueue_head(&f->close_wait);
 INIT_DELAYED_WORK(&f->close_work, ks_close_worker);
 f->close_queue = alloc_workqueue("kstqr-close", WQ_UNBOUND | WQ_MEM_RECLAIM, 1);
 if (!f->close_queue) { ks_put_super(sb); return -ENOMEM; }

	saved = enter_fs(f);
	err = 0;
	for (unsigned slot = 0; slot < KS_RPC_SLOTS && !err; slot++)
		err = stqr_dial(&f->rpc[slot].client, c->url, c->username, c->password, c->bucket,
				c->log_format ? "fs-log" : "fs", c->timeout);
	if (!err)
		for (unsigned slot = 0; slot < KS_RPC_SLOTS; slot++)
			ks_rpc_start(&f->rpc[slot],f);
	if (!err && c->log_format) {
		stqr_object_id zero = {0};
		/* A synthetic root has no object, root record, cache subscription or
		 * PIN. All entries directly address their literal filename object. */
		err = ks_log_rpc(f, 0, zero, 0, NULL, 0, NULL, &f->log_permissions, NULL);
		if (!err && !(f->log_permissions & (LOG_READ | LOG_WRITE | LOG_APPEND)))
			err = -EACCES;
		if (!err) {
			inode = log_inode(sb, zero, NULL, true);
			if (IS_ERR(inode))
				err = PTR_ERR(inode);
			else if (!(sb->s_root = d_make_root(inode)))
				err = -ENOMEM;
		}
		leave_fs(f, saved);
		if (err)
			ks_put_super(sb);
		return err;
	}
	if (!err)
		err = ks_cache_start(f, c->username, c->password, c->timeout);
	if (!err && memcmp(c->lower.bytes, (u8[16]){0}, 16)) {
		if (!memcmp(c->lower.bytes, c->bucket.bytes, 16))
			err = -EINVAL;
		else {
			struct ks_fs *lower = kzalloc(sizeof(*lower), GFP_KERNEL);
			if (!lower)
				err = -ENOMEM;
			else {
				f->lower = lower;
				lower->parent = f;
				lower->readonly = true;
				lower->bucket = c->lower;
				lower->cache_budget = c->cache_bytes;
				lower->cache_fixed = c->cache_fixed;
				lower->url = kstrdup(c->url, GFP_KERNEL);
				for (unsigned slot = 0; slot < KS_RPC_SLOTS; slot++)
					mutex_init(&lower->rpc[slot].lock);
				mutex_init(&lower->sync_lock);
				spin_lock_init(&lower->inode_lock);
				INIT_LIST_HEAD(&lower->inodes);
				INIT_WORK(&lower->invalidation_work, ks_invalidation_worker);
				if (!lower->url)
					err = -ENOMEM;
				for (unsigned slot = 0; slot < KS_RPC_SLOTS && !err; slot++)
					err =
					    stqr_dial(&lower->rpc[slot].client, c->url, c->username,
						      c->password, c->lower, "fs", c->timeout);
				if (!err)
					for (unsigned slot = 0; slot < KS_RPC_SLOTS; slot++)
						ks_rpc_start(&lower->rpc[slot],lower);
				if (!err)
					err = ks_cache_start(lower, c->username, c->password,
							     c->timeout);
			}
		}
	}

	if (!err)
		err = ks_open_root(f, from_kuid(&init_user_ns, current_fsuid()),
				   from_kgid(&init_user_ns, current_fsgid()), c->whitelist, &root);
	if (!err && f->lower) {
		err = ks_overlay_validate_policy(f, c->whitelist);
		if (err)
			ks_snapshot_free(&root);
	}

	if (!err) {
		if (root.node.kind != 2 || root.node.removed)
			err = -ENOTDIR;
		else {
			inode = get_inode(sb, ks_root_id, &root.node, &root.info);
			if (IS_ERR(inode))
				err = PTR_ERR(inode);
			else {
				sb->s_root = d_make_root(inode);
				if (!sb->s_root)
					err = -ENOMEM;
			}
		}
		ks_snapshot_free(&root);
	}
	leave_fs(f, saved);
	if (err)
		ks_put_super(sb);
	else
		ks_schedule_orphans(f);
	return err;
}
enum {
	Opt_url,
	Opt_bucket,
	Opt_credentials,
	Opt_timeout,
	Opt_init,
	Opt_readonly,
	Opt_cache,
	Opt_lower,
	Opt_whitelist,
	Opt_boot_lifetime,
	Opt_bd,
	Opt_device,
	Opt_format
};
static const struct fs_parameter_spec ks_parameters[] = {
    fsparam_string("url", Opt_url),
    fsparam_string("bucket", Opt_bucket),
    fsparam_fd("credentials", Opt_credentials),
    fsparam_u32("timeout_ms", Opt_timeout),
    fsparam_u32("metadata_cache_bytes", Opt_cache),
    fsparam_string("readonly_bucket", Opt_lower),
    fsparam_string("whitelist", Opt_whitelist),
    fsparam_fd("boot_lifetime", Opt_boot_lifetime),
    fsparam_flag("bd", Opt_bd),
    fsparam_string("device", Opt_device),
    fsparam_string("format", Opt_format),
    fsparam_flag("init", Opt_init),
    fsparam_flag("readonly", Opt_readonly),
    {}};
static int credentials(struct ks_context *c, struct file *file)
{
	struct inode *i = file_inode(file);
	char *raw, *line, *next;
	loff_t position = 0;
	ssize_t size;
	int err = 0;
	if (!S_ISREG(i->i_mode) || !(file->f_mode & FMODE_READ) || (i->i_mode & 0077) ||
	    !uid_eq(i->i_uid, current_fsuid()) || i_size_read(i) <= 0 || i_size_read(i) > 8192 ||
	    c->username || c->password)
		return -EACCES;
	raw = kzalloc(8193, GFP_KERNEL);
	if (!raw)
		return -ENOMEM;
	size = kernel_read(file, raw, 8192, &position);
	if (size <= 0) {
		err = size ? size : -EINVAL;
		goto out;
	}
	if (memchr(raw, 0, size)) {
		err = -EINVAL;
		goto out;
	}
	raw[size] = 0;
	line = raw;
	while (line && *line) {
		char *value;
		next = strchr(line, '\n');
		if (next)
			*next++ = 0;
		value = strchr(line, '=');
		if (!value) {
			err = -EINVAL;
			break;
		}
		*value++ = 0;
		if (!strcmp(line, "username") && !c->username)
			c->username = kstrdup(value, GFP_KERNEL);
		else if (!strcmp(line, "password") && !c->password)
			c->password = kstrdup(value, GFP_KERNEL);
		else {
			err = -EINVAL;
			break;
		}
		if ((!strcmp(line, "username") && !c->username) ||
		    (!strcmp(line, "password") && !c->password)) {
			err = -ENOMEM;
			break;
		}
		line = next;
	}
	if (!err && (!c->username || !c->password || !*c->username || !*c->password))
		err = -EINVAL;
out:
	memzero_explicit(raw, 8193);
	kfree(raw);
	return err;
}
static int ks_parse(struct fs_context *fc, struct fs_parameter *param)
{
	struct ks_context *c = fc->fs_private;
	struct fs_parse_result result;
	int opt = fs_parse(fc, ks_parameters, param, &result);
	if (opt < 0)
		return opt;
	switch (opt) {
	case Opt_url:
		kfree(c->url);
		c->url = param->string;
		param->string = NULL;
		break;
    case Opt_bucket:
    case Opt_lower: {
        stqr_id *id=opt==Opt_bucket?&c->bucket:&c->lower;
        char **name=opt==Opt_bucket?&c->bucket_name:&c->lower_name;
        kfree(*name);*name=NULL;memset(id,0,sizeof(*id));
        if(!stqr_parse_id(param->string,id))return memcmp(id->bytes,(u8[16]){0},16)?0:-EINVAL;
        memset(id,0,sizeof(*id));
        if(!*param->string || strlen(param->string)>260)return -EINVAL;
        *name=param->string;param->string=NULL;
        break;
    }
	case Opt_whitelist:
		kfree(c->whitelist);
		c->whitelist = param->string;
		param->string = NULL;
		break;
	case Opt_boot_lifetime:
		if (param->type != fs_value_is_file || !S_ISSOCK(file_inode(param->file)->i_mode) ||
		    c->boot_lifetime)
			return -EINVAL;
		c->boot_lifetime = get_file(param->file);
		break;
	case Opt_credentials:
		if (param->type != fs_value_is_file)
			return -EINVAL;
		return credentials(c, param->file);
	case Opt_timeout:
		if (!result.uint_32 || result.uint_32 > 3600000)
			return -EINVAL;
		c->timeout = result.uint_32;
		break;
	case Opt_cache:
		if (result.uint_32 > (128U << 20))
			return -EINVAL;
		c->cache_fixed = true;
		c->cache_bytes = result.uint_32;
		break;
	case Opt_format:
		if (strcmp(param->string, "fs") && strcmp(param->string, "fs-log"))
			return -EINVAL;
		c->log_format = !strcmp(param->string, "fs-log");
		break;
	case Opt_bd:
		c->bd = true;
		break;
	case Opt_device:
		kfree(c->device);
		c->device = param->string;
		param->string = NULL;
		break;
	case Opt_init:
		c->create = true;
		break;
	case Opt_readonly:
		c->readonly = true;
		break;
	}
	return 0;
}
static int ks_get_tree(struct fs_context *fc)
{
	struct ks_context *c = fc->fs_private;
	const char *host;
	char *source;

	if (!c->url)
		return -EINVAL;
	host = c->url;
	if (!strncmp(host, "http://", 7))
		host += 7;
	else if (!strncmp(host, "ws://", 5))
		host += 5;
	if (c->bucket_name)
		source = kasprintf(GFP_KERNEL, "stqr://%s/%s", host, c->bucket_name);
	else
		source = kasprintf(GFP_KERNEL, "stqr://%s/%*phN", host, 16, c->bucket.bytes);
	if (!source)
		return -ENOMEM;
	kfree(fc->source);
	fc->source = source;
	return get_tree_nodev(fc, ks_fill_super);
}
static void ks_free_context(struct fs_context *fc)
{
	struct ks_context *c = fc->fs_private;
	if (c) {
		kfree(c->url);
 kfree(c->bucket_name);kfree(c->lower_name);
		kfree(c->whitelist);
		kfree(c->device);
		if (c->boot_lifetime)
			fput(c->boot_lifetime);
		kfree_sensitive(c->username);
		kfree_sensitive(c->password);
		kfree(c);
	}
}
static const struct fs_context_operations ks_context_ops = {
    .free = ks_free_context, .parse_param = ks_parse, .get_tree = ks_get_tree};
static int ks_init_context(struct fs_context *fc)
{
	struct ks_context *c = kzalloc(sizeof(*c), GFP_KERNEL);
	if (!c)
		return -ENOMEM;
	c->timeout = 30000;
	c->cache_bytes = 8U << 20;
	fc->fs_private = c;
	fc->ops = &ks_context_ops;
	return 0;
}
#include "notify.c"
static void ks_kill_sb(struct super_block *sb)
{
	if (sb->s_magic == 0x53544244)
		ks_bd_kill_sb(sb);
	else {
		if (sb->s_op == &ks_super_ops && sb->s_fs_info) {
			ks_drain_closes(sb->s_fs_info);
			ks_notify_stop(sb->s_fs_info);
		}
		kill_anon_super(sb);
	}
}
static struct file_system_type ks_type = {
    .owner = THIS_MODULE,
    .name = "kstqr",
    .init_fs_context = ks_init_context,
    .parameters = ks_parameters,
    .kill_sb = ks_kill_sb,
};
static int __init ks_init(void)
{
	int err = ks_transport_start();
	if (err)
		return err;
	err = ks_bd_init();
	if (err) {
		ks_transport_stop();
		return err;
	}
	err = register_filesystem(&ks_type);
	if (err) {
		ks_bd_exit();
		ks_transport_stop();
	}
	return err;
}
static void __exit ks_exit(void)
{
	unregister_filesystem(&ks_type);
	ks_bd_exit();
	rcu_barrier();
	ks_transport_stop();
}
module_init(ks_init);
module_exit(ks_exit);
MODULE_LICENSE("GPL");
MODULE_DESCRIPTION("Standalone STQR network filesystem client");
MODULE_ALIAS_FS("kstqr");
