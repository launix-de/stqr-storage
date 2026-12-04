// SPDX-License-Identifier: GPL-3.0-only
#include "fslog_codec.h"
#define LOG_READ 1
#define LOG_WRITE 2
#define LOG_APPEND 4
#define LOG_DELETE 8
static const struct inode_operations log_dir_ops, log_file_ops;
static const struct file_operations log_file_fops, log_dir_fops;
static struct inode *log_inode(struct super_block *sb, stqr_object_id id, const stqr_info *info,
			       bool root)
{
	struct ks_fs *f = sb->s_fs_info;
	struct inode *i =
	    iget5_locked(sb, root ? 1 : ks_inode_hash(id), inode_match, inode_set, id.bytes);
	if (!i)
		return ERR_PTR(-ENOMEM);
	if (inode_state_read_once(i) & I_NEW) {
		i->i_ino = root ? 1 : ks_inode_hash(id);
		i->i_mode = root ? (S_IFDIR | 0777) : (S_IFREG | 0666);
		i_uid_write(i, f->log_uid);
		i_gid_write(i, f->log_gid);
		i->i_op = root ? &log_dir_ops : &log_file_ops;
		i->i_fop = root ? &log_dir_fops : &log_file_fops;
		set_nlink(i, root ? 2 : 1);
		unlock_new_inode(i);
	}
	if (info) {
		i_size_write(i, info->length);
		i->i_blocks = DIV_ROUND_UP_ULL(info->length, 512);
	}
	return i;
}
#if LINUX_VERSION_CODE < KERNEL_VERSION(6, 9, 0)
static int log_revalidate(struct dentry *d, unsigned flags)
#else
static int log_revalidate(struct inode *parent, const struct qstr *name, struct dentry *d,
			  unsigned flags)
#endif
{
#if LINUX_VERSION_CODE >= KERNEL_VERSION(6, 9, 0)
	(void)parent;
	(void)name;
#endif
	if (flags & LOOKUP_RCU)
		return -ECHILD;
	return IS_ROOT(d) ? 1 : 0;
}
static const struct dentry_operations log_dentry_ops = {.d_revalidate = log_revalidate};
static struct dentry *log_lookup(struct inode *parent, struct dentry *d, unsigned flags)
{
	stqr_object_id id;
	stqr_info info;
	struct inode *i = NULL;
	int err;
	err = ks_log_encode(d->d_name.name, d->d_name.len, id.bytes);
	if (err)
		return ERR_PTR(err);
	err = ks_log_rpc(parent->i_sb->s_fs_info, 1, id, 0, NULL, 0, NULL, NULL, &info);
	if (err && err != -ENOENT)
		return ERR_PTR(err);
	if (!err) {
		i = log_inode(parent->i_sb, id, &info, false);
		if (IS_ERR(i))
			return ERR_CAST(i);
	}
	d_add(d, i);
	return NULL;
}
static int log_create(struct mnt_idmap *map, struct inode *parent, struct dentry *d, umode_t mode,
		      bool excl)
{
	struct ks_fs *f = parent->i_sb->s_fs_info;
	stqr_object_id id;
	stqr_info info;
	stqr_options opt = {.absent = 1};
	u64 start;
	struct inode *i;
	int err;
	if (f->readonly)
		return -EROFS;
	if (!(f->log_permissions & LOG_APPEND))
		return -EACCES;
	err = ks_log_encode(d->d_name.name, d->d_name.len, id.bytes);
	if (err)
		return err;
	err = ks_log_rpc(f, 4, id, 0, NULL, 0, &opt, &start, &info);
	if (err == -EAGAIN) {
		if (excl)
			return -EEXIST;
		err = ks_log_rpc(f, 1, id, 0, NULL, 0, NULL, NULL, &info);
	}
	if (err)
		return err;
	i = log_inode(parent->i_sb, id, &info, false);
	if (IS_ERR(i))
		return PTR_ERR(i);
	d_instantiate(d, i);
	return 0;
}
static int log_getattr(struct mnt_idmap *map, const struct path *path, struct kstat *stat, u32 mask,
		       unsigned flags)
{
	struct inode *i = d_inode(path->dentry);
	stqr_info info;
	int err;
	if (!S_ISDIR(i->i_mode)) {
		err = ks_log_rpc(i->i_sb->s_fs_info, 1, KS_I(i)->id, 0, NULL, 0, NULL, NULL, &info);
		if (err)
			return err;
		i_size_write(i, info.length);
		i->i_blocks = DIV_ROUND_UP_ULL(info.length, 512);
	}
	generic_fillattr(map, mask, i, stat);
	return 0;
}
static int log_setattr(struct mnt_idmap *map, struct dentry *d, struct iattr *attr)
{
	struct inode *i = d_inode(d);
	struct ks_fs *f = i->i_sb->s_fs_info;
	stqr_info info;
	u64 start;
	int err;
	if (f->readonly)
		return -EROFS;
	if (attr->ia_valid & (ATTR_MODE | ATTR_UID | ATTR_GID | ATTR_ATIME_SET | ATTR_MTIME_SET))
		return -EOPNOTSUPP;
	if (!(attr->ia_valid & ATTR_SIZE))
		return -EOPNOTSUPP;
	if (attr->ia_size < 0)
		return -EINVAL;
	if (f->log_permissions & LOG_WRITE)
		err = ks_log_rpc(f, 5, KS_I(i)->id, attr->ia_size, NULL, 0, NULL, NULL, &info);
	else if ((f->log_permissions & LOG_APPEND) && !attr->ia_size) {
		stqr_options o = {.has_length = 1, .length = 0};
		err = ks_log_rpc(f, 4, KS_I(i)->id, 0, NULL, 0, &o, &start, &info);
	} else
		return -EACCES;
	if (!err) {
		i_size_write(i, info.length);
		i->i_blocks = DIV_ROUND_UP_ULL(info.length, 512);
	}
	return err;
}
static int log_open(struct inode *i, struct file *file)
{
	struct ks_fs *f = i->i_sb->s_fs_info;
	stqr_info info;
	if ((file->f_mode & FMODE_WRITE) && !(f->log_permissions & (LOG_WRITE | LOG_APPEND)))
		return -EACCES;
	int err = ks_log_rpc(i->i_sb->s_fs_info, 1, KS_I(i)->id, 0, NULL, 0, NULL, NULL, &info);
	if (!err)
		i_size_write(i, info.length);
	return err;
}
static ssize_t log_read_iter(struct kiocb *iocb, struct iov_iter *to)
{
	struct inode *i = file_inode(iocb->ki_filp);
	struct ks_fs *f = i->i_sb->s_fs_info;
	void *data = NULL;
	size_t n = min_t(size_t, iov_iter_count(to), 1U << 20);
	int err;
	if (!(f->log_permissions & LOG_READ))
		return -EACCES;
	if (iocb->ki_pos < 0)
		return -EINVAL;
	if (!n)
		return 0;
	if (iocb->ki_pos >= i_size_read(i)) {
		stqr_info latest;
		err = ks_log_rpc(f, 1, KS_I(i)->id, 0, NULL, 0, NULL, NULL, &latest);
		if (err)
			return err;
		i_size_write(i, latest.length);
		if (iocb->ki_pos >= latest.length)
			return 0;
	}
	err = ks_log_rpc(f, 2, KS_I(i)->id, iocb->ki_pos, NULL, n, NULL, &data, NULL);
	if (err == -ERANGE) {
		stqr_info latest;
		int staterr = ks_log_rpc(f, 1, KS_I(i)->id, 0, NULL, 0, NULL, NULL, &latest);
		if (staterr)
			return staterr;
		if (iocb->ki_pos >= latest.length)
			return 0;
	}
	if (err >= 0) {
		size_t copied = copy_to_iter(data, err, to);
		iocb->ki_pos += copied;
		err = copied ? copied : err ? -EFAULT : 0;
	}
	kvfree(data);
	return err;
}
static ssize_t log_write_iter(struct kiocb *iocb, struct iov_iter *from)
{
	struct inode *i = file_inode(iocb->ki_filp);
	struct ks_fs *f = i->i_sb->s_fs_info;
	stqr_info info;
	stqr_options opt = {0};
	u64 start = iocb->ki_pos;
	size_t n = min_t(size_t, iov_iter_count(from), 1U << 20);
	void *data;
	int err;
	bool append = iocb->ki_flags & IOCB_APPEND;
	if (f->readonly)
		return -EROFS;
	if (start > MAX_LFS_FILESIZE)
		return -EINVAL;
	if (append ? !(f->log_permissions & LOG_APPEND)
		   : !(f->log_permissions & (LOG_WRITE | LOG_APPEND)))
		return -EACCES;
	if (!n)
		return 0;
	data = kvmalloc(n, GFP_NOFS);
	if (!data)
		return -ENOMEM;
	{
		size_t copied = copy_from_iter(data, n, from);
		if (copied != n) {
			iov_iter_revert(from, copied);
			kvfree(data);
			return -EFAULT;
		}
	}
	if (append || !(f->log_permissions & LOG_WRITE)) {
		if (!append) {
			opt.has_length = 1;
			opt.length = start;
		}
		err = ks_log_rpc(f, 4, KS_I(i)->id, 0, data, n, &opt, &start, &info);
	} else
		err = ks_log_rpc(f, 3, KS_I(i)->id, start, data, n, NULL, NULL, &info);
	kvfree(data);
	if (err) {
		iov_iter_revert(from, n);
		return err;
	}
	iocb->ki_pos = start + n;
	i_size_write(i, info.length);
	i->i_blocks = DIV_ROUND_UP_ULL(info.length, 512);
	if (iocb->ki_flags & (IOCB_DSYNC | IOCB_SYNC)) {
		err = ks_checkpoint(f);
		if (err)
			return err;
	}
	return n;
}
static loff_t log_llseek(struct file *file, loff_t offset, int whence)
{
	if (whence == SEEK_END) {
		struct inode *i = file_inode(file);
		stqr_info info;
		int err =
		    ks_log_rpc(i->i_sb->s_fs_info, 1, KS_I(i)->id, 0, NULL, 0, NULL, NULL, &info);
		if (err)
			return err;
		i_size_write(i, info.length);
	}
	return generic_file_llseek(file, offset, whence);
}
static int log_fsync(struct file *file, loff_t start, loff_t end, int datasync)
{
	return ks_checkpoint(file_inode(file)->i_sb->s_fs_info);
}
static int log_unlink(struct inode *parent, struct dentry *d)
{
	struct ks_fs *f = parent->i_sb->s_fs_info;
	int err;
	if (f->readonly)
		return -EROFS;
	if (!(f->log_permissions & LOG_DELETE))
		return -EACCES;
	err = ks_log_rpc(f, 6, KS_I(d_inode(d))->id, 0, NULL, 0, NULL, NULL, NULL);
	if (!err)
		clear_nlink(d_inode(d));
	return err;
}
struct log_dir_state {
	stqr_object_page page;
	stqr_object_id after;
	size_t index;
	bool has_after, done;
	loff_t pos;
};
static int log_dir_open(struct inode *i, struct file *file)
{
	file->private_data = kzalloc(sizeof(struct log_dir_state), GFP_KERNEL);
	return file->private_data ? 0 : -ENOMEM;
}
static int log_dir_release(struct inode *i, struct file *file)
{
	struct log_dir_state *s = file->private_data;
	stqr_object_page_free(&s->page);
	kfree(s);
	return 0;
}
static int log_iterate(struct file *file, struct dir_context *ctx)
{
	struct log_dir_state *s = file->private_data;
	struct ks_fs *f = file_inode(file)->i_sb->s_fs_info;
	int err;
	if (ctx->pos != s->pos) {
		if (ctx->pos)
			return -EINVAL;
		stqr_object_page_free(&s->page);
		memset(s, 0, sizeof(*s));
	}
	if (!dir_emit_dots(file, ctx)) {
		s->pos = ctx->pos;
		return 0;
	}
	s->pos = ctx->pos;
	for (;;) {
		if (s->index == s->page.count) {
			if (s->page.entries) {
				s->after = s->page.next;
				s->has_after = true;
				s->done = !s->page.more;
				stqr_object_page_free(&s->page);
				s->index = 0;
			}
			if (s->done)
				return 0;
			err = ks_log_rpc(f, 7, s->after, s->has_after, NULL, 256, NULL, &s->page,
					 NULL);
			if (err)
				return err;
			if (!s->page.count) {
				if (s->page.more) {
					s->after = s->page.next;
					s->has_after = true;
					stqr_object_page_free(&s->page);
					continue;
				}
				s->done = true;
				stqr_object_page_free(&s->page);
				return 0;
			}
		}
		{
			stqr_object_entry *entry = &s->page.entries[s->index];
			char name[33];
			int n = ks_log_decode(entry->id.bytes, name);
			if (n < 0)
				return -EIO;
			if (!dir_emit(ctx, name, n, ks_inode_hash(entry->id), DT_REG))
				return 0;
			s->index++;
			ctx->pos++;
			s->pos = ctx->pos;
		}
	}
}
static const struct inode_operations log_dir_ops = {
    .lookup = log_lookup, .create = log_create, .getattr = log_getattr, .unlink = log_unlink};
static const struct inode_operations log_file_ops = {.getattr = log_getattr,
						     .setattr = log_setattr};
static const struct file_operations log_file_fops = {.owner = THIS_MODULE,
						     .open = log_open,
						     .read_iter = log_read_iter,
						     .write_iter = log_write_iter,
						     .llseek = log_llseek,
						     .fsync = log_fsync};
static const struct file_operations log_dir_fops = {.owner = THIS_MODULE,
						    .open = log_dir_open,
						    .release = log_dir_release,
						    .iterate_shared = log_iterate,
						    .llseek = generic_file_llseek};
