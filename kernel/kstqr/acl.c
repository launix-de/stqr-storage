// SPDX-License-Identifier: GPL-3.0-only
/* Included by objects.c. STFS stores Linux POSIX ACL xattrs in init_user_ns. */
#include <linux/posix_acl.h>
#include <linux/posix_acl_xattr.h>

static const u8 *node_xattr(const struct ks_node *node, const char *name, size_t *size)
{
	struct buf d = {.p = (u8 *)node->xattrs, .n = node->xattrs_size};
	unsigned count = d.p ? readnum(&d, 4) : 0;

	/* decode_node already validated lengths and ordering. */
	while (count--) {
		size_t kn;
		const u8 *key = readblob(&d, &kn);
		const u8 *value = readblob(&d, size);

		if (kn == strlen(name) && !memcmp(key, name, kn))
			return value;
	}
	return NULL;
}

static struct posix_acl *decode_acl(const u8 *value, size_t size)
{
	struct posix_acl *acl = posix_acl_from_xattr(&init_user_ns, value, size);

	if (IS_ERR(acl))
		return acl;
	if (!acl || posix_acl_valid(&init_user_ns, acl)) {
		posix_acl_release(acl);
		return ERR_PTR(-EUCLEAN);
	}
	return acl;
}

struct posix_acl *ks_read_acl(struct ks_fs *f, stqr_object_id id, int type)
{
	struct ks_snapshot s;
	struct posix_acl *acl;
	const u8 *value;
	size_t size;
	int err = ks_snapshot(f, id, &s);

	if (err)
		return ERR_PTR(err);
	value = node_xattr(&s.node, posix_acl_xattr_name(type), &size);
	acl = value ? decode_acl(value, size) : NULL;
	ks_snapshot_free(&s);
	return acl;
}

/* The Linux xattr ABI is little-endian. Use the same checked writer as
 * STFS across kernels with different posix_acl_to_xattr signatures. */
static void encode_acl(struct buf *b, const struct posix_acl *acl)
{
	unsigned k;

	if (posix_acl_xattr_size(acl->a_count) > XATTR_SIZE_MAX) {
		b->err = -E2BIG;
		return;
	}
	number(b, POSIX_ACL_XATTR_VERSION, 4);
	for (k = 0; k < acl->a_count; k++) {
		const struct posix_acl_entry *e = &acl->a_entries[k];
		u32 id = ACL_UNDEFINED_ID;
		if (e->e_tag == ACL_USER)
			id = from_kuid(&init_user_ns, e->e_uid);
		if (e->e_tag == ACL_GROUP)
			id = from_kgid(&init_user_ns, e->e_gid);
		number(b, e->e_tag, 2);
		number(b, e->e_perm, 2);
		number(b, id, 4);
	}
}

static void initial_acl(struct buf *attrs, int type, const struct posix_acl *acl)
{
	const char *name = posix_acl_xattr_name(type);

	if (!acl)
		return;
	blob(attrs, name, strlen(name));
	varint(attrs, posix_acl_xattr_size(acl->a_count));
	encode_acl(attrs, acl);
}

/* Recompute against each CAS snapshot. chmod changes permissions in place
 * in the encoding, without changing entry count or touching the default ACL. */
static int chmod_acl(struct ks_node *node, struct buf *copy)
{
	size_t size;
	const u8 *value = node_xattr(node, XATTR_NAME_POSIX_ACL_ACCESS, &size);
	struct posix_acl *acl;
	int err;

	if (!value)
		return 0;
	acl = decode_acl(value, size);
	if (IS_ERR(acl))
		return PTR_ERR(acl);
	err = __posix_acl_chmod(&acl, GFP_NOFS, node->mode);
	if (!err) {
		size_t offset = value - node->xattrs;
		put(copy, node->xattrs, offset);
		encode_acl(copy, acl);
		put(copy, value + size, node->xattrs_size - offset - size);
		err = copy->err;
		if (!err)
			node->xattrs = copy->p;
	}
	posix_acl_release(acl);
	return err;
}
