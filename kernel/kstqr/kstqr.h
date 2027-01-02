/* SPDX-License-Identifier: GPL-3.0-only */
#ifndef KSTQR_H
#define KSTQR_H
#include "stqr.h"
#include <linux/fs.h>
#include <linux/hashtable.h>
#include <linux/list.h>
#include <linux/mutex.h>
#include <linux/semaphore.h>
#include "writeback_retry.h"
#include <linux/spinlock.h>
#include <linux/workqueue.h>
#include "invalidation_queue.h"
int ks_transport_start(void);
void ks_transport_stop(void);
void ks_queue_fence_work(struct work_struct *);
#define KS_RPC_SLOTS 1
struct ks_fs;
bool ks_transport_retryable(stqr_client *, int);
int ks_reconnect_wait(struct ks_fs *, stqr_client *);
struct ks_cache;
struct ks_overlay_state;
struct ks_rpc {
    struct ks_fs *fs;
	struct mutex lock;
	stqr_client *client;
	struct work_struct receive, reconnect;
    stqr_request_owner reconnect_owner;
    struct ks_owner_dial *dials; /* one per owner, protected by lock */
    bool reconnect_scheduled, reconnect_stopping; /* rpc.lock */
	bool receive_started;
	u64 reconnect_epoch; /* Protected by lock; coalesces concurrent recovery. */
};
void ks_rpc_start(struct ks_rpc *, struct ks_fs *);
void ks_rpc_stop(struct ks_rpc *);
int ks_rpc_retry(struct ks_fs *, struct ks_rpc *, u64, int);

#define KS_DIR_LIMIT (16U << 20)
struct ks_edit;
/* Runtime-only cache identities. These fields are never encoded in STFS/STOR. */
struct ks_cache_stamp {
	stqr_id subscription;
	u64 cursor;
};
struct ks_directory_proof {
	struct ks_cache_stamp root, lower;
	stqr_object_id lower_id;
	bool valid, has_lower;
	/* Attribute-only certification of this directory's exact STOM row. Name
	 * bindings still depend on the complete root proof above. */
	bool attrs_valid, row_present;
	u8 row_digest[32];
};
struct ks_node {
	const struct ks_directory_proof *directory_proof;
	stqr_object_id identity;
	bool mutable;
	u8 digest[32], head_digest[32], guard_digest[32], lower_digest[32];
	stqr_object_id lower_owner;
	stqr_object_id guard;
	const void *view;
	size_t view_size;
	bool view_legacy;
	struct ks_edit *edits;
	unsigned kind, mode, uid, gid, depth;
	u64 size, mtime, atime, ctime;
	bool lower;
	stqr_proof upper_absent;
	const u8 *write_path;
	size_t write_path_len;
	bool inherited;
	bool removed;
	u32 links;
	const u8 *xattrs;
	size_t xattrs_size;
	stqr_object_id root;
	const u8 *inline_data;
};
struct ks_snapshot {
	struct ks_directory_proof *directory_proof;
	stqr_object_id id;
	stqr_info info;
	struct ks_node node;
	void *raw;
	size_t raw_len;
	void *view;
	void *namespace_head;
	size_t namespace_head_len;
};
struct ks_entry {
	stqr_object_id id;
	char name[256];
	u8 kind;
};
struct ks_fs {
	struct semaphore wb_slots;
	struct semaphore close_slots;
	atomic_t close_pending;
	spinlock_t close_lock;
	struct list_head closing;
	struct delayed_work close_work;
	wait_queue_head_t close_wait;
	atomic64_t wb_pending, wb_deferred, wb_acked;
	spinlock_t wb_diag_lock;
	unsigned long wb_last_ino;
	u64 wb_last_offset;
	int wb_last_error;
	struct ks_fs *lower, *parent;
	struct mutex overlay_lock, overlay_cache_lock;
	struct ks_overlay_state *overlay_state;
	struct file *boot_lifetime;
	struct ks_rpc rpc[KS_RPC_SLOTS];
	struct mutex sync_lock;
	stqr_fence *fence;
	stqr_commit_mark durable;
	struct ks_cache *cache;
	struct workqueue_struct *read_queue, *write_queue, *close_queue, *writeback_queue;
	size_t cache_budget;
	bool cache_fixed, read_pressure;
	unsigned long pressure_check;
	struct super_block *sb;
	spinlock_t inode_lock;
	struct list_head inodes;
	struct list_head small_writes; /* open file groups, protected by inode_lock */
	struct work_struct invalidation_work;
	struct ks_invalidation_queue invalidations;
	u64 invalidation_generation;
	char *url;
	stqr_id bucket;
	bool readonly, failed, stopping, log_format;
	u32 log_permissions, log_uid, log_gid;
	struct delayed_work orphan_work;
	unsigned orphan_cursor;
	spinlock_t orphan_wait_lock;
	DECLARE_HASHTABLE(orphan_waiting, 6);
	atomic64_t cache_subscribes, cache_hits, cache_misses, rpc_gets, rpc_ranges, rpc_cas, read_windows;
	atomic64_t read_bytes, read_ns, read_queue_ns;
	atomic64_t writeback_batches, writeback_folios, writeback_bytes, writeback_errors,
	    writeback_ns;
	atomic64_t write_snapshot_ns, write_prepare_ns, write_publish_ns, write_retries;
};
struct ks_inode {
	/* Volatile continuous subscription coverage, never an on-disk version. */
	struct ks_cache_stamp data_stamp, page_stamp;
	struct ks_directory_proof directory_proof;
	struct mutex metadata_lock;
	struct mutex reference_lock;
	struct ks_file_reference *reference;
	spinlock_t writeback_lock;
	unsigned writeback_preparing;
	struct semaphore wb_slots;
	struct ks_writeback_retry wb_retry;
	struct list_head writeback_pending;
	struct list_head mount_list;
	u64 invalidated_generation;
	stqr_proof proof;
	stqr_proof upper_absent;
	bool invalidate, revalidate;
	stqr_object_id id;
	struct inode inode;
};
static inline struct ks_inode *KS_I(struct inode *i)
{
	return container_of(i, struct ks_inode, inode);
}
bool ks_cache_stamp(struct ks_fs *, stqr_object_id, const stqr_info *, struct ks_cache_stamp *);
bool ks_cache_stamp_bytes(struct ks_fs *, stqr_object_id, const stqr_info *,
                          const void *, size_t, struct ks_cache_stamp *);
bool ks_cache_stamp_current(struct ks_fs *, stqr_object_id, const struct ks_cache_stamp *);
int ks_checkpoint(struct ks_fs *);
int ks_cache_fence_add(struct ks_fs *, stqr_fence *);
void ks_cache_fence_apply(struct ks_fs *, const stqr_fence *);
int ks_plain_snapshot(struct ks_fs *, stqr_object_id, struct ks_snapshot *);
int ks_overlay_lookup(struct ks_fs *, stqr_object_id, const char *, stqr_object_id *,
		      struct ks_directory_proof *);
int ks_overlay_snapshot(struct ks_fs *, stqr_object_id, struct ks_snapshot *);
int ks_overlay_refresh_directory_attrs(struct ks_fs *, stqr_object_id,
	const struct ks_directory_proof *, struct ks_directory_proof *);
int ks_overlay_initialize(struct ks_fs *, const char *);
int ks_overlay_validate_policy(struct ks_fs *, const char *);
int ks_overlay_check_write(struct ks_fs *, stqr_object_id);
void ks_overlay_stop(struct ks_fs *);
int ks_overlay_newnode(struct ks_fs *, stqr_object_id, const char *, const struct ks_node *,
		       const char *, stqr_object_id *);
int ks_overlay_remove(struct ks_fs *, stqr_object_id, const char *, bool);
int ks_overlay_rename(struct ks_fs *, stqr_object_id, const char *, stqr_object_id, const char *,
		      unsigned);
int ks_overlay_copyup(struct ks_fs *, stqr_object_id);
int ks_overlay_setattr(struct ks_fs *, stqr_object_id, struct iattr *);
int ks_overlay_prepare_metadata(struct ks_fs *, stqr_object_id);
int ks_cache_mark(struct ks_fs *, stqr_commit_mark *);
void ks_cache_note_durable(struct ks_fs *, const stqr_commit_mark *);
struct ks_rpc *ks_rpc_lock(struct ks_fs *, stqr_object_id);
int ks_cache_start(struct ks_fs *, const char *, const char *, unsigned);
size_t ks_cache_bytes(struct ks_fs *);
void ks_cache_stop(struct ks_fs *);
void ks_cache_reconnected(struct ks_fs *);
int ks_cache_peek(struct ks_fs *, stqr_object_id, void **, size_t *, stqr_info *);
int ks_snapshot_cached(struct ks_fs *, stqr_object_id, struct ks_snapshot *);
int ks_cache_get(struct ks_fs *, stqr_object_id, void **, size_t *, stqr_info *);
bool ks_cache_proof(struct ks_fs *, stqr_object_id, stqr_proof *);
void ks_cache_forget(struct ks_fs *, stqr_object_id);
struct ks_notify_writer {
	struct list_head link;
	stqr_object_id id;
	struct ks_notice *notice;
};
bool ks_cache_cas_ordered(struct ks_fs *, stqr_object_id, struct ks_notify_writer *);
void ks_notify_complete(struct ks_fs *, struct ks_notify_writer *, bool,
			const void *, size_t, const void *, size_t);
u32 ks_notify_local_mask(stqr_object_id, const void *, size_t, const void *, size_t);
void ks_notify_stop(struct ks_fs *);
void ks_notify_change(struct ks_fs *, stqr_object_id, const void *, size_t,
		      struct ks_entry *, size_t, u32);
int ks_decode_cached(stqr_object_id, const void *, size_t, struct ks_node *);
bool ks_cache_cas_matches(struct ks_fs *, stqr_object_id, const void *, size_t,
                          const stqr_info *, const stqr_transport_scope *);
int ks_cache_directory_lookup(struct ks_fs *, const struct ks_node *, const char *, size_t, stqr_object_id *, bool *);
int ks_cache_directory_get(struct ks_fs *, const struct ks_node *, struct ks_entry **, size_t *);
void ks_cache_directory_put(struct ks_fs *, const struct ks_node *, const struct ks_entry *, size_t);
void ks_queue_invalidation(struct ks_fs *, const stqr_object_id *);
extern const stqr_object_id ks_root_id;
void ks_snapshot_free(struct ks_snapshot *s);
int ks_snapshot(struct ks_fs *, stqr_object_id, struct ks_snapshot *);
int ks_validate_open_cache(struct ks_fs *, stqr_object_id);
int ks_initialize(struct ks_fs *, u32 uid, u32 gid);
int ks_open_root(struct ks_fs *, u32, u32, const char *, struct ks_snapshot *);
int ks_read(struct ks_fs *, const struct ks_node *, void *, size_t, u64);
int ks_directory_lookup(struct ks_fs *, const struct ks_node *, const char *, size_t, stqr_object_id *, bool *);
int ks_directory(struct ks_fs *, const struct ks_node *, struct ks_entry **, size_t *);
int ks_create(struct ks_fs *, stqr_object_id, const char *, unsigned, u32, u32, bool,
	      stqr_object_id *);
struct posix_acl *ks_read_acl(struct ks_fs *, stqr_object_id, int);
int ks_write_acl(struct ks_fs *, stqr_object_id, int, struct posix_acl *, const umode_t *);
int ks_newnode(struct ks_fs *, stqr_object_id, const char *, unsigned, u32, u32, unsigned,
	       const char *, struct posix_acl *, struct posix_acl *, stqr_object_id *);
int ks_link(struct ks_fs *, stqr_object_id, const char *, stqr_object_id);
int ks_getxattr(struct ks_fs *, stqr_object_id, const char *, void *, size_t);
int ks_listxattr(struct ks_fs *, stqr_object_id, char *, size_t, bool);
int ks_setxattr(struct ks_fs *, stqr_object_id, const char *, const void *, size_t, int);
int ks_remove(struct ks_fs *, stqr_object_id, const char *, bool);
int ks_rename(struct ks_fs *, stqr_object_id, const char *, stqr_object_id, const char *, unsigned,
	      const stqr_object_id *, size_t, const stqr_object_id *, size_t);
#define KS_WRITEBACK_BYTES (8U << 20)
struct ks_append_result {
	struct ks_cache_stamp before;
	u8 after[32];
};
int ks_write(struct ks_fs *, stqr_object_id, u64 *, const void *const *, size_t, struct ks_append_result *);
int ks_bucket_space(struct ks_fs *, stqr_space *);
int ks_collect_orphans(struct ks_fs *, bool *);
void ks_schedule_orphans(struct ks_fs *);
void ks_orphan_released(struct ks_fs *, stqr_object_id);
void ks_orphan_mark_owned(struct ks_fs *, stqr_object_id);
void ks_orphan_mark_retained(struct ks_fs *, stqr_object_id);
bool ks_orphan_local_open(struct ks_fs *, stqr_object_id);
void ks_orphan_clear_waiting(struct ks_fs *);
int ks_setattr(struct ks_fs *, stqr_object_id, struct iattr *);
int ks_log_rpc(struct ks_fs *, unsigned, stqr_object_id, u64, void *, size_t,
	       stqr_options *, void *, stqr_info *);
#endif
