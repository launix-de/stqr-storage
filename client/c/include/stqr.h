/* SPDX-License-Identifier: GPL-3.0-only */
#ifndef STQR_H
#define STQR_H
#ifdef __KERNEL__
#include <linux/types.h>
#include <linux/stddef.h>
typedef u8 stqr_u8;
typedef u16 stqr_u16;
typedef u32 stqr_u32;
typedef u64 stqr_u64;
#else
#include <stddef.h>
#include <stdint.h>
typedef uint8_t stqr_u8;
typedef uint16_t stqr_u16;
typedef uint32_t stqr_u32;
typedef uint64_t stqr_u64;
#endif
#ifdef __cplusplus
extern "C" {
#endif
#define STQR_BUFFER_LIMIT (16U * 1024U * 1024U)
typedef struct { stqr_u8 bytes[16]; } stqr_id;
typedef struct { stqr_u8 bytes[32]; } stqr_object_id;
typedef struct stqr_client stqr_client;
typedef struct { stqr_id subscription; stqr_u64 cursor; } stqr_proof;
typedef struct {
    stqr_id request_id;
    stqr_u64 length;
    int has_length, absent;
 stqr_u64 compare_offset;
 const void *compare; size_t compare_size;
 int has_compare;
    int accepted; /* visible ACK; explicit sync persists; unsupported peers reject */
} stqr_options;
typedef struct {
    stqr_u64 length;
 stqr_proof proof; /* local cache proof; not on wire */
    stqr_id runtime;
    stqr_u32 flags;
    stqr_u16 layout;
    stqr_u8 compression;
} stqr_info;
/* Return 0 or negative errno. status() preserves the last HTTP/STQR status.
 * Submission and poll framing must be serialized; pending operations overlap.
 * Close must not race framing; it cancels callbacks without a durability fence.
 * Owner redirects reuse bounded per-endpoint sessions, retaining subscriptions.
 * sync covers all sessions; pending_mark only observes RAM and cannot summarize
 * independent server incarnations. A full owner pool retains dirty sessions and
 * returns -ENOSPC until callers explicitly sync. Reconnect invalidates subscriptions.
 * Dial always takes URL, username, password and bucket. No global credentials.
 * URLs are http:// or ws://; encrypted transport is not currently supported.
 */
int stqr_dial(stqr_client **out, const char *url, const char *username,
              const char *password, stqr_id bucket, const char *format, unsigned timeout_ms);
/* Resolve a name or hexadecimal ID once at authenticated upgrade. name: forces
 * literal name lookup. Owner routing/reconnect retain the canonical ID. */
int stqr_dial_bucket(stqr_client **out,const char *url,const char *username,
                    const char *password,const char *bucket,const char *format,unsigned timeout_ms);
int stqr_bucket_id(const stqr_client *,stqr_id *out);
void stqr_close(stqr_client *client);
int stqr_reconnect(stqr_client *client);
/* Owner tickets contain no borrowed pointers. Begin/finish are serialized with
 * framing; wait owns a private connection and MUST run outside that lock.
 * finish never replaces a concurrently reopened owner or another live owner. */
typedef struct { stqr_id client; stqr_u64 owner; } stqr_request_owner;
typedef struct stqr_owner_reconnect stqr_owner_reconnect;
int stqr_prepare_owner(stqr_client *,stqr_object_id,stqr_request_owner *);
int stqr_current_owner(stqr_client *,stqr_request_owner *);
int stqr_completion_owner(const stqr_client *,stqr_request_owner *);
int stqr_failed_owner(const stqr_client *,stqr_request_owner *);
int stqr_owner_reconnect_begin(stqr_client *,const stqr_request_owner *,stqr_owner_reconnect **);
int stqr_owner_reconnect_wait(stqr_owner_reconnect *);
int stqr_owner_reconnect_finish(stqr_client *,stqr_owner_reconnect *);
void stqr_owner_reconnect_cancel(stqr_owner_reconnect *);

int stqr_status(const stqr_client *client);
/* Exclusive opaque-object bucket lease. Call on a fresh dedicated client before
 * accessing other owners. Retained owner sessions carry the lease token; close
 * releases it. Negotiated resumable leases reconnect with the same token;
 * legacy leases still return -ESTALE after loss of their owner session. */
int stqr_object_lease(stqr_client *, int readonly);
/* Explicit release without a persistence fence; failure retains the token. */
int stqr_object_lease_end(stqr_client *);
/* A failed, possibly sent mutation returns -EINPROGRESS. Reconnect and retry
 * with identical arguments and the same caller-owned request_id. No blind retry.
 */
int stqr_request_id(stqr_id *out);
int stqr_parse_id(const char *hex, stqr_id *out);
int stqr_parse_object_id(const char *hex, stqr_object_id *out);
void stqr_free(void *data);
/* Event-loop submissions share their existing owner connection. Submission
 * serializes framing only; stqr_poll dispatches any completed ID, in wire order
 * without waiting for earlier requests. The caller serializes submissions/poll;
 * callbacks must not reenter this client. Successful data ownership transfers
 * to the callback (stqr_free); info is borrowed only during callback execution.
 * Transport failure of a possibly sent write reports -EINPROGRESS. */
#define STQR_CAP_CONNECTION_SYNC 524288U
#define STQR_CAP_ACCEPTED_STREAMS (1U << 21)
#define STQR_CAP_ORDERED_MUTATION_PUSH (1U << 22)
#define STQR_CAP_RESTART_RECONCILIATION (1U << 23)
#define STQR_CAP_RESUMABLE_LEASE (1U << 24)
#define STQR_CAP_DIGEST_TRAILER (1U << 25)
#define STQR_CAP_ACCEPTED_REFERENCES 1048576U
/* Filesystem-only opt-in; defaults to durable references. Persists across
 * owner routing/reconnect; unsupported accepted-reference peers reject it. */
void stqr_set_accepted_references(stqr_client *, int enabled);
typedef void (*stqr_completion)(void *arg, int error, int status,
                                void *data, size_t length, const stqr_info *info);
/* Generic metadata operations on bucket objects. Outputs are assigned only
 * after a validated successful reply. LIST transfers ownership of page.entries
 * to the caller on success; free it with stqr_object_page_free.
 * The output storage must outlive completion; free a previous LIST page before
 * reusing its output with stqr_object_page_free. APPEND accepts at most 1 MiB
 * per submission; retries retain request_id. */
typedef struct { stqr_object_id id; stqr_info info; } stqr_object_entry;
typedef struct { stqr_object_entry *entries; size_t count; int more; stqr_object_id next; } stqr_object_page;
void stqr_object_page_free(stqr_object_page *);
int stqr_scan_objects_async(stqr_client *, const stqr_object_id *after, unsigned limit,
                            stqr_object_page *, stqr_completion, void *);
int stqr_bucket_access_async(stqr_client *, stqr_u32 *, stqr_completion, void *);
int stqr_append_async(stqr_client *, stqr_object_id, const void *, size_t,
                      const stqr_options *, stqr_u64 *start, stqr_completion, void *);
int stqr_trunc_async(stqr_client *, stqr_object_id, stqr_u64,
                     const stqr_options *, stqr_completion, void *);
int stqr_get_async(stqr_client *, stqr_object_id, stqr_completion, void *);
int stqr_get_range_async(stqr_client *, stqr_object_id, stqr_u64, stqr_u64,
                        stqr_completion, void *);
int stqr_stat_async(stqr_client *, stqr_object_id, stqr_completion, void *);
int stqr_cas_async(stqr_client *, stqr_object_id, unsigned, stqr_u64,
                  const void *, size_t, const void *, size_t,
                  const stqr_options *, stqr_completion, void *);
/* LOCAL transport identity, never an object version or a persistence proof.
 * Only compare using stqr_subscription_scope_matches under normal framing
 * serialization. These accessors perform no I/O. A match certifies transport
 * ordering only: the caller must still validate object, after-image and cache
 * coverage. Never persist a scope or use it after its binding is lost/retired.
 * Scoped CAS requires a nonzero request_id; output storage lives until callback.
 * Any submission/completion error or unsupported peer leaves output zero, while
 * ordinary CAS behavior remains unchanged. This does not request a sync. */
typedef struct { stqr_id client; stqr_u64 session; } stqr_transport_scope;
int stqr_subscription_scope_matches(stqr_client *, stqr_id subscription,
                                    const stqr_transport_scope *);
int stqr_subscription_ordered(stqr_client *, stqr_id subscription);
/* Future requests only: unresolved outcomes survive reconnect in bounded RAM.
 * This count includes current-state proofs still awaiting explicit Sync.
 * Existing legacy lost-state sessions cannot be reconstructed. */
unsigned stqr_uncertain_pending(const stqr_client *);
/* After SAME owner/cluster, DIFFERENT process incarnation and validated resumed
 * write epoch, prove an unknown whole-object CAS/full PUT's CURRENT desired image via an
 * ordinary desired->desired CAS. No historical success or durability is
 * fabricated. Its actual through-generations require explicit Sync to retire.
 * Same-process loss, changed state and unsupported operations remain errors. */
int stqr_reconcile_cas_async(stqr_client *,stqr_id original,stqr_completion,void *);
int stqr_cas_scoped_async(stqr_client *, stqr_object_id, unsigned, stqr_u64,
                         const void *, size_t, const void *, size_t,
                         const stqr_options *, stqr_transport_scope *,
                         stqr_completion, void *);
/* No individual success reply: explicit sync confirms these enqueued writes.
 * Errors (including redirects which cannot be completed) survive until sync.
 * Payload is copied/framed before submission returns; maximum one MiB. */
int stqr_put_async(stqr_client *, stqr_object_id, const void *, size_t,
                   const stqr_options *);
int stqr_put_result_async(stqr_client *, stqr_object_id, const void *, size_t, const stqr_options *, stqr_completion, void *);
int stqr_put_range_result_async(stqr_client *, stqr_object_id, stqr_u64, const void *, size_t, const stqr_options *, stqr_completion, void *);
int stqr_put_range_async(stqr_client *, stqr_object_id, stqr_u64,
                         const void *, size_t, const stqr_options *);
int stqr_object_reference_async(stqr_client *, stqr_object_id, stqr_id token, unsigned action, stqr_completion, void *);
int stqr_delete_async(stqr_client *, stqr_object_id, const stqr_options *, stqr_completion, void *);
int stqr_unsubscribe_async(stqr_client *, stqr_id subscription, stqr_completion, void *);
int stqr_subscribe_async(stqr_client *, stqr_object_id, stqr_id subscription,
                         stqr_u64 *cursor, stqr_completion, void *);
int stqr_invalidate_async(stqr_client *, stqr_object_id, stqr_id subscription,
                          int ranged, stqr_u64 offset, stqr_u64 length,
                          const stqr_u64 *resume, stqr_u64 *cursor,
                          stqr_completion, void *);
/* Captures preceding logical result completions, including redirects, before
 * explicitly fencing their owners. Later submissions do not extend that join. */
int stqr_connection_sync_async(stqr_client *, stqr_completion, void *);
unsigned stqr_async_pending(const stqr_client *);
/* A readiness notification never processes replies and must not sleep. Kernel
 * ports use socket data-ready; userspace event loops may simply call stqr_poll.
 * Removing the handler before close/reconnect is serialized with that call. */
void stqr_set_readable_handler(stqr_client *, void (*)(void *), void *);
int stqr_get(stqr_client *, stqr_object_id, void **data, size_t *length, stqr_info *);
int stqr_get_range(stqr_client *, stqr_object_id, stqr_u64 offset,
                   stqr_u64 length, void **data, size_t *actual, stqr_info *);
int stqr_stat(stqr_client *, stqr_object_id, stqr_info *);
/* Advisory cluster capacity for this bucket. Unlimited buckets report eligible
 * free cluster storage; finite quotas cap free space. No space is reserved. */
typedef struct {
    stqr_u64 used, total, free, available, quota;
    int quota_limited;
} stqr_space;
int stqr_bucket_space(stqr_client *, stqr_space *);
/* Advisory capacity over the existing owner session, without blocking other
 * requests. `out` remains owned by the caller until its completion callback;
 * it is written only for a validated successful reply. No data/info payload
 * is transferred to the callback. Submission itself never receives replies. */
int stqr_bucket_space_async(stqr_client *, stqr_space *out, stqr_completion, void *);
int stqr_put(stqr_client *, stqr_object_id, const void *, size_t,
             const stqr_options *, stqr_info *);
int stqr_put_range(stqr_client *, stqr_object_id, stqr_u64, const void *, size_t,
                   const stqr_options *, stqr_info *);
int stqr_append(stqr_client *, stqr_object_id, const void *, size_t,
                const stqr_options *, stqr_info *, stqr_u64 *start);
int stqr_trunc(stqr_client *, stqr_object_id, stqr_u64,
               const stqr_options *, stqr_info *);
int stqr_delete(stqr_client *, stqr_object_id, const stqr_options *);
/* scope: 0 compares equal-sized byte ranges; 1 replaces the whole object.
 * Object replacement compares all old bytes, or uses absent=1. CAS <= 1 MiB.
 */
int stqr_cas(stqr_client *, stqr_object_id, unsigned scope, stqr_u64 offset,
             const void *expected, size_t expected_len,
             const void *replacement, size_t replacement_len,
             const stqr_options *, stqr_info *);
/* Bucket-local references are durable by default. With the explicit filesystem
 * accepted-reference mode, completion confirms visibility; stqr_sync is the
 * persistence boundary, including intents and dependency pins. Unsupported
 * accepted-reference peers reject instead of silently making ordinary ops durable.
 * Generate a nonzero token with
 * stqr_request_id and preserve it through retries, reconnect and restart.
 * All four coordination actions need READ. Claims do not grant WRITE/DELETE;
 * subsequent object operations retain their own permission checks. Busy is -EBUSY.
 * Pins may name absent objects and survive connection close; abandoned pins
 * require exclusive offline collection, never an expiry-based unsafe reclaim.
 */
int stqr_object_pin(stqr_client *, stqr_object_id, stqr_id token);
int stqr_object_unpin(stqr_client *, stqr_object_id, stqr_id token);
int stqr_object_claim(stqr_client *, stqr_object_id, stqr_id token);
int stqr_object_release_claim(stqr_client *, stqr_object_id, stqr_id token);
/* Persistent dependency pins are distinct from open-handle pins. Offline
 * filesystem recovery must preserve their target graphs, including snapshots. */
int stqr_object_pin_dependency(stqr_client *, stqr_object_id, stqr_id token);
int stqr_object_unpin_dependency(stqr_client *, stqr_object_id, stqr_id token);
#define STQR_CAP_DURABILITY 8192U
#define STQR_CAP_OBJECT_REFERENCES 262144U
typedef struct { stqr_id boot; stqr_u64 sequence; } stqr_commit_mark;
/* Mark observation includes reads and subscription updates, preserving causal
 * dependencies. Close is not a durability barrier. Marks survive reconnect;
 * loss of an unconfirmed server incarnation makes sync return -ESTALE.
 * pending_mark never sends requests; it returns -EOPNOTSUPP when multiple server
 * incarnations have pending marks. Use fence_capture or sync for that case. */
int stqr_pending_mark(stqr_client *, stqr_commit_mark *);
int stqr_sync_through(stqr_client *, const stqr_commit_mark *, stqr_commit_mark *);
int stqr_sync(stqr_client *);
/* Split barrier: capture/apply while serializing the original client; wait uses
 * independent control sockets and may run concurrently with that client's I/O.
 * A fence may be reused after wait/apply; do not capture/close while it waits.
 * Successful confirmations never erase later, still-unconfirmed writes.
 * This confirms storage writes; it does not create versions or transactions. */
typedef struct stqr_fence stqr_fence;
int stqr_fence_capture(stqr_client *, stqr_fence **);
/* Combine captures from multiple serialized clients. Same-owner marks are
 * merged to their maximum. After capture, distinct targets may wait in parallel.
 * Only call apply/close/reset after every target has completed. */
int stqr_fence_reset(stqr_fence **);
int stqr_fence_add(stqr_client *, stqr_fence *);
unsigned stqr_fence_count(const stqr_fence *);
int stqr_fence_wait_one(stqr_fence *, unsigned target);
int stqr_fence_wait(stqr_fence *);
void stqr_fence_apply(stqr_client *, const stqr_fence *);
void stqr_fence_close(stqr_fence *);

/* Propagate a real successful SYNC response across connections to this bucket. */
void stqr_note_durable(stqr_client *, const stqr_commit_mark *);
/* Subscriptions use the same wire protocol as the Go SDK. Calls, polling and
 * callbacks are serialized by the caller. Callback data is borrowed until return;
 * callbacks must not call this connection. NULL update means connection loss.
 * There is no background userspace thread; poll from your event loop (or use a
 * dedicated connection). Unsubscribe is a barrier. Resume returns a fresh snapshot.
 */
#define STQR_CAP_SUBSCRIPTIONS 512U
#define STQR_UPDATE_REPLACE 0
#define STQR_UPDATE_DELETE 4
#define STQR_UPDATE_RESYNC 5
#define STQR_UPDATE_INVALIDATED 6
typedef struct {
    stqr_id subscription;
    stqr_u64 cursor, offset, length;
    stqr_u32 part, parts;
    unsigned change;
    const void *data;
    size_t size;
} stqr_update;
typedef void (*stqr_update_handler)(void *, const stqr_update *);
void stqr_set_update_handler(stqr_client *, stqr_update_handler, void *);
stqr_u64 stqr_capabilities(const stqr_client *);
int stqr_subscribe(stqr_client *, stqr_object_id, stqr_id subscription,
                   int ranged, stqr_u64 offset, stqr_u64 length,
                   const stqr_u64 *resume, void **data, size_t *actual,
                   stqr_info *, stqr_u64 *cursor);
/* Return the same initial whole-object or ranged snapshot as SUBSCRIBE, then
 * retire the listener with one payload-free INVALIDATED update. */
int stqr_invalidate(stqr_client *, stqr_object_id, stqr_id subscription,
                    int ranged, stqr_u64 offset, stqr_u64 length,
                    const stqr_u64 *resume, void **data, size_t *actual,
                    stqr_info *, stqr_u64 *cursor);
int stqr_unsubscribe(stqr_client *, stqr_id subscription);
/* Retire a unique, never-reused subscription ID without a reply barrier.
 * Only the existing owner socket is used. The caller must ignore late pushes
 * for that ID; no response callback/request is retained. A definite local
 * pre-submit error leaves its existing binding queued for normal poll/request
 * progress; fresh SUBSCRIBE drains retirement first. A partial/unknown send
 * still disconnects the owner and invalidates coverage. Close drops remaining
 * session subscriptions; neither retirement nor close initiates Sync.
 * Use stqr_unsubscribe[_async] instead when a confirmed barrier is required. */
int stqr_unsubscribe_discard(stqr_client *, stqr_id subscription);
/* 0: no event before timeout, 1: event(s) processed, negative errno on loss.
 * WebSocket Ping/Pong frames count as progress even without a result callback;
 * an event-driven reader must keep draining until this returns zero.
 * Once a frame starts, the normal socket timeout applies to its remainder.
 */
int stqr_poll(stqr_client *, unsigned timeout_ms);
#ifdef __cplusplus
}
#endif
#endif
