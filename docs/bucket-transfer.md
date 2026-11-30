# Object transfer and format archives

STQR transfers opaque object IDs and contents. The server does not interpret
filesystem, blockdevice or other client formats. Use filesystem tar / blockdevice
raw operations in `stqr-fuse` for portable format conversion; see
[`cmd/stqr-fuse/README.md`](../cmd/stqr-fuse/README.md).

## Dashboard object transfer

Choose **Übertragen** in a bucket row and enter the destination server URI,
username, password and bucket name or ID. **Ziel-Bucket neu anlegen** explicitly
creates a fresh bucket in the destination's standard placement group. An ordinary
user needs prefix-bucket permission and must use `username-…`. Without that
option the named destination must already exist.

The source and target must be disconnected from other bucket clients. Existing
exclusive object leases prevent concurrent mutation and target visibility during
transfer. The destination must be empty. This initial implementation deliberately
rejects a busy source instead of promising a snapshot of a changing namespace.

The coordinator pages object IDs; every source node inventories its participating
volumes concurrently with B-tree cursors. These are explicit administrative scans,
not background balancing work. COW ancestors, tombstones and replica inventories
are merged by object ID before logical COW resolution. A replica is not another
logical object. Only the resolved provider uploads its payload, using the normal
Go SDK directly to destination placement owners. Payload never travels through
the coordinating node unless that node itself supplies the object.

Memory is bounded by inventory pages and concurrent uploads, not object count.
Normal format objects use one buffer of at most 1 MiB. Larger native objects use
an existing SDK upload interface; native object size remains unrestricted. Object
IDs and bytes are preserved; target placement, replication, compression and quotas
are determined by the destination. The bucket-local object-reference coordination
root is excluded: source clients' PINs/leases must not become foreign holders in
the destination.

All uploads request accepted writes. There is **no explicit per-object Sync**.
After all uploads finish, each worker explicitly syncs its own SDK connections,
including every touched destination owner. Any failed durability ACK fails the
job. Only then are workers closed and lease-release acknowledgements collected.
Underlying replicated storage still follows its existing publication guarantees;
this feature does not redefine those protocols.

This is object transfer, not an atomic transaction across clusters or an
application-level multi-bucket snapshot. Client-format references to other buckets
are copied unchanged; related buckets need a coordinated format-aware export or
separate transfer. Transfer requires source topology/placement to remain stable;
a conflicting change returns failure rather than manufacturing missing objects.

A failed or cancelled job can leave a partial destination. It is never labelled
successful. Inspect or explicitly clear that destination before retrying.

Remote credentials and active worker state exist only in RAM. Credential-free
administrative receipts persist the original request identity and result. Reusing
a job ID returns its recorded state, including after coordinator restart; it never
automatically starts another transfer against a potentially changed source.
A restart turns an interrupted receipt into failed/partial, not success. Normal
lease recovery handles orphaned owners. Joined workers periodically probe only
their cached target-session authorization with PING and discard credentials after
owner/lease loss; they do not scan objects or declare a cluster member lost.
Passwords and lease tokens never belong in receipts, account configuration or logs.

## Binary administration messages

The existing STQR request envelope, authentication and LE/LEB128 codec apply.
Only authenticated administrators on unbound control connections may initiate,
inspect or cancel transfers. Bucket-bound object connections cannot administer
transfers. Job IDs are 128-bit request IDs.

| Opcode | Request body | Response body |
|---|---|---|
| `0x2043 BUCKET_TRANSFER_START` | `u16(1), source BucketID, endpoint Text, username Text, password Text, destination selector Text, create Bool` | `202`, JSON `Text` containing job status |
| `0x2044 BUCKET_TRANSFER_STATUS` | `job ID` | `200`, job status JSON `Text` |
| `0x2045 BUCKET_TRANSFER_CANCEL` | `job ID` | `200`, current job status JSON `Text`; cancellation is asynchronous |

Status contains `id`, `source`, destination selector/endpoint/canonical ID, `state` (`running`, `fulfilled`, `failed`),
`objects`, `bytes`, and an optional credential-free `error`. Counts are accepted
progress until `fulfilled` confirms all final durability barriers. Integer fields
must be decoded without losing u64 precision in JavaScript.

Peer opcodes `0x10b1..0x10b5` are optional, explicitly negotiated revision-1
operations. Only admitted authenticated cluster peers can call them:

- `OPEN`: `u16(1), job ID, source BucketID, source lease ID, endpoint Text,
  username Text, password Text, destination BucketID, format Text, target lease ID`.
- `INVENTORY`: `job ID, has-after Bool, [after ObjectID], limit u32(1..256)`;
  reply `more Bool, count V, ObjectID[count]` in ascending order.
- `COPY`: `job ID, ObjectID`; reply `copied logical bytes u64`.
- `SYNC`: `job ID`; empty successful reply only after SDK Sync.
- `CLOSE`: `job ID`; idempotent empty reply. A durable, credential-free closed marker prevents
  delayed asynchronous OPEN from recreating a cancelled worker; closed workers
  are removed from the RAM registry.

The public client SDK exposes `ObjectLeaseToken`, `DialObjectLease` and
`EndObjectLease` for coordinated authenticated sessions. Joined sessions cannot
release the owner's lease. Keep the owner alive until all joined sessions have
finished and synced; explicitly observe lease release for administrative results.
