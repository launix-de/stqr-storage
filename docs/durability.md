# Accepted writes and explicit durability barriers

Ordinary native mutation success promises visibility. Call `Sync` before
relying on persistence. The Go client selects accepted writes automatically
when the peer negotiated the required capabilities. Setting `Accepted`
explicitly also rules out fallback to the legacy synchronous operation.

```go
info, err := conn.Put(ctx, objectID, payload, client.PutOptions{
    RequestID: client.NewRequestID(), Accepted: true,
})
if err != nil { return err }
// Other clients may already read this version. Make its observed causal prefix
// durable according to the bucket's storage tier before promising persistence:
return conn.Sync(ctx)
```

Accepted writes never request a fence because an upload is large, another owner
was contacted, or the connection is being closed. Streamed accepted uploads use
HELLO capability `CapabilityAcceptedStreams` (`1 << 21`) and preserve the normal
chunk framing. A peer without the requested accepted capability returns an
explicit compatibility error; the SDK never silently sends a durable native
write instead. Legacy callers that select the native durable API retain that
separately documented wire contract.

## Protocol

`CommitMark = boot:ID,sequence:u64` (24 bytes), scoped to the authenticated bucket
and the issuing node incarnation. Sequence zero is invalid. The node identity
and endpoint are learned from that connection, not embedded credentials.

| Code | Message | Body/result |
| --- | --- | --- |
| `0x0118` | OBJECT_ACCEPTED / request | `ObjectRef, opcode:u16, remaining_native_body`; PUT/PUT_RANGE/APPEND/TRUNC/DELETE/CAS; streamed payloads require capability `1 << 21`. Result is the original mutation result. |
| `0x0119` | BUCKET_SYNC / request | `bucket:ID,mark:CommitMark` → confirmed `CommitMark` |
| `0x011a` | DURABILITY_NOTICE / server push | `CommitMark`, sent before a subscription update which can expose accepted state |

ObjectRef is unchanged (80 bytes). The wrapper preserves the original request ID,
preconditions and CAS scope. Accepted streams use the same
wrapper around their mode-2 header and carry the body as described in [client operations](client-api.md#streaming-object-bodies). New requests require a bucket-bound WebSocket which negotiated the
capability. Response header TLV `48` carries an unconfirmed CommitMark on relevant
successful reads, snapshots and mutations; old decoders can skip this optional TLV.

`BUCKET_SYNC` confirms the requested mark. The server selects the local and
replica generations through that mark and starts independent checkpoints
concurrently. A physical flush may persist more bytes. A later write cannot
add a new prerequisite to the pending reply. RAM retains its volatile lifetime.

The issuing node checks the mark domain. A verified same-OS writeback proof
can restore it after a process restart. Missing or obsolete proof returns
`410` for the old mark. Each replica proof also identifies its disk and boot.
An unreachable replica cannot confirm persistence. A failed storage barrier
that requires recovery returns a terminal error to every affected waiter.

## Recovering a lost guarded write on a live mount

A bucket WebSocket can negotiate HELLO bits 23 (process identity) and 29
(connection drain). The first HELLO uses the ordinary body. Response header
51 contains two 16-byte IDs, the current socket and the drained predecessor
(zero on initial connection). On reconnect to a supporting server the caller
may append the previous socket ID after the HELLO client name. The owner
returns 503 while that socket or its request workers are still active.
Only the same node, cluster, process and write epoch can attest to the
drain of a previously observed socket. After a process restart the existing
write-epoch recovery checks still apply.

KSTQR waits through transient transport failures. For a guarded REDO edit
it can then retry the original whole-object CAS with the same request ID
and bytes. If the expected image no longer matches, the client can establish
the desired state with a CAS comparing and replacing the complete desired
image. A different current image fails that comparison. This never repeats
the filesystem append. The drain alone makes no claim about execution or
persistence. An explicit fsync must still fence the accepted result.
An unresolved operation cannot be confirmed by opening a new socket.

## Concurrent connection fences (capability 524288)

`CONNECTION_SYNC` (`0x0122`, Request, empty body) returns `boot:ID,receive_cut:u64`.
The receiver captures prior admitted work before scheduling its goroutines.
Each storage message runs independently; replies may arrive out of order and are
matched by request ID. Later messages cannot indefinitely extend a fence.
There is one WebSocket writer and bounded framing buffers, not a storage worker
pool. Per-upload chunk dependencies still protect offset/hash validation.

Negotiated `OBJECT_ACCEPTED` FireAndForget writes have no success reply. Errors
retain their opcode/ID and ordinary error/redirect envelope, and precede any
covering fence reply. A fence checkpoints successful preceding work even when
another preceding write failed, then reports that failure. A failed checkpoint
never produces a success ACK. Disconnect before an ACK leaves an unknown outcome.

At admission the connection captures completed local and replica dependencies
and remembers the preceding jobs still in flight. Those jobs contribute their
final dependencies when they complete. The cut includes observed local read
and subscription dependencies. A durable local generation needs no further flush. Bucket/volume switches never flush merely because the destination changed. Closing a
client/socket does not request Sync: its tracking is discarded. Applications may
omit Sync entirely. Necessary bounded-buffer checkpoints or clean volume
shutdown can still persist data without promising a client acknowledgement.

The client connects directly to placement owners and fences used owner sockets
concurrently. Each owner requests proof only from participating replicas. Existing
bucket-bound authentication remains unchanged. For old peers the SDK retains
legacy marks and conservative ordering.

## Causal references and multiple owners

Object IDs remain stable; the server does not interpret client formats. A format
must join independent payload/index writes, then join the visibility/results of prerequisites before publishing dependent
references or retiring recovery intent. Ordinary filesystem operations do not
request physical checkpoints.
There is no multi-object transaction. Overlapping block-device stripes retain
their necessary causal order; independent stripes pipeline on one owner socket.
Go exposes enqueue-only PutAsync/PutRangeAsync alongside result-returning methods.
The C client exposes completion callbacks and a request-ID demultiplexer; kernel
folio/writeback/async kiocb operations use event-driven completion, without holding
the WebSocket framing lock over network/storage waits.

## Storage implementation and bounds

Accepted mutations use a page overlay: at most 4 MiB of retained pages per volume
and a bounded per-operation staging overlay. A group temporarily reserves an
8 MiB contiguous WAL region, excluded from allocation and free in both its durable
and volatile allocator views. Fragmentation/space/budget limitations fall back to
the stronger native path. Existing volume formats and durable WAL anchors are used.

A checkpoint stages pages which were wholly free in the **durable** allocator
view directly, writes/syncs a complete redo image for shared or occupied pages,
syncs the commit anchor, applies redo, and publishes/syncs the superblock. Pages
freed/reused only in the volatile view must still use redo. The final group is
therefore recovered as the old checkpoint or the complete new group. Backend
write/flush ambiguity fences the volume rather than acknowledging it.

The server never periodically flushes accepted mutations. Its background cleanup
only checks RAM durability generations and forgets references already confirmed
by an explicit fence, a durable mutation, or a necessary bounded-buffer checkpoint.
Busy volumes are skipped without waiting for their locks. Clean volume close
submits accepted state to ordinary OS writeback without requesting Sync; this
makes no new durability promise. Confirmed generation references are pruned, allowing
closed/replaced volumes to be collected. A Go client retains at most 1,024 pending
issuer receipts; exceeding that budget fails subsequent barriers rather than
silently forgetting an unconfirmed dependency. C clients retain fixed-size marks.

## Ordinary native writeback on close

Persistent volumes retain their confirmed canonical checkpoint while Close
submits an optional authenticated accepted cut through positioned writes. Open
can restore that cut after verifying its canonical base, metadata, newly written
payload and maintained accounting snapshot. A missing, invalid, incomplete or
stale optional cut is a cache miss: Open uses the confirmed canonical state.
Confirmed checkpoint corruption retains the existing strict recovery behavior.
RAM and RAM-cache volumes keep their volatile contract.

No Sync is issued by this path, and a complete native writeback fact is not a
persistence receipt. OS writeback can be reordered or lost on a power failure;
clients still need an explicit barrier for confirmed durability. No external
restart image, required startup descriptor or new volume-format version is
introduced. Reusing a node's old receipt domain requires an independent exact-cut
reconciliation proof; this native mechanism alone does not provide it.

An authenticated quota-only accounting cache can keep exact bucket totals ready
while missing per-range proofs remain explicitly unknown. Normal startup does
not turn that state into a full object census. An explicit accounting bootstrap
may rebuild the missing proofs; operations requiring them still fail closed.

Accepted mutation and accounting-scope admission reserve space for the optional
witness before publication. Capacity rejection leaves the previously accepted
state intact. Callers must reject a failed Close before using its returned cut, even if its
Complete field is set after successful submission. Failure must not trigger a
hidden fence or make optional data a prerequisite for opening canonical storage.

## Filesystem and S3 behavior

- Kernel, FUSE and Windows ordinary write completion may acknowledge bytes
  buffered **only on the client**. This is separate from a server **accepted**
  result (visible but not yet durable), and from an explicit **durable** fence.
  Raw filesystem/object client APIs retain their existing contracts.
- FUSE and Windows coalesce adjacent exact byte ranges in a mount-wide buffer
  with at most 1 MiB of payload. Reads, append, metadata changes, ordinary close
  and FUSE/native FLUSH publish those bytes through accepted object operations;
  they do not request persistence. Getattr can show locally buffered EOF and
  timestamps. Windows also publishes in the background. Explicit Fsync/Sync and
  FUSE synchronous-open writes publish first, then request a real barrier.
  The Windows CLI retains its explicit final connection Sync after draining
  client buffers on shutdown. `--fsck` continues to use durable mutations.
- The kernel client buffers ordinary writes and mmap stores in Linux folios,
  publishes them in batches and confirms its connection marks for `fsync`,
  `msync(MS_SYNC)`, O_SYNC/O_DSYNC and the waiting phase of `syncfs`/`sync`.
  O_APPEND keeps immediate remote atomic accepted transactions. Final close
  publishes pending pages before releasing the open reference; clean unmount
  also attempts a checkpoint. Writeback errors retain dirty pages for retry.
- Loss invalidates cached snapshots/pages. An accepted version may roll back to
  a lower durable version after restart, so authoritative inode refreshes must
  permit that decrease instead of retaining a vanished volatile size forever.
- Native S3 uses accepted object mutations, then the S3 adapter explicitly calls
  `Client.Sync` before a successful PUT, DELETE, ACL or multipart publication ACK.
  Nested multipart writes share one outer fence. A successful retry fences even
  an already-visible completion receipt, since the earlier fence may have failed.
  Sync failure prevents the S3 success ACK. Custom non-native stores without Sync
  retain their historical durable-operation contract; they are not asked for
  accepted acknowledgements.

See the tests in `volume/deferred_test.go` (power cuts including reused live
pages), `server/durability_test.go` (barriers, subscriptions and cross-owner
ordering), C integration tests and isolated kernel/FUSE tests.

Quota ownership accounting is cached independently of global metadata revisions.
Account edits, operation receipts and unchanged range-map envelopes do not
reconstruct volume ownership. Adding an empty bucket installs its new ownership
predicate without scanning existing records. A changed bucket with retained
objects, tombstones or retry receipts still triggers a recount; recovery-origin
and volume-cohort changes conservatively recount too. All predicate/cache changes
remain under the volume lock and do not change the on-disk format or ACK contract.

The [write-fence implementation](write-fences.md) separates readable publication
from durable acknowledgement and permits later bounded writes during physical
checkpoint I/O without holding the volume metadata lock.

## Filesystem adapters: explicit sync only

After local buffering, native filesystem adapters use accepted results for ordinary data, inode,
directory, recovery-intent, decision, deletion and reference changes. Ownership
reads must be fresh; that does not require durable mutation ACKs. Independent
object requests overlap, while actual CAS results and same-object visibility
keep their causal order. There are no automatic publication-phase fences.

Only explicit fsync/fdatasync/msync(MS_SYNC), O_SYNC/O_DSYNC, filesystem sync and
block FLUSH/FUA request persistence. Ordinary file close publishes pending
client data without a fence; the Windows CLI additionally retains its explicit
shutdown barrier. Raw connection close discards tracking without a fence. Necessary bounded-buffer checkpoints may still cause backend
Sync calls; those are distinct from a filesystem requesting durability.

CapabilityAcceptedReferences (1<<20) permits an optional trailing accepted Bool
on ObjectReference. Legacy/default reference requests remain durable; offline
maintenance does not accept the weaker mode. Accepted replies retain receipt
header48 and the exact local volume dependency until an explicit owner fence.

S3 PUT and multipart acknowledgements stay durable through an explicit adapter
fence, including caller-supplied publication options. Filesystem adapters scope
acceptance to their own calls; they do not change the same raw Client's legacy
native API. Ordinary filesystem references require negotiated accepted-reference
support; unsupported peers are rejected rather than silently forcing persistence.

## Reproducing durability and restart failures

Run from the repository root with loopback networking and permission to launch
the server test binary as a child process.

```sh
go test -count=1 -v -timeout 4m ./volume ./server -run 'Test(CheckpointPowerCuts|RangeHome|DefaultPutWaitsOnlyAtSync|ConnectionFenceExcludesLaterPeer|BucketSyncUsesRequestedDependencies|BucketCheckpointIndependentVolumesStartTogether|StorageProcess|DaemonControlBootstrapAndAutomaticJoin|ReplicaVisibilityBeforeSync|NodeWritebackEpochTwoRestartsAndExplicitSync)'
```

- The power-cut matrix interrupts each physical write and flush in turn. It
  checks both write-through and volatile devices, short counts and explicit
  errors. A second handle sees whole values. Recovery must select a complete
  generation, keep the confirmed neighbour readable and allow a healthy update.
- The range tests compare physical addresses and contents after reopening.
  They cover the 1 MiB boundary, replica abort and commit, and a local streamed
  overwrite after reserving redo and protecting all spare allocation space.
- The fence tests hold back physical I/O, issue GET and PUT on the same socket,
  fail a shared barrier and verify an independent recovery image. They also
  exercise older marks, delayed work and unavailable replicas.
- The process fixture seeds two disposable node directories, cold-starts both
  servers in separate processes, checks placement and performs a synced KV
  round trip. It kills and reaps each child before reopening its files. The
  invalid-config case checks cleanup. The daemon handoff case discards an
  APPEND reply and reuses the request ID across reconnect and relocation.

For a failure, retain the subtest name and sanitized test output, including
the operation or cut, expected result and observed generation, offset or
status. Use `-run` to isolate the failing case. The tests own their memory
images, temporary files, listeners and subprocesses. No production config
or external node is required.
