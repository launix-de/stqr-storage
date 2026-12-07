# Object lifetime and allocation reuse

This is the lifetime and regression contract for issue #32. PUT and CAS overwrite
an object; GET reads its current contents. The engine has no transaction API or
object-version history. Existing filesystem recovery intents coordinate
single-object operations in clients; ordinary reads need no permanent receipt.

## Implemented client inventory

| Client | Mutation and reclamation |
|---|---|
| Go object SDK | PUT, PUT_RANGE, range/whole-object CAS, APPEND, TRUNC and DELETE use supplied object IDs. Eligible replacement payload allocations are reused. |
| Go filesystem/FUSE | Mutable STFS inode/index/data objects retain their IDs. Retain/Release track local opens; the unlinking client deletes eligible payload after its last local close. Offline fsck handles crashed clients and unreachable objects. |
| Native C library | Native object operations retain the supplied OID. C is an object library, without its own filesystem/fsck. |
| Linux kernel filesystem | Same STFS/STIX and orphan metadata as Go. Open and mmap file lifetime are tracked locally; the unlinking mount retires eligible upper objects after its last close. Go provides offline fsck. |
| Linux kernel block devices | Deterministic stripe IDs; overwrite existing stripes, remove full discarded stripes and zero partial discards. No guest-filesystem collector or guest-snapshot implementation. |
| QEMU/NBD and Linux NBD helper | Deterministic stripe IDs and fixed descriptor ID. TRIM releases eligible stripes. The helper forwards NBD requests. |
| JavaScript native test fixture | Test-only STAT, GET, SCAN and ranged CAS on stable object IDs; no dashboard object/filesystem management or collector. |
| Windows/WinFsp | Shared Go filesystem and local Retain/Release. Close waits for in-flight handle operations. Alternate streams, security descriptors and native hardlink creation remain unsupported; see the Windows README. |

## Cooperative open and orphan lifetime

Multiple clients may mount the same filesystem bucket concurrently. The client
that unlinks a file owns its remaining payload and deletes it after its own last
local close. Other mounts have no guaranteed open-unlinked lifetime beyond that
close. They may close concurrently or earlier without affecting cleanup; this
timing is a caller responsibility, with no server or client check. No
distributed open-handle roster, acknowledgement, pin or retirement claim is
required. After a client crash, offline fsck reclaims unreachable payload.
Fsck runs only when every mount has stopped.

An overlay lower bucket stays read-only for every client while any upper
references it. This prevents a lower unlink from retiring data still named by
an upper. The rule is a deployment contract; the server does not track upper
mounts or enforce it with a lease.

Filesystem clients open a bucket with format `fs` and keep open-handle counts
and orphan ownership in their own RAM. Unlink removes the namespace entry;
no shared STOL update is required. Only the client that performed unlink may
collect that inode online. Its final local close deletes
the inode and eligible private payload objects; an already absent object
satisfies DELETE. Other failures keep local ownership for a later retry or
offline fsck. No server pin, claim, dependency or cross-request lock participates.

After a client crash, close all mounts and run CheckFilesystem or
CheckOverlayFilesystem offline. Fsck recovers reachable intents, validates and
marks the object graph, then sweeps unreachable objects. Filesystem repair
requires WRITE and collection requires READ/DELETE. A client without cleanup
permission leaves recoverable state intact.

When checking a lower bucket, pass every upper bucket that can reference it
explicitly. The CLI accepts one `--fsck-upper` per upper alongside
`--bucket LOWER --fsck`; the SDK accepts those bucket-pinned connections as
`CheckFilesystem(ctx, uppers...)`. All mounts of both lower and uppers must be
closed. Omitting a referencing upper can allow fsck to reclaim data it needs.

## Overlays, COW and snapshots

Lower overlay objects are not disposable upper blocks. Clients record external
lower inode dependencies in STLA filesystem metadata. Offline lower fsck must
preserve these dependency roots and their reachable children, even at zero links.
Older overlay metadata without anchors is not automatically migrated by a
background graph sweep. Keep its lower bucket intact until the upper has been
updated or checked with a client that understands its metadata.

Bucket cloning and COW are handled by the storage core. An upper fsck compacts
its own dependency ledger from reachable filesystem metadata. A lower fsck
receives every referencing upper explicitly; the server does not inspect the
filesystem graph or maintain dependency pins.

Online collection accepts only owner-derived upper-page identities. Legacy/shared
or unproven block identities are retained for offline graph analysis.
Symlink/FIFO/socket inode heads are also retained for offline collection because
kernel special-file handles bypass the ordinary open callback. Linux O_PATH
metadata/reopen semantics after unlink are outside the online lifetime guarantee;
normal data descriptors, directories and mmap references are covered.

## Retry state and physical cleanup

Local ordinary non-APPEND writes do not retain permanent result receipts.
Replicated writes retain recovery records until all copies publish, then retire
settled non-APPEND records. The S3 frontend retains its durability behavior.

APPEND retains request-ID deduplication and its original returned offset, including
when the reply was lost. Reuse the same ID when retrying that operation. These
records last until explicit exclusive offline metadata reclamation ends all old
operation lifetimes; there is no timer that silently removes them.

Eligible local DELETE markers are retired after publication when no clone, lost
range or overlapping handoff needs them. Clone deletion masks and lost-range
markers remain until their owning protection ends. Existing WAL, per-object
atomicity and replication publication still apply.

## Physical allocation and evidence

Volume tests inspect actual dataSpan.Location and capacity after every equal-size
PUT, ranged CAS and whole-object CAS. The near-capacity fixture keeps a 900 KiB
filler on a 1 MiB volume, with less than 128 KiB free, updates an 8192-byte target
100 times and reopens every 25 operations. Fault injection verifies old-or-new
recovery, acknowledged data, retries and stable addresses. Existing coverage also
checks growing/shorter RAW writes, compression, COW and replica publication.

A changed codec, encoded-size growth, shared allocation, relocation or compaction
can require new ranges. WAL/staging/metadata still require working space; an
otherwise fitting large overwrite may fail without it. Reuse is not a promise
that physical addresses are externally pinned or recovery needs no extra space.

Native filesystem tests run 100 overwrite/collection cycles and independently
bound live objects, payload and metadata bytes, then verify deletion. C and JS
native-server loops verify constant payload and current contents read by Go.
The counters describe allocated payload/metadata, not shrinking the fixed-size
host volume file. Persistent live dependencies and APPEND results before the
explicit offline boundary consume real space; no unconditional bound is claimed
for an unlimited number of live holders, clones or unretired APPEND operations.

## Checks and runtime limits

- go test ./volume -count=1 exercises allocator, WAL/recovery and replica storage.
- go test ./client -count=1 and targeted race tests cover local lifetimes,
  helpers, crash cutpoints, lost replies, dependency ledgers and FUSE callbacks.
- STQR_TEST_C=1 go test ./server -run '^TestCClient' -count=1 executes the C library.
- go test ./server -run '^TestTicket32' -count=1 covers native allocation,
  filesystem metadata reclamation, COW, replication and Node CAS.
- go test -race ./qemu-plugin-nbd/... -count=1 and, in windows,
  go test -race ./... -count=1 exercise portable adapters.
- Actual kernel FS/BD tests require STQR_TEST_KERNEL=1, QEMU and readable matching
  kernel/header paths. Windows callback/setup cross-compilation is build evidence,
  not a live WinFsp test. Real FUSE mount tests require /dev/fuse; on a host without
  it, only bridge/callback coverage is claimed.

Disposable volume images and transfer staging require adequate temporary-storage
quota. EDQUOT is an environment failure, not successful reclamation evidence.
