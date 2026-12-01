# Storage request liveness

Capacity observation must not turn a client request into a complete object
inventory. In particular, a stable single-copy placement can still have an
unbound volume (`Volume = 0`). Such a map does not prove that summing every local
physical copy produces an exact logical total.

## Accounting and admission

Normal capacity and quota requests use maintained accounting or a validated
bucket usage scalar. A missing, busy, stale, or unavailable proof is not zero
usage and does not permit exceeding a quota. Where reconstruction is necessary,
it runs as coalesced background bootstrap work outside node-wide admission.
Requests receive a retryable unavailable result until a valid cut is published.
A physical pool capacity observation for an unlimited filesystem does not need
an exact logical namespace census.

Bootstrap must preserve the existing ownership, tombstone, duplicate-copy,
quota, and publication rules. Its scan pages honor cancellation, release native
handles between pages, and leave the owning volume alive until all work ends.
A cold bucket cannot hold global mutation admission while waiting for its own
usage census. Ordinary quota refresh must not wait on a busy native volume while
holding node admission. Reads retry contended metadata selection only after
releasing temporary admission and key guards; cancellation reaches the native
handle wait. Existing explicit administrative policy/control measurements retain
their validated bootstrap path rather than being replaced with an advisory
unknown result. These rules preserve progress for independent buckets; they do
not promise service from an unavailable sole data owner.

The automatic COW path reuses the existing merged namespace census. Local
ancestor topology participates in the publication cut, and attaching existing
native records invalidates affected local linked components. Remote ancestry
must have stable, pinned primary locations and current availability evidence.
Legacy remote unbound ancestry has no authoritative topology token in the
existing protocol, so it remains unavailable to automatic reconstruction and
requires the existing explicit administration/recovery path. This change does
not claim to repair that older explicit-admin remote-attachment proof gap.

## NBD submission, visibility, and durability

Three boundaries are different:

- An acknowledged `Accepted` mutation has a visible result without requiring a
  persistence fence for each ordinary write.
- Success-free SDK submission returns before an individual success reply. Its
  documented contract requires a fence before dependent access.
- An explicit fence confirms persistence and reports delayed failures.

NBD must read and admit independent requests in wire order, then execute a
bounded number concurrently. Registering dependencies only after launching a
worker is insufficient: goroutine scheduling must not allow a later overlapping
read or FLUSH to overtake an earlier write. Responses may complete out of order
but each header and read payload must remain one complete frame identified by
its request handle. Limits must bound payload memory as well as worker count.

Ordinary NBD writes retain acknowledged `Accepted` operations. Replacing them
with success-free writes plus an implicit `Sync` before every dependent access
would introduce persistence barriers into ordinary I/O. FUA also retains
acknowledged, concurrently submitted stripe writes before its one explicit
fence. The current success-free SDK fence exposes only the first deferred
failure rather than a complete failed-request set: a transient busy response or
redirect could otherwise become a guest I/O error, with no safe way to replay
an arbitrary multi-stripe batch. Accepted submission preserves the existing SDK
retry rules and original request identities. Closing a connection adds no
implicit persistence guarantee.

FLUSH and FUA ordering, overlapping writes and reads, in-flight payload lifetime,
connection cancellation, deferred errors, and unknown write outcomes are part of
the correctness contract, not optional throughput optimizations.

## Relation to other changes

This work starts from master and does not incorporate the implementations of
these independently reviewed PRs:

- #211: accounting-cache recovery/reprojection, private metadata read-ahead
  advice, optional membership work, idle draining, native failure status, and
  Go upgrade cancellation normalization.
- #212 (now merged): boot provisioning cleanup and local receive-spool error classification.
- #215 (now merged): administrator volume-path confinement and bucket access levels.
- #216: per-bucket replica overrides above placement-group minimums.
- #217 (now merged): FUSE/Windows/kstqr multi-block filesystem writeback and REDO pipelining.

Those changes do not replace request-level usage observation or NBD request
pipelining. The separate volume-only file-access rewrite is not copied into
this PR. This PR therefore does not claim to remove every server scratch-file
access, update deployed guest modules, or repair existing data. The live cluster
and VM are not modified by the tests or publication of this PR.
