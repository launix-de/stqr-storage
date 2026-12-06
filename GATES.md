# Gates: internal reference metadata

OWNS: server/**, volume/**, client/**, kernel/kstqr/**, GATES.md

Scope: Remove server-side FS lifetime references and request-spanning bucket locks, keep COW and offline reclamation correct, send file payload directly, and merge a tested PR.

Current state: Go filesystem opens and orphan ownership use local RAM. The
unlinking client deletes eligible payload after its last local close, including
idempotent already-absent deletes. C, Go, JS and kstqr no longer expose the
ObjectReference protocol. The server rejects that opcode as unknown, and COW
treats the historical reference-root ID as an ordinary object. Offline lower
fsck derives dependencies from explicitly supplied, reachable upper metadata
using a disk-backed visit index; no STLA ledger is created. WriteAt sends chunk
operations directly, allowing a partially visible multi-chunk write, while
inode and index metadata remain CAS-protected. NBD exports and raw archive
transfers no longer acquire server leases. The Go client suite, targeted
C/FUSE/NBD tests, kernel host tests and package compile have passed locally.
The PR is Ready for review as requested; it is not safe to merge yet:
BucketMaintenance/ObjectLease and transfer code retain request-spanning server
state, isolated boot has not been reverified on the latest commit, and
performance has not been remeasured. All 14 CI jobs, including the four
server shards, passed on commit 5773587. The branch includes
master 0124b738 (PR #243). Issue #247 records client/server ownership.

Bucket option audit: BucketSetPlacementGroup and placement-affecting
BucketSetPolicy edits persist a desired policy and return 202 before the
range rebuild; object handoff remains asynchronous. BucketSetQuota, lock,
rename and grants commit directly. A quota-only BucketSetPolicy edit now
commits directly with 200 instead of scheduling an empty migration; local
single-node and cluster regression tests pass. Pending-policy edits still
reject some concurrent option changes, and cluster administration still uses
a control claim spanning its publication. Those paths require further work
before the request boundary meets the specified contract fully.

- [ ] G1: The server exposes no PIN, CLAIM or FS dependency operation and no ORF1 object; existing buckets migrate without deleting live data.
  EVIDENCE: pending

- [ ] G2: FS clients track open handles only in local RAM and defer explicit payload deletion after unlink until the final local holder closes.
  EVIDENCE: targeted Go last-close/absent-object/error-retry tests pass; kernel module builds. Cross-mount open-unlinked lifetime is explicitly outside the contract and never checked.

- [ ] G3: Crashes and reconnects conservatively retain unlinked data; offline fsck reclaims it safely without a RAM-sized alive set.
  EVIDENCE: pending

- [ ] G4: Core COW treats every ordinary bucket object uniformly; FS dependencies are derived from reachable FS metadata during fsck.
  EVIDENCE: pending

- [ ] G5: Linux FUSE, Windows WinFsp and kstqr use the new lifetime rules; all shipped client libraries are updated together, existing server-volume formats remain readable; targeted server tests and an isolated kernel/boot regression pass succeed.
  EVIDENCE: pending

- [ ] G6: Measured before/after boot or reference throughput demonstrates relief of the reference-root bottleneck without data errors.
  EVIDENCE: pending

- [ ] G7: Commit, push, open, and merge a reviewable PR describing the coordinated client upgrade, disk-format compatibility and measured results.
  EVIDENCE: pending

- [ ] G8: No server-side bucket lease or maintenance lock spans multiple object requests; exports, transfers and offline collectors remain correct without one.
  EVIDENCE: pending

- [ ] G9: WriteAt sends payload chunks as direct object operations, while directory, inode and index metadata use CAS; interrupted multi-chunk writes may be partially visible without corrupting metadata.
  EVIDENCE: local full Go client suite and targeted subscribed FUSE tests passed after CASRange optimization; all CI jobs passed on 5773587. Final integration review remains.
