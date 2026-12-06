# Gates: internal reference metadata

OWNS: server/**, volume/**, client/**, kernel/kstqr/**, GATES.md

Scope: Remove server-side FS lifetime references, reclaim after the unlinking client's last local close, retain correct COW and offline reclamation, and submit a tested PR.

Current state (worktree only): Go filesystem opens and orphan ownership use
local RAM. The unlinking client retires eligible orphans after its last close;
already-deleted-object and error-retry tests pass, including a failed payload
DELETE after the inode has already gone. The shared STOL update is
gone from new Go and kernel unlinks. The Go client suite passes. Kernel local
reclamation builds and its host wake test passes. The server no longer
negotiates or dispatches ObjectReference, and COW treats the former root ID
as an ordinary object. Lower fsck accepts explicitly listed upper buckets.
Overlay visitation marks now use a disk-backed temporary hash set instead of
RAM maps; the upper's own STOM metadata is still materialized in memory. The C
restart-reconciliation test, S3 recovery test, replicated-result cleanup test,
and filesystem physical-reclamation test pass after adapting the old reference
assumptions. The JS client no longer exposes object-reference methods.
The branch is not safe to merge: client libraries still contain old
reference/dependency paths, offline overlay metadata still uses a
bounded in-memory manifest, and BucketMaintenance/ObjectLease retain
cross-request server state. The full server suite and isolated boot are not
green, and performance has not been remeasured. Boot-session cleanup no longer
uses the old dependency-retirement journal; its command tests pass, but
the normal idle check still uses BucketMaintenance. The branch includes
master 0124b738 (PR #243). Issue #247 records client/server ownership.
Do not push this branch as finished.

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
