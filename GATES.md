# Gates: internal reference metadata

OWNS: server/**, volume/**, client/**, kernel/kstqr/**, GATES.md

Scope: Remove server-side FS lifetime references and request-spanning bucket locks, keep COW and offline reclamation correct, send file payload directly, and merge a tested PR.

Current state: PR #248 is Ready for review and rebased onto master c3f2d7f,
which includes PR #249. The branch removes ObjectReference, PIN/CLAIM,
request-spanning bucket maintenance/ObjectLease and the separate lease-based
cross-cluster transfer API. Go, C and JavaScript clients use the clean object
protocol; historical metadata remains readable and ignored. Client-side FS
lifetime, offline disk-backed visitation, generic core COW and direct chunk
writes are implemented. The user manually tested the reference-metadata
change and reports that read/write throughput now reaches the expected speed.

Verification on the rebased head: full Go package compile, Go client suite,
JavaScript unit tests, C SDK tests, C client integration and targeted COW,
clear/replay, NBD trim and PG split tests pass. CI run 47718774426 found an
obsolete native test invocation, now removed, and one three-second PG credit
timeout; that test passed three local race-detector repetitions and its CI
deadline has been adjusted to ten seconds. A real Ubuntu PXE boot still shows
systemd failures after mounting root and is not yet verified. A local full Networkboot build cannot run because this host lacks PAM
headers; CI supplies those dependencies. A proposed general placement-capacity
precheck was discarded after it falsely rejected existing PG tests; no part of
that experiment entered PR #248.

Bucket options: quota-only, rename, lock and grants persist directly; changes
affecting placement or encoding persist DesiredPolicy and return success before
asynchronous two-generation rebuild. Pending-policy edits still reject some
concurrent option changes. The control claim remains scoped to administrative
publication; it is not a bucket/object client lease.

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

- [x] G6: Measured before/after boot or reference throughput demonstrates relief of the reference-root bottleneck without data errors.
  EVIDENCE: maintainer manually tested PR #248 and reports expected read/write speed after the long-standing bottleneck was removed; numerical benchmark not supplied.

- [ ] G7: Commit, push, open, and merge a reviewable PR describing the coordinated client upgrade, disk-format compatibility and measured results.
  EVIDENCE: pending

- [ ] G8: No server-side bucket lease or maintenance lock spans multiple object requests; exports, transfers and offline collectors remain correct without one.
  EVIDENCE: pending

- [ ] G9: WriteAt sends payload chunks as direct object operations, while directory, inode and index metadata use CAS; interrupted multi-chunk writes may be partially visible without corrupting metadata.
  EVIDENCE: local full Go client suite and targeted subscribed FUSE tests passed after CASRange optimization; all CI jobs passed on 5773587. Final integration review remains.
