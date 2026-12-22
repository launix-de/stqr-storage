# Cluster failure and recovery tests

Run from the repository root with loopback networking enabled. The tests use
temporary configuration files, volumes and ephemeral ports. They require no
running STQR cluster. The process tests kill only children of the test binary.
Go test cleanup stops survivors and removes their directories even on failure.

```sh
go test ./server -count=1 -v -timeout 5m -run 'Test(ScopedPublication|PlacementGroupIgnores|COWListing|InterruptedMovement|ProcessCASDecisionCrash|PartitionCannot|BothProcessesLost|DaemonReplicaLossRebuilds|PGRebuildDisjointNetworkSplit|PGWorkerDoesNot|StorageProcess)'
```

Add `-race` to check the same transitions with the Go race detector. To repeat
a single boundary use, for example,

```sh
go test ./server -count=5 -v -run '^TestInterruptedMovement$/^target-released$'
```

| Test | Failure boundary and evidence |
| --- | --- |
| TestPlacementGroupIgnoresUnrelatedControlParticipant, TestScopedPublicationNeedsEveryParticipant (#426) | A disjoint participant rejects control reservations. A separate split removes a required participant. Check the original electorate, competing proposals, replay after restart and the exact promoted decision. |
| TestCOWListingAndPromotionWithoutOutsider, TestCOWListingCannotInferAbsenceFromOwnerLoss (#431) | List inherited, deleted and private keys across page boundaries. The owner resolves the read graph. A disconnected outsider cannot block listing. Loss of the primary must return an error. Read a non-root quota cut of more than 256 keys without an inventory transport. |
| TestProcessCASDecisionCrash (#284) | Race two clients with distinct IDs against the same whole value. Kill the primary before replica prepare or on entering replica commit. Check recovered bytes and replay the original IDs. A missing reply leaves the operation uncertain until recovery. |
| TestBothProcessesLost (#287) | Keep the confirmed values in the parent test process across two explicit barriers. Kill both children and reopen primary first, follower first or both together. Check a local marker on both devices, client readback, convergence time and the separate outcome of an unsynced tail. |
| TestPartitionCannotConfirmConflictingWrites (#290) | Cut peer traffic in both directions. Exercise each node directly so client routing cannot bypass the partition. Replay conflicting CAS and APPEND IDs after healing. Check both reopened nodes against one history. |
| TestDaemonReplicaLossRebuildsRequiredCopies (#298) | Lose a primary or follower by taking its node offline and explicitly excluding it. Write to the surviving set, add a blank HDD, rebuild and verify the replacement locally after reopening. |
| TestInterruptedMovement (#289, #299, #300) | Interrupt replica creation after one chunk or a staged page. Restart each drain endpoint separately after reservation, staging, release, decision and cleanup. Check primary identity, copy count, full bytes, request receipts, foreground reads, numbered appends and remaining physical reservations. |

The two-copy partition uses ACK **all**. A follower cannot accept an independent
mutation. The primary cannot confirm a new mutation without the required peer.
A read may expose the prior committed value or report unavailability. An idle
connection's successful SYNC covers no unacknowledged writes from other sessions.
After healing, resolve the primary's pending request before retrying its competitor.
The three-copy replacement case explicitly changes membership. Its acknowledged
writes cover the committed surviving set until the additional replica is published.

For diagnostics retain the failing subtest name and its verbose output, including
the operation ID, expected and observed owner, byte count or reservation balance
where relevant. Do not upload fixture configs, credentials or volume images.
A daemon reopen exercises journal and placement recovery. Only the process tests
simulate abrupt loss of process memory. Neither simulates a device that reports a
successful flush before making bytes durable.
