# Bucket COW inheritance

A new clone persists a directed relationship in its two catalog descriptions:
`child` on the source, `parent` on the fresh destination. Descriptions containing
these directions require schema 3. Every required cluster member must advertise
the matching control and COW semantics before these descriptions are committed;
older catalog readers reject schema 3 rather than interpreting it symmetrically.
Later catalog edits retain the required schema and directions.

A namespace resolves missing physical records through parents, never children.
Before changing an object it preserves the original preimage, including prior
absence, into children that do not yet have a physical record. It first resolves
and materializes its own inherited preimage when necessary. An existing local
record or tombstone remains a materialization boundary. Object IDs stay stable.
For A → B → C, changing A preserves B; C subsequently reads that preserved B.
Changing C never writes absence markers or preimages into B or A.

The complete reciprocal graph remains available for lifetime protection,
publication proofs, detach and deletion. Its digest includes edge directions.
Legacy links with no direction remain symmetric; new directed links can coexist
with them. Unknown or nonreciprocal directions fail closed. Detach and prospective
quota evaluation resolve each namespace using the same directional read rules.

Ordinary accepted leaf writes do not request physical Sync. Their own inherited
materialization shares the writing bucket's accepted completion contract; the
explicit client fence covers its touched volume generations. A source mutation
which must preserve a different namespace retains the existing independent-owner
durability barrier. Existing physical presence is also confirmed through a
finite volume-generation cut: a failed accepted child CAS may have left its
inherited preimage visible without ever receiving a client fence. This change does not remove that dependency or claim a fence
on one owner certifies another owner's data.

## Deleting an intermediate directed clone

For compatible directed `P -> M -> C` relationships, deleting M retains sharing
by replacing them with reciprocal `P -> C` edges. Only M's own physical deltas
are copied into children that have no boundary for the object. Existing child
data and tombstones win. Unchanged objects inherited from P are not copied.
Multiple children are handled independently; historical clone receipts remain,
and each new edge receives paired sharing evidence on its endpoints. Object IDs,
ACLs, formats and placement policies are unchanged.

The durable DELETING intent stabilizes the eligible source at mutation admission:
new internal preimages in M return retryable 503. An ancestor write needing such
a boundary therefore retries; writes with an existing M boundary, child writes
and reads of surviving buckets can continue. Confirming an existing M record
does not change it. Checking the state before admission would be insufficient:
a prepared ancestor write could otherwise create a delta behind the scan cursor.

Copy work yields after 32 physical M records and keeps only an advisory RAM
cursor. Before the topology changes, the existing ALL administration fence
drains affected writes and placement operations. A read-only pass from the
beginning checks coverage of M's deltas; missing coverage keeps the old graph and
retries. Each child is then fenced on every committed node using the same native
barrier as clone creation. Existing ALL replica publication is already durable;
this batches confirmation of the child cuts instead of issuing a primary
checkpoint per object, and covers primaries and required replicas explicitly.
Only after this barrier does the catalog publish the replacement edges and allow
physical M cleanup. No create-if-absent mutation is attempted inside the final
fence. A node/RPC failure is not absence or permission to remove M.

Restart uses the persisted deletion intent and rescans the delta inventory. The
copy phase is paginated; the final delta-only verification remains cancellable
by its parent context, without a fixed deadline that would repeatedly restart a
healthy large operation. A root has no replacement parent, so its children must
retain its data. Leaf deletion creates no unnecessary parent boundaries. Legacy
symmetric edges and incompatible or transitioning policies use full detach.

Peer MATERIALIZE semantics Max >= 4 advertises the deleting-source admission
contract, with the revision-3 body and emission retained for ordinary mixed-node
operations. Rebase activation checks every committed member before committing
the delete intent and again at finalization. Discovery is not a process lease:
the final ALL fence and full delta-coverage check remain the safety boundary if a
peer changes between observations. Older or unknown members do not get silently
removed from the required membership. No new bucket/object format is introduced.
