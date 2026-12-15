# User prefix buckets and shared quotas

Administrators can grant an account a shared logical byte budget for self-service
bucket creation. An ordinary user may create any number of fresh buckets whose
names begin with their exact current username followed by `-`. `alice-files` is
valid for `alice`; `alice`, `alice2-files`, case changes and lookalike Unicode
characters do not match that prefix.

The account budget is a signed byte quantity:

- `0`: a zero-byte budget, with no new prefix buckets or additional logical growth.
  Like any finite cap, it can be set only when existing logical usage is zero;
  setting it below nonzero usage returns409 and leaves the prior budget intact.
- `-1`: unlimited account budget, subject to physical capacity and bucket limits.
- Positive: the combined logical size of all creator-owned prefix namespaces.

The server assigns the creator's immutable account ID, grants object access to
that account and rejects spoofed or reserved quota-domain IDs. Renaming a user or
bucket does not erase quota ownership. In the dashboard, open the account's quota dialog to choose a placement group
for future self-service buckets. The standard group is the default. Changing the
assignment leaves existing buckets in place. The system group cannot be selected,
and groups assigned to an account cannot be deleted.

Ordinary clients keep sending the standard group selector. The server applies
the creator's assigned group and its current storage policy on creation, including
encrypted homes and fresh COW destinations. Clients cannot select arbitrary
groups, reserve guaranteed space or define placement masks. Administrators retain the existing unrestricted bucket-management
interface; existing ACL access to unrelated buckets does not consume this budget.

Replication does not multiply logical usage. COW-inherited objects count in each
visible namespace, while preservation copies and replica bytes do not constitute
new logical content. Sparse object length still counts logically. Physical space,
metadata and other buckets' guaranteed reserves are checked
independently, and physical exhaustion can produce 507 below the logical ceiling.
Deleting namespaces stop consuming the account's logical budget when their
administrative deletion intent excludes client access; physical/COW cleanup still
obeys its own safety barriers. A user cannot be removed while an active owned
prefix namespace would survive without quota authority. The existing optional
orphan-bucket deletion can mark exclusive owned buckets deleting and remove the
account in the same administrative publication; shared survivors require explicit
resolution first.

The dashboard provides the existing exponential size slider, exact free-space
endpoint, a two-way K/M/G/T/P input and an unlimited checkbox. Invalid values above
the currently available maximum are rejected in the form rather than silently
clamped. These controls are convenience; authorization and admission are enforced
server-side.

## COW copies from readable buckets

Ordinary users may also send the existing `BUCKET_CLONE` control request with
`source:ID, destination:ID`. The destination must be a fresh, empty bucket bound
to the same immutable creator account, still named `username-…`, with WRITE
permission for that account. The current account budget must be nonzero. READ
permission is sufficient on the source, including a locked source. System
buckets are excluded. Existing source and destination lifecycle, COW and storage
policy checks remain in force.

The snapshot's inherited logical bytes count against the combined prefix budget.
An over-budget clone fails before publishing either COW edge. Copying does not
copy source ACLs or grant source write access; the new bucket retains its own
ACL. A later source change or ACL revocation does not retroactively revoke a
snapshot already granted to its owner. Revocation before publication prevents a
new clone. The receiving cluster coordinator independently rechecks permissions;
a bucket-bound object connection never obtains clone/administration privileges.

Go callers can use `CreatePrefixBucketCopy(ctx, endpoint, username, password,
name, sourceID)` or create a bucket first and call `ClonePrefixBucket` with a
stable operation ID. The convenience helper performs two operations: a failed
clone may leave the newly created destination empty. It returns the destination
ID even on failure. Reconcile uncertain outcomes and retry the clone with
`operation=client.ID(destination)` rather than creating another bucket. A retry
of the same completed clone preserves that original snapshot, even after the
source changes. Reusing an operation ID with different inputs is rejected.

## Accounting and concurrency

Account domains reuse the existing distributed quota-credit ledger and ALL
administrative publication. There is no new object journal or per-object account
map. Exact per-bucket RAM scalars and short in-flight growth reservations enforce
both bucket and account limits across independent volumes. Storage I/O does not
run under the shared reservation mutex. Failed or uncertain publication cannot
silently donate its reserved capacity to another writer. Required replicas use
the same primary logical accounting and normal native durability rules.

Placement changes use the affected range's existing migration fence. For a
finite COW account, that actual migration additionally observes only visible
metadata in the moving prefix; it never copies inherited payload just to count it
and never performs a periodic whole-bucket census. Causal range application
controls exact-once counter deltas; journal arrival order alone is not proof of
which decisions are represented in a cache. Without an activated account domain,
legacy READY accounting remains unchanged.

Unknown usage is 503, not zero or permission to exceed a limit. Recovery of cold
finite account totals is separate from physical node readiness: unavailable COW
ancestry cannot prevent unrelated users from writing. Startup, a newly verified
operational peer connection, publisher-drain completion of an already pending
bootstrap, or explicit administrative recovery can continue that bootstrap.
Ordinary requests and statistics do not initiate censuses, and there is no polling
census timer. Capture releases the usage mutex during metadata I/O and validates
its map, catalog and ancestry proof before publication.

## Protocol and rolling upgrades

Protocol version 5 advertises optional `USER_QUOTA_GET` (`0x2041`) and
`USER_QUOTA_SET` (`0x2042`). Both are administrative requests:

- GET body: target account ID; response: signed i64 encoded as two's-complement
  little-endian u64.
- SET body: target account ID plus that i64; response: the existing operation ACK.
  SET requires a stable nonzero request ID for retry receipts.
  Semantics revision 2 permits an optional trailing placement group ID.
  Omitting it preserves the assignment. Sending the standard group ID resets
  it. All participating nodes must support revision 2 before an assignment
  can be persisted. USER_LIST_PAGE exposes the optional `prefix_group` ID.

A finite domain or creator lineage can be activated only after all required
members advertise the new semantics. Older peers remain usable for compatible
operations; an old coordinator cannot erase creator ownership by re-encoding a
catalog without that field. The account-domain accounting kind is validated
before interpreting a committed image.

The Go helper `client.CreatePrefixBucket` uses authenticated control HTTP without
redirecting credentials. It returns the prospective bucket ID even after an
uncertain create response so callers can reconcile instead of blindly issuing a
new create. The ordinary bucket SDK remains pinned to one bucket and does not
acquire general administrative privileges.
