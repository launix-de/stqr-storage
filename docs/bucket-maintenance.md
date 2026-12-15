# Bucket copy and cleanup

STQR has no request-spanning bucket maintenance or object lease. Clients
coordinate filesystem and block-device activity themselves. Ordinary object
requests use the owner from the active placement generation; relocation is
handled by the asynchronous placement rebuild.

`BUCKET_CLEAR` is an explicit administrative object sweep. The caller must
cooperatively keep application writers idle while it runs. The operation ID
retains a completion receipt, so retrying the same request after a lost reply
cannot erase later writes.

## Immediate bucket copies

`BUCKET_CLONE` (`0x2029`, administrator) takes source and destination bucket IDs.
Create a fresh destination first: even retained tombstones make a used bucket
unsuitable. The dashboard's **Kopieren** action creates it with the source storage
policy and then sends the native clone command. Grants are independent and must
be configured separately. Retrying uses the same operation ID.

Clone publishes symmetric per-bucket connections through an ALL-member catalog
change. Existing clients may stay connected; short write fences drain prior
mutations. Before publishing a clone, the server blocks new exclusive SHARE
grants on the source and recalls its active writers. A timeout or lost writer
during recall fails the clone attempt. Existing readers can keep their grants.
No object inventory or payload copy is needed up front. The reply's
`objects=0` counts objects physically copied during this initial operation.
Applications needing a consistent running database/VM image must flush or freeze
their own writers around clone.

Each opaque object ID is independent. Reads prefer an own record, falling back
through clone connections only when no record has ever existed locally. A
retained tombstone stops fallback. Before a mutation, servers materialize the
old logical contents into still-dependent direct neighbors; they also preserve
absence before creating a new object. The actual PUT/ranged CAS then runs under
the normal volume lock. Late materializations never replace an existing record.
No content version, frozen base bucket or frontend-specific interpretation is
involved. Private capture/read/materialize operations are restricted to admitted
cluster peers; a destination user needs no source grant.

Identical storage policies may remain connected indefinitely. Different storage
policies, later policy changes and bucket deletion schedule bounded background
materialization, followed by durable edge removal. Deletion hides the bucket
immediately but retains its backing until neighbors are independent. Interrupted
materialization safely retries after restart. Sparse transfers carry only
allocated extents, including for multi-terabyte logical objects. Inherited
subscriptions do not write storage. Inventory, fsck and logical quotas include
inherited objects; a copy's fsck never sweeps its source.

The receipt restart and COW tests cover clear and clone replay.
