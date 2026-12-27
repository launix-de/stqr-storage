# STQR — Architecture and Client Contract

**Start with one disk. Add storage without changing how applications address their data.**

Imagine a media library on a single server. You create a bucket called `videos` and mount it as a filesystem. When the disk fills up, you add another disk. Later you add a second server and ask STQR to keep a copy on each machine. The same files remain available through the same mount. What changes is where STQR keeps their bytes.

Two views explain how this works.

- **Physical storage.** A server running STQR is a *node*. Each disk or other storage area it manages is a *volume*. One or more nodes form a *cluster*. Adding a volume provides space. Adding a node also provides a separate place to keep a copy.
- **Application storage.** A *bucket* is a named collection of *objects*. Each object is a sequence of bytes identified by a stable 32-byte key, also called its *object ID*. The bucket ID and key together identify the object wherever its bytes reside.

A **client** accesses a bucket through the client library. A **format** defines how an application represents its data in that bucket. For example, a filesystem client translates a file path into metadata and one or more objects. A database can use the object API directly. Both use the same operations below.

## 1. Client operations

### 1.1 Connect and discover

A client opens a bucket by name or ID. The server returns its permanent ID. Renaming a bucket leaves that ID and its contents unchanged. Each data connection serves one bucket.

To find an object, the client consults a **placement map**. It divides the space of possible keys into intervals called **key ranges**. For each range, the map names the node responsible for ordering writes (the **owner**) and any nodes holding additional copies (**replicas**). A key range groups objects. A **byte range** selects part of one object.

The client sends requests directly to the owner. If it does not yet know the owner, it can ask another node for a **map patch**, the part of the map covering the key. When an object moves, the patch can also identify the destination. The object's address stays the same. During a move the client uses the two owners in the order specified in §5.2. If the session explicitly disables redirects, the contacted server forwards requests under the same permissions and retry rules.

**Opening a connection.** Authenticate with proof of private-key possession (§8) and upgrade the HTTP request `GET /api/ws` to a WebSocket using subprotocol `stqr.v3`. Supply `X-STQR-Bucket` with the bucket name or hexadecimal ID and `X-STQR-Format` with the format identifier. The upgrade response gives the canonical ID in `X-STQR-Bucket`. Send `HELLO` to agree on a protocol version and optional features (*capabilities*).

**Reading the tables.** Signatures list request fields in order. A trailing `?` means the field is optional. Each request also carries a 16-byte request ID. The client library supplies routing fields and preserves the request ID across retries (§1.4).

- The **membership epoch** identifies the set of cluster members. The **map revision** identifies a routing update. The **owner epoch** distinguishes successive assignments of a key range.
- `ref` combines bucket ID, object ID, map revision, owner epoch and runtime ID. Use the ID sent to the server for placement. For encrypted buckets the client library first encrypts the ID (§8). The **runtime ID** distinguishes successive lifetimes of volatile storage so a client can detect when its previous data may be gone. It is zero on persistent storage.
- A bucket's **policy** specifies where copies may live, how many are required and any space limit (*quota*). Its permissions describe what this user may do.

| Request | Successful result |
|---|---|
| `HELLO(min_version, max_version, capabilities, client_name)` | Selected version, capability bits, node ID, cluster ID, membership epoch and map revision. Set both version bounds to 3 to request protocol 3 alone. |
| `PING(nonce)` | Echo the caller’s 64-bit value to match the reply. |
| `BUCKET_INFO(name)` | Bucket ID, policy, permissions, and encryption flag. Where applicable, the response includes the bucket key encrypted for this user and the public credential used to identify the recipient (§8). |
| `MAP_GET(bucket, object_id)` | Map patch covering the supplied ID and the target owner during transfer. |
| `BUCKET_STATFS(bucket)` | Used, total and free bytes, bytes available under the quota, the quota in bytes and a flag indicating whether it limits space. |
| `BUCKET_OBJECT_LIST(ref, after?, limit)` | Return IDs and lengths in ascending ID order, plus a continuation ID if more entries remain. Use a zero object ID in `ref` and a limit of 1–1000. Omit `after` for the first page. Pass the returned continuation ID as `after` to request entries strictly beyond it. Each page reflects the current view. Ordering follows the IDs on the server, so decrypted IDs may appear out of order. |

### 1.2 Read and write

An object is either missing or present with one current value. **An empty value is present.** A read returns a snapshot, meaning the bytes and metadata as they were at one instant. A change to an object is a *mutation*. Each mutation is atomic, so other clients see the complete old or new state. Clients need no content version number.

For example, after writing `ABC`, a range write of `x` at offset 1 produces `AxC`. The client sends just `x`. To make that change only if the middle byte still equals `B`, use compare-and-swap (`CAS`).

The following fields recur across operations.

- `info` contains logical length, flags, runtime ID and layout version (the encoding of the stored data). `range` contains actual offset, length and total object length. EOF means the end of the object. Offsets and lengths are unsigned 64-bit byte counts. The first byte is at offset zero. Reject arithmetic overflow before mutation.
- `condition` checks `expected_length?` and bytes at a supplied offset against the snapshot being read.
- `pre` contains `expected_length?`, `absent` and `compare(offset, bytes)?`. All supplied tests must pass together. For unconditional writes omit both optional tests and set `absent=false`. An expected length of zero is a real condition. Set `absent=true` for create-only semantics.
- `data` is an inline or streamed byte sequence. Inline data travels in the request or reply. A stream splits data into messages (§1.3).

| Request | Atomic effect and result |
|---|---|
| `GET(ref, condition?)` | Return `info` and the complete value from one snapshot. |
| `GET_RANGE(ref, offset, length, condition?)` | Return `info`, `range` and up to the requested bytes. Stop at EOF. |
| `STAT(ref)` | Return `info` without reading the payload into the response. |
| `PUT(ref, pre, data)` | Create or replace the entire object. Return `info`. |
| `PUT_RANGE(ref, offset, pre, data)` | Overwrite only the specified bytes. Create a missing object, grow as needed and fill gaps with logical zeros. Return `info` and `range`. |
| `APPEND(ref, pre, data)` | Append at the end chosen by the owner. Return `info` and the assigned starting offset. A missing object starts empty. Empty data creates a missing empty object and leaves an existing value unchanged. |
| `TRUNC(ref, length, pre)` | Set the length. Discard the suffix on shrink. Growth reads as zeros, even after a previous shrink. Return `info`. |
| `CAS(ref, scope, offset, pre, expected, replacement)` | Compare and replace in one operation. Return `info` on success. A mismatch leaves existence, length and bytes unchanged. |
| `DELETE(ref, pre)` | Remove the key from this bucket's view. Return empty success. |
| `Sync()` | Ask the library to make preceding writes to this bucket recoverable after a crash. It covers every affected owner connection (§7). Ordinary write success alone promises visibility. |

**Choosing an operation.** The client decides what it needs to observe or change.

| Client needs to… | Use |
|---|---|
| Read the whole object as it exists at one instant | `GET`. Even a streamed response represents one snapshot. |
| Read part of an object | `GET_RANGE`. Separate calls can observe different states. |
| Keep a local copy updated | `SUBSCRIBE` for a snapshot followed by ordered changes. |
| Reuse a value until notified of a change | `INVALIDATE` for a snapshot and one notification without replacement bytes. Fetch again on demand. |
| Replace a value unconditionally | `PUT` directly. No preliminary GET is required. |
| Publish an edit only if the bytes it depends on still match | `CAS` with the expected bytes. On mismatch, reconsider the edit against the current state. |

**Range CAS** (scope 0) compares and replaces equal-sized byte sequences. Compare bytes beyond EOF as zero, treating a missing value as empty. On success extend only as needed. Concurrent changes outside the compared range do not invalidate the comparison unless an additional condition fails.

**Whole-object CAS** (scope 1) uses offset zero and compares the complete old value, including length. Replacement length may differ. To create only when missing, require absence and supply empty expected bytes.

A condition and its operation share one atomic decision. Reads observe a complete state. Concurrent appends occupy disjoint intervals, and writes to disjoint ranges retain both changes. STQR provides no implicit transaction across keys.

### 1.3 Subscriptions, transfers and persistence

Use only features negotiated in `HELLO`. These messages let the library maintain cached data, transfer large objects and implement `Sync()`.

**Watching an object.** A subscription combines an initial snapshot with notifications of later changes. The client chooses a subscription ID. A *cursor* marks a position in that stream of notifications. An *invalidation* tells the client to discard cached bytes.

| Operation | Meaning |
|---|---|
| `SUBSCRIBE(ref, subscription, ranged, offset, length, resume?)` | Return subscription ID, cursor, info and data. Deliver ordered changes from that snapshot. Set `ranged` for a byte window. Resume from a known cursor when possible. |
| `INVALIDATE(ref, subscription, ranged, offset, length, resume?)` | Return the same initial result, then one payload-free invalidation on the next change and terminate. |
| `SUBSCRIPTION_ACK(subscription, through_cursor)` | Confirm receipt through the given cursor without a response. |
| `UNSUBSCRIBE(subscription)` | Stop updates and release the subscription. |

The server registers the listener and captures the initial snapshot without a gap. It delivers subsequent changes in order or signals that the client needs a new snapshot. Writers never wait for clients to discard cached values.

The client discards a cached value and any derived data on invalidation, a gap in updates or loss of the subscription. For example, invalidating a directory object also invalidates the listing decoded from it. A notification can still be in flight when a write completes.

**Large objects.** The client must preserve the API command, key, range and conditions chosen by the caller, subject only to the encryption mapping in §8.2. Use the same GET, PUT, PUT_RANGE and APPEND operations for small and large payloads. The transport may stream bytes with bounded buffering. The client issues one request with one ID and receives one outcome. A partial upload must never become visible. Discard incomplete reads. The client library, protocol and storage layer must not impose fixed size limits on objects, reads or writes, shorten requests or divide a single request into independent KV operations.

`CANCEL(operation)` requests cancellation by request ID. Cancellation alone gives no proof of non-execution.

**Tracking writes for sync.** A *boot ID* identifies one run of a node. A *commit mark* pairs that ID with a sequence number. It identifies all writes through that number for a bucket on that node. It confirms acceptance. Durability still requires a successful sync.

| Operation | Meaning |
|---|---|
| `OBJECT_ACCEPTED(ref, opcode, remaining_body)` | Supply the mutation’s operation code and arguments after `ref`, encoding the reference once. Receive the result and a commit mark. |
| `BUCKET_SYNC(bucket, mark)` | At the issuing node, confirm writes through the supplied mark and return the confirmed mark. |
| `CONNECTION_SYNC()` | Confirm preceding operations on this connection. Return the boot ID and the position of the last operation covered. |

### 1.4 Outcomes

| Response | Client action |
|---|---|
| 200, 201, 206 | Consume success, creation or range result. For durability see §7. |
| 301 | Apply the server’s committed map patch to the affected range. Never roll back a newer revision. Update the routing fields in `ref` and retry at the resulting owner. |
| 302 | Retry at the server’s temporary destination for this request only. Leave the learned placement map unchanged. |
| 400, 416 | Correct malformed parameters or an invalid range. |
| 401, 403 | Reauthenticate or obtain the required permission. |
| 404 | Accept absence only from a node that can prove the key is missing. An unreachable owner cannot establish absence. |
| 409, 410 | Resolve the conflict or lost state. A new runtime or boot ID cannot by itself confirm earlier work. |
| 412 | A condition failed. Reconsider the operation before issuing another mutation. |
| 499, 501 | The transfer was aborted or the requested feature is unsupported. |
| 503 | The server cannot establish a correct result now. Retry with backoff and respect any suggested delay. |
| 507 | The request cannot fit within the applicable quota or eligible physical capacity. |

**Client retries.** If the connection drops or a request times out, reconnect and retry. Refresh the route if ownership is uncertain. Continue until an authorized owner can answer, the caller cancels or its deadline expires. For the same mutation, keep the request ID, bucket, key, operation, conditions and payload unchanged across retries and redirects. A revised edit after a failed comparison is a new request.

**Server retry safety.** A lost reply can follow a successful write. For a recognized retry, return the original result without repeating the mutation. For example, a retried APPEND returns its original starting offset. Reject reuse of an ID for different arguments. Preserve the evidence needed to recognize retries through handoff and recovery. If the outcome can no longer be established, report uncertainty instead of risking duplicate execution.

## 2. Architectural invariants

Consider the second server added to `videos`. Changing the policy to two copies gives STQR a goal. In a **planning round**, the nodes agree on a target map. One node coordinates that round and runs the **solver**, which chooses locations that satisfy the policy. During **rebuild**, the nodes make the changes needed to reach that map. The client can keep reading and writing throughout.

1. **Availability.** A reachable server answers each attempt within bounded time with a correct result, a route or an actionable error. It never waits for a failed peer to return or for a rebuild to finish. Clients retain responsibility for retrying.
2. **Decentralization.** Clients contact known range owners directly. Nodes are peers. To agree on a placement map, the participants choose one temporary coordinator for that round. Its solver alone chooses placement.
3. **Progress per key.** Respond as soon as the requested result is correct. Unrelated copies, migrations and administrative work must not hold up the response. Every bucket remains accessible during placement changes.
4. **Scalability.** Update statistics as operations occur and plan from summaries. Keep buckets that share data together and avoid unnecessary network round trips. Idle clusters perform no speculative bucket work.
5. **Separation of responsibilities.** The server provides generic storage. Clients provide access and encryption. Formats give objects application meaning.
6. **Client-side encryption.** Formats see plaintext keys and values through the ordinary client API. For encrypted buckets the server handles only ciphertext keys and values. It must never receive or reconstruct a user’s password, private key or unwrapped bucket key.

**Scope of requirements.** Each rule has one authoritative home. Existing code, historical protocols, benchmarks and examples cannot add requirements. A proposal that changes a guarantee must identify the affected rule and the observable difference.

## 3. Responsibilities

| Layer | Owns |
|---|---|
| Server | Bucket identity and policy, access control, atomic key operations, volumes, nodes, placement, replication and recovery. |
| Client libraries | Bucket sessions, authentication, encryption, direct routing, retries, subscriptions, streaming and explicit sync. Go, C, Rust and JavaScript expose equivalent semantics. |
| Formats | Naming, directories, block mappings, compression, metadata, transactions spanning objects, format migration and application-specific checksums. |
| Frontends | FUSE, Linux kernel drivers, Windows drivers and WinFsp, QEMU/NBD and integrated S3 translate their external contracts into client operations. |
| Dashboard | Administration, validation and monitoring. Format plugins use the client API for object access. |

The server compares format identifiers without interpreting the objects they describe. First use binds the bucket to a format. A conflicting open fails. Renaming a bucket or creating a copy of it (a *clone*) preserves its format. If the format uses a root object as its entry point, a client must never treat an unreadable or corrupt root as permission to initialize the bucket. The integrated S3 object storage interface acts as a client inside the server and retains required S3 checksums. The native protocol adds no payload checksums.

Formats should distribute stable IDs over the full key space, avoid bucket-name dependencies and minimize serial lookups. Typical individual values are 2–250 KiB.

**Performance recommendation for formats only.** Formats choose block sizes for efficient readahead and striping across distinct stable keys. For payloads larger than 3 MiB, we recommend 1 MiB chunks, each stored under a different key. Payloads smaller than 4 MiB may also stay in one object.

Prefer range operations over rewriting large objects. Use CAS when the application requires a comparison.

A filesystem may enumerate a directory using separate GET_RANGE calls. With fixed-size entries, read whole entries at aligned offsets and ignore any incomplete trailing entry. The listing can include changes made during enumeration, skip an entry or repeat one. If an edit depends on the state read, protect that dependency with CAS. A format with variable-length entries must establish valid record boundaries before decoding a range.

## 4. Cluster and placement

### 4.1 Authority and scope

A map covers the entire key space without gaps or overlaps. **Write authority** is the exclusive right to order mutations of one key. Only one owner holds that right at any instant, even during a move. A replica may answer a read only when it can establish that its result is current.

A **placement group** restricts a set of buckets to eligible nodes and volumes. Each group plans independently. Ungrouped buckets share one global planning **scope**. A bucket participates in exactly one scope. Cluster membership and system metadata remain global. Independent scopes can progress on the same node, but space reserved by one scope remains unavailable to the others.

A **generation** is a numbered step in a scope’s sequence of agreed bucket and placement changes. While a change is underway, two maps govern requests, the current map (CUR) and the agreed target (NEXT). For example, generation 41 may place a range on node A and generation 42 on A and B. These numbers order decisions within that scope only. They do not measure changes to object contents.

The **participants** are the nodes whose agreement a decision requires under the applicable membership and group rules. A decision becomes **binding** when participants are committed to that outcome and can no longer accept a conflicting successor. Record the scope, predecessor, participants, constraints, map pair, open work and reservations so the decision survives a restart.

When a decision requires every participant, a timeout cannot shrink that set. A change of authority must cover both the old and new sets. A missing confirmation leaves the affected decision pending. Keep serving requests under the last valid authority wherever correctness can be established. This agreement rule does not require every replica to acknowledge every object operation.

### 4.2 When to plan

All changes to buckets or placement pass through the same solver. An administrative operation changes desired state. It has no private placement or copying algorithm. Exactly four causes set `needRebuild` and require a new placement calculation.

1. A policy or constraint changes, including bucket creation or a change to the set of clones sharing data.
2. Topology changes, when a node or volume joins, fails, is removed or starts a *drain* (moving data away before removal).
3. A volume reports space pressure.
4. Measurements demonstrate a bottleneck such as a hard disk at its throughput limit, excessive disk latency or a saturated network link.

An unfinished operation resumes its recorded work. Without a new cause, reuse the existing solution. A timer, a single delayed request or completion of a transfer cannot by itself trigger replanning. Preserve triggers that arrive during an active round.

The node that first notices a cause normally offers to coordinate the round. Participants resolve competing offers before binding a plan. At most one plan can bind to a predecessor. The coordinator gathers compact inputs, runs the solver, secures reservations and publishes the agreed map pair. Its role ends with the round. Recovery must respect every binding decision even after coordinator failure.

### 4.3 What the solver decides

A **storage class** selects the kind of storage, such as a hard disk (HDD), solid-state drive (SSD) or volatile memory (RAM). A **failure domain** groups locations that can fail together. Two drives in one node share the risk of losing that node.

Apply priorities in order. A better score can never compensate for violating a hard constraint.

| Priority | Requirement |
|---|---|
| Required | Eligible nodes and volumes, storage class, distinct failure domains, minimum replicas, physical capacity, quotas and prior guarantees. |
| High | Retain valid placements, reuse existing copies, minimize movement and restore working space on crowded volumes. |
| Optimize | Read and write throughput, network traffic and latency, client proximity and distribution of write authority. |
| Conditional | Add read replicas above the minimum only to relieve a measured bottleneck. Use different thresholds for adding and removing copies so a fluctuating load does not repeatedly reverse the decision. |

Each operation updates the measurements it affects. Track volume occupancy, free space, throughput and latency, bucket logical and physical usage and object count, range size, growth and read/write traffic, node load and network throughput, and client or user access locality and latency. Weight recent load by elapsed time. Missing measurements provide no evidence of overload.

Send only needed aggregates to the coordinator. Planning and normal startup must not inventory objects, scan all metadata or exchange key lists. Recover counters from saved snapshots (checkpoints) and the changes recorded since then. Maintain them with existing transactions without an extra synchronous disk write per counter. Estimates guide optimization. Actual reservations establish feasibility.

## 5. Rebuild

### 5.1 One transition per scope

CUR must satisfy the constraints of the preceding decision and NEXT those of the new decision. At most two maps govern requests in a scope. Publish a transition atomically. Advance from `(41, 42)` to `(42, 43)` only when authority, data and recovery obligations permit retiring 41. No request may need a chain through three generations.

Each node compares its assignments in CUR and NEXT and carries out independent moves in parallel. Create missing copies, transfer authority where required and retire obsolete copies only after their obligations have been satisfied. Apply the same mechanism to policy changes, replica counts, storage classes, capacity relief, load balancing, drains and node replacement. No periodic replica search or separate migration procedure is needed.

An administrative `202` acknowledges accepted work. Distinguish acceptance, publication of the configuration and completion of physical work. A long operation may span generations. Persist enough progress to resume safely after interruption.

### 5.2 Requests during an owner change

**OLD** owns the range in CUR. **NEW** is its owner in NEXT. The client knows this pair. Only the servers track whether a particular key has changed hands. The **handoff** is the instant when authority for that key passes from OLD to NEW. Copying bytes alone does not transfer authority.

| Operation | Client sends | Server replies |
|---|---|---|
| GET, GET_RANGE, STAT | **NEW → OLD → NEW**. Start at NEW and follow each 302 only if received. | NEW answers if it has authority. Otherwise it returns 302 to OLD. OLD answers unless the key changed hands in the meantime. In that case OLD returns 302 to NEW, which now answers. |
| PUT, PUT_RANGE, CAS, APPEND, TRUNC | **OLD → NEW**. Start at OLD and repeat the same request at NEW on 302. | OLD prioritizes handoff of the key if needed, prevents late copies from overwriting it and returns 302 to NEW. NEW checks the conditions and performs the mutation. |
| DELETE | **OLD → NEW**. Follow the same route as any write. | If OLD still owns the key, it checks the condition and suppresses the old value and any pending copy without transferring the payload. OLD returns 302 to NEW. NEW completes the deletion. A failed condition leaves the value intact. |

With a stable map pair and reachable owners, a read takes at most three owner requests. Only the authoritative owner may return 404. An unreachable owner cannot establish absence. If a request targets an obsolete owner, the server returns 301 with a committed map patch when available. If it cannot establish a valid result or route, it returns 503. The client handles these responses as specified in §1.4.

Authority moves only once per key within a pair. The servers preserve retry evidence across the handoff. After a crash they must be able to finish an interrupted delete without resurrecting the key. Handoff permits short local synchronization. It must never freeze a bucket or hold a lock across client requests.

### 5.3 Replication and failure

Suppose nodes A, B and C can store a range. When its placement changes from `[A]` to `[A,B,C]`, create copies on B and C from valid state and include concurrent mutations. Moving to `[B,C]` keeps both copies. Transfer any remaining write authority away from A before retiring its copy. Ordinary writes maintain consistency between existing replicas. An incomplete or stale replica cannot answer reads, prove absence or assume authority.

A write may succeed when it is ordered, atomically visible, protected against duplicate execution and meets the applicable replication guarantee. The target copy count alone does not determine the acknowledgement threshold. Never claim a new guarantee before it holds. Protect guarantees already confirmed while the target changes.

A node outage changes reachability. It proves neither permanent loss nor absence. A planned drain keeps serving data until safe handoff. A returning node must reconcile authority before serving old copies. A forced exclusion requires an explicit authorized decision and must prevent the excluded authority from accepting conflicting writes. Report any proven loss explicitly. Never silently replace an unavailable volume with an empty one.

## 6. Buckets, policies and clones

### 6.1 Admission and quota

A policy specifies eligible storage, placement group, replication and usage limits. The replica count includes the owner’s copy. A **guarantee** reserves capacity for the bucket even while unused. An **absolute limit** caps its usage. HDD policies may use SSD capacity. SSD policies require SSD. RAM remains volatile. Count-based replication requires distinct eligible nodes. Everywhere replication requires a copy on each eligible member. Additional volumes on one node cannot substitute for another failure domain.

**Reject infeasible configurations in both dashboard and server before publication.** A policy requiring three copies needs at least three eligible nodes. The prior configuration remains in force. A newly admitted replicated bucket is writable immediately. Its first write uses the assigned replicas without waiting for an empty-bucket rebuild.

| Event | Decision |
|---|---|
| Open | Authenticate and check access and format. No quota admission or inventory. |
| Configure | The solver verifies guarantees, limits and usable capacity under the proposed policy. A finite absolute limit must cover the guarantee. |
| Write | Reserve chargeable growth and actual physical requirements, including concurrent reservations. Enforce applicable user and bucket limits. Charge a retry once. |
| Move | Reserve destination space, including temporary copies. Moving an existing value cannot double its logical charge. |
| Reclaim | Release a physical charge only when the corresponding space is safe to reuse. |

Logical accounting counts object length once per bucket view. Physical accounting includes attributable allocations and required copies. Protect unused guarantees of other buckets. Space pressure feeds the solver. A transient owner failure is never proof of exhausted capacity.

### 6.2 Copy-on-write

A **copy-on-write (COW) clone** starts with the source bucket’s contents at one instant, the *clone boundary*. Each bucket can then change independently. For example, if A contains `red` when B is cloned, writing `blue` to A must leave B reading `red`. B can inherit the old value without having a private copy at creation time. The linked buckets are COW peers.

Each key records the **logical generation of its last change**, the generation in which a client last modified its value. It must be comparable across participating nodes and distinguish writes on either side of a clone boundary. A physical move preserves it. A transaction number assigned by one volume cannot establish that order across nodes. This metadata introduces no client-visible content versions.

To clone A into B, create empty B, record the relationship in both descriptions, reference the shared placement map and atomically publish the new generation. Acknowledge after the required control confirmations. Partition concurrent writes unambiguously around the boundary. The work is independent of the number of source keys. It requires no scan, payload copy or bucket freeze.

| Situation | Required view |
|---|---|
| Local value | Return the local value. |
| No local value | Inherit only a value visible through the COW relationship at the clone boundary. Ignore later peer creations. |
| Overwrite or delete shared content | Preserve the old value for every dependent view that still needs it before changing this view. |
| Write an independent new key | No COW copy is needed. |
| Delete an inherited key | Record local absence so lookup cannot fall back to the peer. Keep this distinction only while the dependency needs it. |

All connected clones share one CUR and one NEXT map. Plan them as a unit, aggregate their range loads and count physically shared data once. Keep related accesses local. Detaching a clone removes its dependency on shared data. It may take multiple generations. For a chain A → B → C, detaching B must preserve what all three buckets can read. Use rebuild to copy any values still needed and remove a link only when no remaining view depends on it.

## 7. Storage and durability

### 7.1 Visibility and persistence

**A successful ordinary write guarantees visibility. Only a successful explicit `Sync()` guarantees durability on persistent storage.** Unsynced writes are persisted eventually during normal operation and may disappear after a crash. Structural consistency and atomic recovery always apply. RAM cannot promise survival after loss of its live copies.

`Sync()` fixes a boundary for preceding writes by the calling client to the bucket, including buffered writes and work on previous routes. The library collects proof from all affected owners or valid successors. Later writes cannot extend the boundary. A reconnect, queued replication, receipt from an obsolete boot or bare acknowledgement of acceptance cannot by itself prove persistence. Report failure if required evidence is unavailable.

After a successful sync, the covered state, metadata and necessary retry evidence must survive failures within the promised model, assuming the storage honors successful persistence barriers. A later complete mutation that survives recovery may supersede that state in normal order.

> **Example.** Write A, append B, sync successfully, then overwrite with C without syncing. After a crash the value may be AB or C. It cannot be A, ABB or a mixture of AB and C.

Frontends issue explicit sync for durability requests such as filesystem fsync, block FLUSH or FUA, and before acknowledging an S3 operation that promises persistence. An ordinary native write imposes no per-request persistence barrier.

### 7.2 In-place updates and recovery

HDD and SSD volumes use a **physical redo journal**. The journal records which bytes to write at which disk addresses. A *batch* groups changes that can be made durable together. Its *commit* records that the complete batch is ready for recovery. *Writeback* applies the recorded bytes in place at their normal disk locations (their *home addresses*). If power fails during writeback, recovery can repeat the writes from the journal.

- PUT_RANGE and successful range CAS update allocated bytes at their existing addresses. Reuse allocated space for replacements. Allocate additional space only for growth, writes into unallocated gaps or data needed by a dependent clone.
- Update existing index pages, allocation data and other metadata in place. When a page in the B+ tree index fills up, a split keeps the original page and adds only the pages needed for the split or a new level. Parent changes, allocation and root changes belong to the same recoverable structural update.
- Make the journal records and their commit durable before overwriting any home location needed for recovery. Protect the entire area that a partially completed disk write could damage, including neighboring data. Newly allocated data must be recoverable before committed references depend on it.
- A complete durable batch may satisfy sync before home writeback finishes. Retain recovery information until writeback is safe. Replaying a committed batch twice must have the same effect as replaying it once. Ignore incomplete batches. Preserve ordering across overlapping updates and address reuse.

Keep recovery capacity available independently of user allocations. A non-growing update that fits the reserved recovery budget must work on a full volume. Reject an operation before publication if it cannot be protected. Bound normal restart by recorded recovery work. Explicit repair or integrity checks may use resumable scans.

## 8. Security

### 8.1 Identity and authorization

Authenticate users and administrators by proof of private-key possession. Password derivation, private keys and bucket encryption keys remain on the client, including dashboard setup, account recovery and administration. The server must never receive or reconstruct these secrets. The server verifies the proof against the user’s public credential. A legacy password hash grants no login.

An access grant assigns permissions to a user on a bucket. Enforce authorization on every operation. A bucket connection grants no administrative or peer privileges. A node credential grants no ordinary user identity. Changes to accounts, sessions or bucket access control lists invalidate affected cached permissions and subscriptions. Revalidate access across redirects and reconnects. A move or clone cannot bypass access control.

| Permission | Operations |
|---|---|
| Read | GET, GET_RANGE, STAT, listing and subscriptions |
| Write | PUT, PUT_RANGE, TRUNC and CAS |
| Append | APPEND, including creation, without general overwrite permission |
| Delete | DELETE, independently of write access |

A request that wraps a mutation, such as `OBJECT_ACCEPTED`, requires the same permission as the mutation itself. Audit administrative decisions with actor, affected state and outcome.

### 8.2 Encrypted buckets

**Encryption is transparent to formats.** For an encrypted bucket the client library is the only layer that converts between plaintext and ciphertext.

| Layer | What it sees and does |
|---|---|
| Format | Uses the same GET, PUT, range, CAS and subscription operations as for an unencrypted bucket. It sees plaintext object IDs and values, including its own metadata. Offsets, lengths and comparisons refer to plaintext. |
| Client library | Encrypts the object ID and value before sending them. Uses the encrypted ID for routing. Translates ranges and conditions, decrypts results and notifications, and returns the original IDs and plaintext bytes. If it cannot obtain the key, it fails the operation. It must never fall back to plaintext storage. |
| Server | Receives encrypted IDs and encrypted values as ordinary key-value pairs. It applies the same access checks, atomic operations, placement, replication, clone and recovery rules to those bytes. It never interprets or decrypts them. |

Only encryption may widen a requested range to block boundaries. Return only the requested plaintext. When a write affects a partial block at either end, preserve the surrounding bytes with one CAS covering the entire aligned range.

**Key distribution.** The client generates the bucket’s AES key. To give another user access, an authorized client encrypts that AES key with the recipient’s public key. This encrypted copy is the *wrapped key*. Only clients may generate, wrap, unwrap, replace or exchange bucket keys.

The server enforces grants, stores the encryption flag and holds a wrapped key for each authorized recipient. It delivers that package to the recipient’s client, which unwraps it locally with the recipient’s private key. Changing a credential requires the client to rewrap the affected keys. The server cannot create a usable key package from an administrative permission alone.

The dashboard performs these operations in the browser. The integrated S3 endpoint must refuse access to encrypted buckets because it runs inside the server process.

## 9. Compatibility and acceptance

### 9.1 Boundaries

This document defines the target behavior. A client-compatible implementation also needs the versioned message encoding, authentication exchange, capability bits, status details and test vectors. Joining an existing cluster additionally requires the peer protocol. Opening existing media requires the volume format. Interpreting application data requires the corresponding format specification. Keep these references separate and version incompatible changes explicitly.

An unsupported capability must fail explicitly or use an equivalent negotiated operation. Do not silently weaken atomicity, authorization, encryption or persistence. Historical message layouts can constrain decoding without prescribing how new placement decisions are made.

### 9.2 Acceptance scenarios

| Exercise | Required observation |
|---|---|
| Write, read and conditionally edit an encrypted object through an unchanged format | The format sees plaintext. The server handles encrypted IDs and values through its ordinary operations. A grant carries only a wrapped AES key. |
| Delay an invalidation and attempt an edit based on stale bytes | CAS rejects a mismatch. A whole-object GET returns a consistent snapshot. The writer need not wait for cache eviction. |
| Lose the reply to APPEND, move the key and retry | One append and the original offset, or explicit uncertainty if proof has expired. |
| Race two range writes and a conditional update | A valid serial outcome, preserved unrelated bytes and no partial read. |
| Pause a copy, delete the key, then resume and restart | No resurrection. Unrelated requests continue. |
| Lose an owner during a read | Correct authorized fallback or a retryable result. No false absence. |
| Propose competing plans, partition participants and reconnect | One binding successor and one write authority. Unaffected groups progress. |
| Request three replicas on two eligible nodes, then add a third | Both configuration entry points reject the first request. Once admitted, the first write succeeds without waiting for bulk migration. |
| Race writes against a quota boundary | No overcommit or duplicate charge. Opening the bucket still works. |
| Clone, overwrite, delete an inherited key and detach a middle clone | Independent views remain correct. Clone creation does no key-proportional work. |
| Interrupt redo, a tree split, sync and home writeback at each boundary | Recover a consistent index and allocation state. Every confirmed sync survives under its promised conditions. |
| Observe an idle cluster, then saturate a disk or network link | No speculative bucket access. A measured bottleneck triggers planning from aggregates. |
| Revoke an active grant | Existing sessions and subscriptions cannot continue using cached authority. |

### 9.3 Decisions still open

These points need explicit agreement before independent implementations can rely on identical behavior. They do not relax the safety rules above.

1. **Range and truncate edges.** The proposed rule follows current read behavior. Return an empty range exactly at EOF and reject an offset beyond EOF. Agree on the wire status, zero-length corner cases and the result of TRUNC on a missing key.
2. **Retry evidence.** Specify the retention or release agreement and the wire representation of an indeterminate outcome after expiry.
3. **Failure guarantees.** Specify which failures each replication policy tolerates at write acknowledgement and at sync, including the evidence needed for safe authority recovery after an asymmetric partition.
