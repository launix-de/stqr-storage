# STQR — Architecture and Implementation Specification

**Target architecture for review · Go · 21 December 2026**

The name STQR alludes to *store* and SPQR. STQR provides a distributed object store
for databases, applications, file systems and virtual machines.

MUST, SHOULD and MAY indicate the strength of a requirement. OPEN marks an
unresolved detail. Implementation notes describe existing behavior and do not
override the contracts in this specification.

## Client operations

A client opens one bucket and addresses each object by its 32-byte ID. The
following tables list inputs in request order and show successful results.
For the binary encoding, see [§13.2](#132-primitives-and-common-envelope)
and [§13.5](#135-client-object-messages). For atomicity and retry rules, see §10.

### Open a bucket and locate an object

1. Authenticate (§16.1) and upgrade `GET /api/ws` with subprotocol `stqr.v3`.
   Set `X-STQR-Bucket` to the name or hexadecimal ID and `X-STQR-Format` to the
   client format. The response returns the canonical bucket ID in `X-STQR-Bucket`.
2. Send `HELLO(min_version, max_version, capabilities, client_name)`. For
   protocol 3 use `(3, 3)` as the version bounds. The reply contains the selected
   version, capability bits, node ID, cluster ID, membership and map revision.
   The binary envelope still starts with byte `1`. Use only negotiated extensions.
3. Contact the range owner directly. If ownership is unclear, ask a known
   node for the relevant map entry. Apply a committed patch on `301`. Follow
   `302` for this request only. During migration, start reads at NEXT and
   mutations at CURRENT (§6.4). Keep the mutation ID across redirects and retries.

| Request | Successful result |
|---|---|
| `PING(nonce)` | The same 64-bit nonce |
| `BUCKET_INFO(name)` | Policy including bucket ID, permissions and encryption information (§13.5) |
| `MAP_GET(bucket, object_id)` | Map patch covering the supplied ID, with NEXT when available |
| `BUCKET_STATFS(bucket)` | Used, total, free, available and quota bytes, plus a quota-limited flag |
| `BUCKET_OBJECT_LIST(ref, after?, limit)` | Up to `limit` entries (1–1000) in wire ID order, each with ID and length, plus an optional next cursor. Use a zero object ID in the reference. |

### Read and change objects

`ref` carries the bucket ID, object ID, map revision, owner epoch and runtime
ID. Use the wire object ID directly. For encrypted buckets the client encrypts it first (§16.1). Offsets and lengths are unsigned 64-bit byte
counts starting at zero. `?` marks an optional value. An omitted length
condition differs from an expected length of zero.

| Request | Effect and successful result |
|---|---|
| `GET(ref, condition?)` | Read one consistent snapshot. Return object info and bytes. |
| `GET_RANGE(ref, offset, length, condition?)` | Return info, actual offset, bytes read, total length and data. Stop at EOF. |
| `STAT(ref)` | Return object info alone. |
| `PUT(ref, pre, data)` | Create or replace the entire object. Return updated info. |
| `PUT_RANGE(ref, offset, pre, data)` | Overwrite the specified bytes in place, extending with a zero-filled gap if needed. Return info and the written range. |
| `APPEND(ref, pre, data)` | Append atomically. Return info and the starting offset assigned by the owner. |
| `TRUNC(ref, length, pre)` | Set the length, filling growth with zeros. Return info. |
| `DELETE(ref, pre)` | Remove the object. Return an empty success body. |
| `CAS(ref, scope, offset, pre, expected, replacement)` | Compare and replace atomically. Return updated info or `412` without any change. |

- **Object info** contains length, flags, runtime ID and layout version.
- **Read condition** compares an optional expected length and bytes at a
  supplied offset against the same snapshot used for the read.
- **Preconditions** comprise `expected_length?`, `absent` and an optional
  `compare(offset, bytes)`. For an unconditional mutation encode absent
  optional fields and set the create-only flag `absent=false`.
- **CAS scope** `0` compares and overwrites equal-sized ranges in place.
  Scope `1` compares the whole object at offset zero and permits a length
  change. Each byte string is limited to 1 MiB. See §10.6 for missing objects.
- **Data** belongs to the original object operation. The transport can
  stream a large payload without extra client operations. Use
  `CANCEL(operation)` to request cancellation. A lost response leaves the
  outcome uncertain (§10.3).

### Observe changes and sync writes

| Request | Effect and successful result |
|---|---|
| `SUBSCRIBE(ref, subscription, ranged, offset, length, resume?)` | Return subscription ID, cursor, info and data, then push changes. Set ranged for a byte window. Resume takes a prior cursor. |
| `INVALIDATE(ref, subscription, ranged, offset, length, resume?)` | Return the same initial snapshot, then send one payload-free invalidation and retire the subscription. |
| `SUBSCRIPTION_ACK(subscription, through_cursor)` | Acknowledge updates through the cursor without a response. |
| `UNSUBSCRIBE(subscription)` | Stop updates. |
| `OBJECT_ACCEPTED(ref, opcode, remaining_mutation_body)` | Return the mutation result and a commit mark in header 48. Encode the reference only once. |
| `BUCKET_SYNC(bucket, mark)` | Confirm a bucket prefix identified by the issuing node's boot ID and sequence. Return the confirmed mark. |
| `CONNECTION_SYNC()` | Confirm preceding operations on this connection. Return boot ID and receive cut. |

Only a successful explicit `Sync()` guarantees durability for covered writes
on persistent storage. The library must cover every affected owner connection
(§§10.8–10.9). A mutation ACK alone guarantees visibility. On `503`, retry
with backoff until service returns or the caller cancels. An unreachable
owner cannot establish `404`. See §13.2 for all statuses and §13.4–13.5 for
server pushes, capabilities and operations outside the ordinary bucket API.

## Architectural principles

STQR exposes the same bucket-based key-value API on a single node and across a
cluster. Every feature must preserve these six invariants.

1. **Availability.** A reachable server handles requests during rebuilds, recovery
   and peer outages. Each attempt returns a correct result, routing information
   or an actionable error within a bounded time. The server never waits for a
   failed node to return or for a rebuild to finish. If an operation depends on
   an unavailable node, clients keep retrying until that node returns or another
   authorized owner can complete the operation. Only the caller sets an overall
   deadline or cancels the operation (§14.1.1).
2. **Decentralization.** All nodes are peers. Clients connect directly to the
   range owner. They contact another node only when ownership is unknown or
   uncertain (§6.4).

   To agree on the next placement map (PM), the participating nodes select a
   coordinator for that round, usually the node that first detected the triggering
   event (§4.2). The coordinator collects their constraints and statistics.
   All bucket and placement changes pass through the common solver running on
   that coordinator. Only the solver decides where data belongs. Nodes execute
   independent differences between the current map (CURRENT, or CUR) and the
   target map (NEXT) in parallel.
3. **Progress per key.** The owner responds as soon as the requested result is
   correct. Unrelated replica transfers and migration work never delay a
   response (§10.5). Ordinary writes become visible atomically. Only a successful
   explicit `Sync` guarantees persistence of preceding writes on durable storage.
4. **Scalability.** Clients use known routes directly. The solver consumes
   incremental statistics. Connected copy-on-write (COW) buckets share placement
   maps. Idle clusters perform no speculative bucket accesses.
5. **Separation of responsibilities.** The server manages keys, volumes and nodes.
   Client libraries provide bucket access and encryption. Formats implement
   application semantics on top of those libraries (§2).
6. **Client-side encryption.** Formats see plaintext keys and values through the ordinary client API. For encrypted buckets the server handles only ciphertext keys and values. It must never receive or reconstruct a user’s password, private key or unwrapped bucket key. See §16.1.

Sections 11 and 12 are reserved to keep existing section numbers stable.
Sections 4.3 and 10.5 define replication and ownership transfer. Historical
wire fields and implementation notes introduce no additional requirements.

---

## 1. Goals, non-goals and constraints

### 1.1 Product goals

1. **Efficient storage across object sizes.** Typical workloads include column values and binary data of **2–250 KiB**. A dedicated storage format avoids a separate operating system file per object. Formats should split large values into **1 MiB objects** with a smaller final object if needed. Values **up to and including 3 MiB** may remain intact. STQR imposes no fixed object size limit. Extents, records and streaming keep CPU, memory, index, network and write costs low.
2. **Durability.** Ordinary writes are **eventually persisted**. A successful write makes the change visible but carries no crash durability guarantee. Only a successful, explicit `Sync` guarantees recovery of the caller’s preceding writes on HDD or SSD (§10.8). Later writes belong to the next sync. Devices must honor successful persistence barriers. RAM remains volatile.
3. **Atomic single-object operations.** Full and ranged writes, deletion, truncation, conditional updates and atomic append support journals and transaction logs. Range writes, range CAS and volume metadata updates reuse existing storage in place (§9.6).
4. **Single-node operation.** A single node and a single volume file suffice. Nodes can join later.
5. **Direct routing.** Clients use their learned map to reach the range owner. The coordinator stays outside the data path.
6. **Adaptive hash ranges.** Split and merge adjacent ranges based on actual byte counts and measured load.
7. **Generations.** Each scope has at most CURRENT and NEXT. Ownership moves independently per key (§4.3).
8. **Equal peers.** No node is a permanent master. Each coordinator serves one planning round.
9. **Multi-tenancy.** Placement groups define shared policies. Buckets have individual grants and quotas. Storage classes include HDD, SSD and RAM with optional RAM read caches. Erasure coding remains a future extension.
10. **HTTP and WebSocket.** The dashboard, administration, clients and peers use role-specific permissions (§13).
11. **Implementation and frontends.** STQR includes the Go server, Go, C, Rust and JavaScript client libraries, the FUSE client, the **Linux kernel driver (`kstqr`)**, the **Windows driver (`stqr-windows` using WinFsp)**, integrated S3, the block device library, QEMU/NBD support and the administration dashboard.
12. **Verification.** Unit, property, recovery, fault injection, load and stress tests include small volumes measured in MiB.

### 1.2 Non-goals of the first release

- STQR offers KV operations per key. Queries and transactions across multiple objects are supported.
- No distributed transactions across multiple objects/buckets.
- Own optimized FUSE/S3/block device libraries are the primary focus. Compatibility with external storage ABI/Wire drop-in is not a project goal. The integrated S3 endpoint initially includes PUT/GET/HEAD/DELETE and LIST, including prefix/pagination and range-GET. Multipart with cleanup/recovery, CopyObject/UploadPartCopy, bulk deletion, bucket queries, and current checksum/chunk signatures are part of the extended S3 scope.
- No guarantee of unlimited write availability in network partitions (consistency and durable ownership take precedence).
- Erasure coding, complex multi-reader cache coherence, and full POSIX semantics are initially **prepared**, but not a requirement for the first release.
- "Zero Overhead" is an **optimization goal**, not a state that can be literally achieved: authentication, framing, checksums, indexing, copy limits, and persistence all incur unavoidable costs.

### 1.3 Terms

| Term | Meaning |
|---|---|
| **Node** | An equal-rights STQR server process with a 128-bit Node ID and optional volumes. |
| **Volume** | Persistent file/raw device with STQR format or as a measured, volatile RAM pool; RAMCACHE is a separate, additional read cache resource. |
| **Bucket** | Isolated object namespace along with policy, usage statistics, and access rights. |
| **Object Key** | A unique, binary object key within the bucket. |
| **Object Address** | Bucket ID and stable 256-bit object ID. The object ID also determines the range even after a clone. |
| **Range** | Related hash interval, described by the **inclusive start value**; the end is determined by the next start value. |
| **Range-Group** | All locations/replicas/fragments/caches of the same range. |
| **Placement Map** | Versioned, sorted mapping of (Bucket, Range) to a storage policy and its locations. |
| **Generation** | Planned, controlled switch of placement and effective PG storage policy versions, including migration. |
| **Placement Group (PG)** | Central, versioned storage policy with Node/Volume mask, referenced by many buckets. |
| **Ownership Epoch** | Identification of the valid authority. Within the generation pair, the key's handover status determines the authority. |
| **CURRENT/NEXT** | Current authoritative placement generation and prepared target generation. |
| **Durable Replica** | Persistent copy that counts towards the guaranteed redundancy. |
| **Read Cache** | Optional, volatile or secondary copy that does not count towards durability. |

---

## 2. Architectural Overview

### 2.1 Data Path and Control

```text
Application / format → client library → owner → KV operation on volume
                            ↑             ↕
                     CURRENT / NEXT    replicas

Bucket change ─────┐
Topology change ───┼→ coordinator → solver → CURRENT/NEXT diff → nodes
Pressure or load ──┘       ↑                                      │
                           └────── incremental statistics ────────┘
```

The owner handles ordinary requests locally with the replica I/O needed for
that operation. The coordinator stays outside the data path. Short local
synchronization protects atomic access to a key. No storage lock spans client
requests or waits for network I/O. Slow peers cannot prevent the server from
receiving new requests or serving independent keys.

### 2.2 Distribution of Responsibilities

| Tier | Tasks | Limits |
|---|---|---|
| Server | Bucket Catalog, ACLs, Quotas, Atomic KV Operations, Subscriptions, Volumes, Nodes, Placement and Recovery | User data and format identifiers remain opaque. Physical moves preserve the bytes unchanged. |
| Client Libraries for Go, C, Rust, and JavaScript | Bucket Connection, Authentication, Encryption and Decryption, Map Cache, Routing, Retries, and Invalidations | For encrypted buckets, private keys and decrypted bucket keys remain with the client. |
| Formats | Names, Directories, Blocks, Metadata, Layout, Compression, Format Versions, and Migration | Exclusively via the Bucket API. No format-specific server commands. |

S3 is an integrated client within the server process. It uses the same Bucket API and the same permissions. S3 checksums remain at this level. The native wire protocol adds no payload checksums. Integrated frontends must never transmit private keys or decrypted AES keys to the storage server.

### 2.3 One path for all bucket and placement changes

The scope coordinator checks authorization and submits the requested change to the solver. This applies equally to the dashboard, direct API requests, bootstrap, recovery and changes initiated by other administrative commands.

| Modification | Solver Decision | Visible Result |
|---|---|---|
| Creation | Determine the permissible initial configuration, including replicas and guarantees | The bucket is writable as soon as creation succeeds. |
| Name, ACL, Lock Status, Initial format binding | Maintain existing configuration unchanged | Atomically publish metadata, invalidate affected caches and permissions. |
| Clone | Define a shared map and generation boundary | The new view is available after publication. |
| Quota, Policy, PG, Number of Replicas | Check feasibility and determine the target configuration | Confirm the valid desired state and display progress separately. |
| Detach, Delete, Drain, Failure or Bottleneck | Identify dependencies and necessary movements | Continue affected work, serve independent accesses. |

An empty difference requires neither optimization nor data movement.
Setting the initial format identifier represents a catalog change. Subsequent openings check the existing value locally. Standard KV operations do not invoke the solver.
An administrative lock expresses an access rule. Rebuilds, clones and quota changes must never use it to synchronize writes.

---

## 3. Node Identity, Cluster Join, and Leave

### 3.1 Configuration and Automatic Startup

```yaml
node:
  id: "92d6b5ef-c0ad-45ca-91f4-d731dc3e55ae"
  listen: ":7419"
  advertise: "http://192.0.2.10:7419"
  data_dir: "/var/lib/stqr"
auth:
  cluster_token: "<automatically generated cluster secret>"
  bootstrap_admin:
    username: "admin"
    public_key: "<public key supplied by the admin client>"
ram_bytes: 1073741824
peers:
  - node_id: "3ac67634-92fa-4338-a063-2beb89095e1b"
    url: "http://192.0.2.11:7419"
volumes:
  - path: "/srv/stqr/data.vol"
    class: ssd
    size_bytes: 1073741824
ramcache_bytes: 0
```

- The daemon manages Node IDs, volumes, peers, and local settings atomically. A new cluster receives a cluster token and the public bootstrap identity (§16.1). Existing cluster data is used upon joining. Credentials should not be stored in any placement map.
- `stqr` starts the daemon. Without an existing cluster identity, known peers, or `--connect http://host:port`, a new single-node cluster is automatically created; a separate `init` is not required.
- With a known cluster identity, configured peers, or `--connect`, the reconnection runs in the background. The node publishes its status and securely handles executable requests (§8.3.2). It does not create a replacement cluster if it cannot be reached.
- The dashboard/API can directly add volumes; validation/formatting/mounting and configuration saving are handled by the daemon (§8.2). A separate admin CLI or map agent is not part of v1.

### 3.2 Bootstrap, Join, and Re-entry

1. A new single-node cluster receives a cluster ID, Membership Epoch 1, and a persistent metadata store. New buckets start with a range of 0 on the local node.
2. `--connect` or configured peers trigger an authenticated `NODE_HELLO`/`JOIN`. Node ID and cluster ID are stable identities, while URLs are only contact addresses.
3. The seed pushes known membership/generation/policy states. All previous members confirm the join; the new node is only a member in the committed subsequent state and is only a valid storage target in the next placement plan. System/EVERYWHERE buckets are synchronized according to §5.6/§5.7 before their activation.
4. After a restart, the local control state is read and compared with the `RESUME_STATE` of the peers. This informs the peers, in particular, whether the node was a coordinator and which fragments/plan/cutover decisions were made. A missing in-memory memory is not a reason to re-elect.
5. A lost persistent control state is restored by matching peer claims before the node takes authority. If there are conflicting claims, the system waits and reports an administrative error.

### 3.3 Planned Exit and Internal Draining State

- A **Graceful Leave** can be requested at any time, even during an ongoing generation.
- When a node requests to be removed, it sets its **internal node state to `DRAINING`**. This is an informational message; existing placement, ownership, and valid requests remain effective initially. The state alone does not trigger redirects or an immediate change in ownership.
- The next **generation builder** receives this state along with load and storage statistics when collecting them (§7.1). It plans the emptying of the node and assigns it no new ranges, cache copies, or primary roles in the target plan.
- If a removal request is made during a planned or ongoing generation, it is flagged for the next regular planning cycle; the existing plan is not subsequently modified. If the node is unavailable, §10.5 applies; a membership change requires administrative approval.
- Once the node requesting removal has received the committed transition/replication plan, it performs existing operations under control. For ranges that have already been transferred or are no longer held locally, it responds with 301/302 and a valid routing hint (§4.3). It can continue to serve existing data under the relevant consistency rules.
- Once all required data has been safely transferred and all ongoing operations have been completed, it sends `GOAWAY` on all client connections with the reason `DRAINED`, the current map version, and alternative contact details, and closes the connections under control.
- `LEAVE_COMPLETE` is only confirmed after all authoritative and contractually required data/copies have been securely replaced or migrated, and the membership has been consistently adjusted.
- A **Forceful Disconnect** is a deliberate administrative decision to remove a node according to §3.5; a failure alone does not trigger it.
- A removal request can be made in any generation; its implementation is based on the next generation plan that builds upon it. If a safe target location is not available, the removal remains pending or requires explicitly authorized data loss/degradation policy.

### 3.4 Failure Domains

Node, Host, Rack, and Zone are optional, administratively defined failure domain tags. Replicas or EC fragments must be distributed across different failure domains according to the effective PG policy. This ensures that a node with multiple HDDs does not automatically provide host redundancy.

---

### 3.5 Shutdown Modes and Forced Disconnect

**The standard procedure for process/system termination is always `SHORT`:**
`SIGTERM`, `SIGINT`, `pm2 restart`/`pm2 stop`, and the normal shutdown of the Node-Linux system never trigger a drain. Data, placement, and membership remain intact. Requests use reachable, valid replicas or receive a limited retry response according to §10.5. Access to other nodes continues. `DRAIN` can only be requested through an explicit, authorized admin command or the dashboard. A drain that has already been requested by an administrator will be marked as pending after a process restart and will then be continued; the stop signal itself does not request a new one.

| Mode | Procedure and Effect |
|---|---|
| `DRAIN` | Initiate internal `DRAINING`, report reason for rebuild; next plan evacuates the node. After secure handover, including later subscriptions `GOAWAY`, close connections, and complete membership leave. |
| `SHORT` | Persistently announce maintenance state `PAUSED`, halt new local mutations, complete/flush ongoing commits, and shut down. Placement/Membership/Coordinator remain active. Remaining nodes respond according to §10.5. After starting `RESUME_STATE`, continue working. |
| `CLUSTER` | Members confirm the same shutdown ID, stop accepting new mutations, finish outstanding commits, flush control and data state and report `READY`. Send `STOP` only after every READY. Membership and placement stay intact. If delivery is partial, the remaining nodes stay paused and resend STOP on reconnect. |
| `FORCE_DISCONNECT` | Admin determines the excluded node(s), accepts the loss of all data exclusively available there, and confirms the new membership. No automatic timeout. Available valid replicas are added according to the new plan; unrecoverable ranges are marked as `LOST` and respond with a 410 instead of a seemingly empty 404. |

A shutdown order specifies the acceptance and progress status separately. Until the specified stop time, the control system remains accessible. Unresolved commits prevent an incorrect completion message.

---

## 4. Quorum, Coordinator Election, and Generation Flow

### 4.1 Persistent Control State

**Scope Rule:** Each data bucket belongs to exactly one rebuild authority scope:
if a PG is set, only this PG; otherwise, the global `NULL` scope.
The global rebuild does not plan or migrate any PG buckets. The reserved system PG
remains part of the global membership/metadata management. Global
membership/admin decisions still have a common sequence/hash chain;
they are separate from the independently progressing PG rebuilds.

Each PG has CURRENT/NEXT, its own persistent generation sequence, predecessor ID,
RoundID, a fixed set of participants, and its own worker. A generation counter alone
does not identify a round: records are bound to PG ID, membership epoch,
mask version, plan digest, and complete previous range boundaries/owner epochs.
Identical counters from different PGs are not in any order and are not added or replaced by a global maximum after a network split. These are
placement rounds, not object content versions. A run can implement limited sub-plans; the remaining reasons remain persistent for subsequent rounds.

ALL refers to the participants bound to a control decision from
membership and PG mask. When mask changes occur, old and new authorities
must be secured. A failure does not reduce this set. If a required
record is missing, exactly this decision remains open. The caller receives the status
according to §10.5. The valid map remains usable. Disjoint PGs can proceed independently.
ALL does not imply a general ACK rule for object operations.

Disjoint PGs require separate coordinator slots, peer processing, and workers,
even if they use the same node. Regular catalog changes order the
affected metadata changes without stopping bucket writes. The unchanged
quota bases and journal watermarks of other PGs remain, allowing their credits
and range transfers to continue. Membership changes, cluster shutdowns, and
authorized exclusions are explicitly global barriers; a drain request alone
does not require a global data I/O lock.

After Reconnect, persisted PG rounds and confirmed range transfers are automatically checked page by page. Each PG only maintains a complete, unbroken chain of predecessors. Conflicting records for the same PG are rejected. The combination of confirmed, disjoint range patches results in the common placement map; delayed child/parent records must be applied causally, regardless of their arrival order. An older overall snapshot cannot roll back a newer transfer.

The state is stored in a replayable control journal within the node data directory; not a transient dashboard object. Each snapshot/control record binds membership epoch, originating generation, RoundID, and the data's hash. Additional race/election states are only specified after stress tests. Control decisions have a monotonic sequence and the hash of their predecessor. A node never confirms conflicting decisions from the same sequence.

The persistent round state includes the participant set, unchanged inherited ranges, open rebuild reasons, and dependencies. The `needRebuild` flag alone is not sufficient.

The **own task as coordinator** is stored separately from the own participant slot, specifically before the first remote reservation. It binds RoundID, initial state, fixed participant group, and change type. After a local READY confirmation, the prepared system manifest reference and the public result response are saved, never user secrets. A crash before this stored preparation completion leads to a repeatable cancellation on **all** bound participants, even those without already granted reservations; their persisted cancellation prevents resurgence due to delayed messages. A participant that has already been committed cannot be cancelled. Once the preparation is saved, the same task is completed upon return. After ALL-APPLIED, the remote slots and finally the own slot are released; the coordinator only forgets the task after all permanent release confirmations. Completed participants retain retrievable confirmations, even if the coordinator leaves the membership. A later journal cleanup requires confirmed storage watermarks.

### 4.2 Event-driven coordinator selection

1. The first node within the relevant scope, which detects a trigger and is unaware of any ongoing round, presents itself as a coordinator using the `REBUILD_OFFER` mechanism. In most cases, it takes over the round. If a round is already in progress, the node informs its coordinator of the reason.
2. Participants send their statistics and state fragments to the known candidate. Only in the case of competing offers before binding, the lowest node ID among the candidates is used as a preference. Exactly one coordinator can be assigned to each scope and round. Once the round is completed, its role ends. Any eligible node can take over the coordination for the next round.
3. **The specific handling of competing offers, overlapping fragments, and the binding limit will not be algorithmically defined yet.** Initially, reproducible stress tests and measurements will be conducted, and only then will the race algorithm be designed. The previously defined exclusive GRANT/ABORT algorithm has been removed; there is currently no proven mechanism to prevent a double coordinator.
4. The test setup varies to include simultaneous triggers, broadcast/statistics delays, duplicates, interrupted and recurring peers, node ID distributions, and cluster sizes. The following are measured: conflict rate, time to a definitive coordinator binding, message/flush overhead, repetitions, and competing planning attempts. Baseline runs/instrumentation are used for measurement and are not a predetermined final selection protocol.
5. The security goals remain unchanged: no conflicting active plan, no duplicate write authority, no automatic coordinator change after binding, and safe recovery in case of crash. The implementation can only declare these goals as guaranteed after the design and verification of the chosen algorithm.

**First Measurement Unit:** `server/rebuild_race_test.go` simulates offers, preference changes, statistical fragments, duplicates, and pauses/returns with reproducible seeds and the codecs from `client/rebuild.go`. It counts potential competing bindings without actually granting authority to any candidate. The scheduler ticks are virtual time; real peer/network/crash measurements are still pending. The harness explicitly does not yet define any binding/selection algorithm. Measurement calls and baseline findings are in `docs/server.md`.

Broadcast is fan-out over peer connections, not a network broadcast. The below reserved selection/conflict messages are preliminary catalog entries; their field sequences can be changed or removed after the measurement phase. ALL-Plan/Cutover barriers refer to the bound participant set from §4.1/§4.3. A later online partial participant selection should not replace the existing secure PG binding due to a timeout.

### 4.3 Planning, migration and follow-up work

The following process applies **per scope**. "Maximum CURRENT/NEXT" means a current and a prepared state for each affected scope; multiple disjoint scopes can have such a transition simultaneously. A node can be a participant in multiple disjoint scopes. It holds separate persistent round states and rebuild reasons instead of a single cluster-wide coordinator slot. Membership/admin commits and global policy releases remain ordered according to §4.5. Keep the effective PG version for each range unambiguous until every affected range has migrated.

Only the scope's coordinator executes the common solver. Exactly four reasons set `needRebuild` and trigger a recalculation.

1. A policy or constraint changes.
2. The topology changes, including drain and detected node failure.
3. A volume reports space pressure.
4. A measured bottleneck requires relief (§5.3.2).

An open long-running operation continues work from the published plan. Without a new reason, the solution remains. A timer, a single timeout, or the completion of a copy does not trigger a search. In idle, the rebuild pauses.

The coordinator gathers compact aggregates, determines the complete NEXT map, and verifies the actual reservation needs with the participants. It publishes the pair atomically. The nodes process independent parts of the difference in parallel. New reasons are secured and summarized until processed. A switch from (41, 42) to (42, 43) requires that no operation still depends on map 41. Work can continue across the boundary. Neither the switch nor the cleanup should require a third active map.

#### 4.3.1 Replication through Placement

Both dashboard and server must reject infeasible configurations before applying them. Having three copies on two suitable nodes is also not permissible, even with multiple volumes per node. The existing configuration remains in place. The server independently validates direct API requests.

The initial assignment of an empty bucket contains all the necessary locations. From the first write, the replicas also receive the changes. There is no initial copy run. For existing data, the transition from [A] to [A, B, C] creates the missing copies. The transition to [B, C] only removes A when the new state is safe and no ongoing operation on A is required.

The data path maintains consistent mutations. The ordinary CURRENT/NEXT diff covers existing data, replacement and removal. There is no periodic replication worker. §10.5 regulates the timing of the response.

#### 4.3.2 Transfer per Key

The client and server know OLD from CURRENT and NEW from NEXT for each affected range. Only the server tracks which keys have moved. Unchanged owners directly handle requests. The write authority only changes from OLD to NEW.

| Operation | Procedure for Owner Change |
|---|---|
| GET | First, NEW. Only if the key has not yet been taken over, proceed to OLD. If OLD has already transferred it, proceed to NEW again. With stable pair and reachable nodes, a maximum of three owner requests. |
| PUT, PUT_RANGE, CAS, APPEND, TRUNC | OLD prioritizes the transfer of this key and prevents subsequent overwriting through import. Temporary redirect to NEW. NEW checks the condition and performs the operation exactly once. |
| DELETE | OLD deletes without payload transfer, ensuring the deletion against ongoing copies and refers to NEW. NEW completes the deletion. No resurrection after retry or crash. |

The handover appears atomic. The absence of a local entry alone does not prove absence. COW (Copy-on-Write), running copies, retry logs, and subscriptions must be included. A 302 only applies to the current request; a valid 301 updates the map. Neither range snapshots, catch-up runs, or bucket-wide write locks are part of the handover protocol.

### 4.4 Crash and Recovery

- In the event of a coordinator failure, peers maintain the round, plan, and progress. The last valid authority remains in effect. Critical operations continue to run. A timeout alone does not grant write authority.
- After reconnect, each peer pushes `RESUME_STATE`, especially the known coordinator role. The recovered coordinator reconstructs the common state from the journal and logs and continues the same round idempotently. Undelivered fragments/READYs/APPLIEDs are pushed again.
- An offline node that was previously not participating takes over the committed generations and logs in sequence after reconnect, before participating in new control decisions or rebuilds. Its unchanged placement and ownership epoch remain valid; independent object I/O on these unchanged authorities does not require a global rebuild barrier. Stalled rebuild reasons are reported again and can be implemented in a subsequent round.
- If the coordinator node is lost, only an explicitly administrative membership reset using `FORCE_DISCONNECT` can replace the blocked round. Existing binding cutover/commit states must not be reverted. Conflicts block the recovery path until resolved.

### 4.5 Membership and Administrative Control Changes

- Join/Leave: The existing membership fully confirms the transition, and the new member also confirms their initial state upon joining. Only then does epoch e+1 apply. A planned leave only ends after evacuation.
- FORCE_DISCONNECT: All **remaining** members confirm a new epoch, including the exclusion list, fencing/loss confirmation, and the last recoverable control state. There is no record of the excluded member; this is an administrative exception under accepted data loss, not a normal quorum failover.
- The global control sequence governs membership and catalog decisions. Bucket changes originate from §2.3. The control decision publishes the result of the solver and does not create a second plan. Only one decision is allowed per sequence. As long as necessary records are missing, the decision remains open, and the caller receives the status according to §10.5. A local volume addition reports a topology change. Only the solver assigns data to the volume.
- Revocation of permissions applies after the publication of the shared control decision; ongoing operations that have already been linearly authorized may end. New operations must check the new status. Exclusions require the additional external fencing from §3.5.

---

## 5. Buckets, Users, and Policies

### 5.1 Namespace and Hash

- A bucket has an immutable **128-bit bucket ID**, a name that can be managed by the administrator, and a policy reference.
- The native object address is `(bucket_id, object_id[32])`; **256 bits are considered unique object IDs according to the STQR definition**. SDKs can derive IDs from binary keys; identical keys in different buckets are independent.
- The stable object ID on the wire is the range key. For encrypted buckets this is the encrypted ID. Formats distribute IDs across the entire hash space. Neither the bucket name nor the bucket ID is used in deriving the ID. This ensures that keys retain their position even when cloning or renaming.
- Frontends store names and relevant metadata in regular objects as needed; the native disk/wire format does not require a complete key.
- By default, each bucket has its own **logical 256-bit hash space** (initially a range starting from 0), allowing policies and load balancing to operate independently. Empty buckets can share default maps internally; externally, the semantics remain bucket-specific.
- Buckets associated with COW retain their own namespaces and share their placement maps (§5.9).

### 5.1.1 Client-Side Bucket Format

Each bucket has a persistent, initially empty text field called `format`.
The first authorized opening sets the value specified by the client atomically in the cluster; subsequent openings check it. The server treats the format as an opaque, case-sensitive text (1–255 UTF-8 bytes without control characters or leading/trailing spaces) and still only knows about objects. Native clients without a format will be rejected with HTTP 400, while clients with different formats will be rejected with HTTP 409.
The provided FS, BD, and S3 clients specify `fs`, `bd`, or `s3` respectively; other clients can use their own strings, such as `memcp`.
There is no server-side list of allowed formats. Clone/COW handles the format; clearing a bucket does not reset it. The dashboard displays the format for each bucket, with "-" for unused buckets.

The removed disk management messages 0x011e, 0x011f, 0x203e, and 0x203f, and their capability 65536 remain reserved and are no longer offered.

`BUCKET_FORMAT_OPEN` (0x0120) opens a bucket on an authenticated admin WebSocket with an explicit format (`bucket:ID,format:Text`); this declaration is required before accessing objects. Peer message 0x10b0 coordinates only the authorized initial binding according to §2.3. If required participants are missing, the format remains unset and the setup can be repeated with 503.

The generic reference coordination `OBJECT_REFERENCE` uses opcode 0x0121 and Capability bit 18 (262144) separately; the format binding uses bit 17 (131072). Reference accesses also require the explicitly opened bucket.
This coordination does not define an application format and does not reintroduce remote dashboard disk management.
The explicit admin repair `OBJECT_REFERENCE` action 9 exclusively removes normal PINs from deleted accounts from the specified reference root object.
Active/inactive accounts, claims, and persistent dependencies remain intact.
The absence of an account is re-checked against the same current RAM index in the protected CAS; unclear or replicated responsibility is rejected with 503.
Non-admins are rejected with 403 before reading reference data. There is no normal volume scan and no time-based release. The binary format and software contract are described in `docs/reclamation.md`.

### 5.2 Bucket Configuration and Central PG Storage Policy

```yaml
bucket:
  id: "a3446c68-7593-4fda-a684-0da84b1e3737"
  name: "application-data"
  format: ""
  state: active
  placement_group: "b7446c68-7593-4fda-a684-0da84b1e3737"
  limits:
    quota_accounting: logical # logical | physical. Volume admission always uses physical bytes.
    metadata_reserve_ppm: 150000 # Estimated overhead for logical guarantees
    guaranteed_quota_bytes: 2TiB # Guaranteed capacity in quota_accounting units
    absolute_quota_bytes: 10TiB  # Hard limit in quota_accounting units, or unlimited
  access:
    users:
      - id: "user-17"
        permissions: [read, write, append]
  policy_version: 12
```

The placement group (PG) defines the minimum requirements. Allowing a higher number of copies for a bucket further tightens the requirement. Each change undergoes the same verification process (§4.3.1).

```yaml
placement_group:
  id: "b7446c68-7593-4fda-a684-0da84b1e3737"
  name: "hosting-db"
  version: 7
  storage_strategy: ssd  # hdd | ssd | ram | cache
  placement_mode: count # count | everywhere (one copy per eligible member)
  redundancy:
    mode: replication  # single | replication | erasure
    replicas: 3         # everywhere implicitly selects all eligible members
    ec_k: null
    ec_m: null
  read_acceleration:
    enabled: true
    cache_class: ramcache
    max_copies_per_hot_range: 4
    cache_bytes_budget: 8GiB
  failure_domains: [host]
  node_selection: all # all | list. The list applies the node and volume masks in §5.8.
  nodes: []
```

The PG defines storage class, placement, redundancy, failure domains, cache budget, and node/volume selection. The budget applies to all associated buckets. The bucket contains an ID, name, opaque format identifier, status, PG reference, quotas, access rights, and optionally a minimum number of copies. The map describes the effective allocation.

**Central Hosting Operation:** Hundreds or thousands of customer buckets can reference the same PG. For example, PHP files use the PG `hosting-php` and databases directly used by memcp, such as `hosting-db`. Each customer can have two buckets; alternatively, PHP files can reside in a shared bucket, while each database has its own bucket. A change to `hosting-db` applies to all databases associated with it, without requiring individual configurations. Different storage contracts are expressed through a different PG.

Administrators manage buckets and policies. §27 regulates limited self-management by users. The server checks each permission independently of the dashboard.

### 5.3 Policy Changes

The solver checks the desired PG version for all affected buckets, along with
COW dependencies, transition placement, and protected guarantees. An invalid change is rejected before publication. After successfully publishing the desired state, the caller receives confirmation, even if data is still being moved. When switching PG, old references and guarantees are retained, as long as they are needed. Exactly one write authority applies to each key.

| Status | Statement |
|---|---|
| `requested` | The desired state is permanently stored. |
| `migrating` | The rebuild adjusts the difference. |
| `fulfilled` | All required locations and guarantees are effective. |
| `degraded` | A promised property is currently impaired. The status indicates the affected area. |

None of these states universally lock a bucket. Each individual operation
determines the outcome according to §10.5. An ACL removal takes effect from the time of publication, regardless of
any ongoing activity.

#### 5.3.1 Two-Phase Target Map Construction

The planner first generates the required
range boundaries and layout requirements in a linear pass, including the necessary copies.
This step does not yet assign a target node or target volume. Pure logical
splits/merges remain separate from the subsequent physical placement.
If there are no existing entries, the previous authority remains protected. A replacement requires a secure source and the exclusion of a competing write authority.

Subsequently, a common greedy solver makes the placement decisions:
The range with the fewest remaining options is first determined.
PG-node/volume masks, storage class, replica/failure domain requirements,
physical space including transition requirements, individual bucket quotas, and
protected guarantees are hard constraints. Existing copies are
preferred; a new generation alone does not justify a payload shift.
After each decision, only the affected priorities and
capacities are updated. Repeatedly evaluating all
ranges after each move, and thus quadratic behavior, is not allowed.

Indexed binary heaps use contiguous arrays with at most two
integer entries per queue element and a logarithmic key change.
Capacity/quota thresholds only notify affected candidates. For
R ranges, V resources, and E explicit allowed range/volume options,
this solver should aim for O(R+E+V) memory and O((R+E) log(R+E)) scheduling;
the determination of payload/metadata costs is separately specified.

#### 5.3.2 Event-Driven Placement Improvement

A proven HDD or network bottleneck will trigger a rebuild even if the
policy and sufficient space remain unchanged. Throughput, latency, and
queue lengths distinguish bottlenecks from high, easily served loads.
A single measurement interval is not sufficient to trigger a solver run.

The coordinator improves an existing solution within a limited
computing budget. It aims to utilize as many existing locations as possible and weighs the
potential gains against the movement costs. Additional read copies require a
reserved bottleneck. Different thresholds for creation and deletion avoid
constant reversals.

A transformation can replace a location, swap Primary/Replica roles, or modify two assignments simultaneously. All Replica/Node, Class, Mask, Quota, Warranty, and physical Admission constraints remain strict. The amount of copy space is checked conservatively **before** releasing old copies. A valid
final state alone is not sufficient as proof of a feasible move sequence.
Exact byte sums are checked, even above 2^53 and when uint64
overflows; only soft evaluations use floating-point numbers.

Soft, modularly weighted criteria include:

- **Transfer:** Estimated actual payloads and receipts to be copied, relative to CURRENT; existing bytes at the destination are accounted for.
- **Future Moves:** Uneven physical allocation and predicted
  space shortage within a defined planning horizon. Copied bytes are not
  calculated as permanent application growth.
- **Traffic/Load:** Additional network copies, measured read/write load,
  as well as capacity-based Primary distribution. Missing measurement data are not
  treated as invented hotspots.

The solver evaluates related COW groups together (§5.9). It uses advanced aggregates. Estimates do not replace a firm reservation. Only a reserved move reads the keys to be transferred.

Primary/Replica roles are distributed across the ranges based on capacity.
With three equally sized nodes and three copies, the primary role rotates across the nodes; existing correct replica payloads remain in their place.
Missing copies or an HDD→SSD conversion are implemented through the same target map diff. A replacement copy is backed up before the old copy is removed.
Temporary physical copy requirements and additional final bucket accounting are separate: A replacement copy cannot double consume the bucket quota, but requires real space on the target volume.

### 5.4 Security and Quota Rules

- The server checks **every** request authorization independently of the client SDK.
- Permission bits: `read` (GET/GET_RANGE/STAT, SUBSCRIBE/INVALIDATE/UNSUBSCRIBE), `write` (PUT/PUT_RANGE/TRUNC/CAS), `append`, `delete`, optional `manage` only for admins. `APPEND` can create a missing object with append rights without granting general overwrite rights.
- Admin commands require the admin role; node commands require the cluster role.
- Volumes always calculate **physically**, including index, journal, alignment, arenas, checkpoints, and GC/migration reserves. Bucket quotas can be managed logically or physically; §5.5 defines admission and reservation.
- Credentials and `CLUSTER_TOKEN` are never part of the publicly available placement map.
- Bucket deletion is initially tombstoned/locked, then securely and asynchronously removes data; avoid accidental immediate deletion of data.

### 5.5 Quotas, Physical Capacity, and Reservations

- **Volume/RAM Pool Admission is always physical.** New payload/extent bytes, metadata/index, record headers, alignment, append pre-reservation, checkpoint/dedupe changes, and temporary copy-on-write/replication/GC needs are required. Even if the logical length remains unchanged, an overwrite may require space. Full volumes return **507**, even if the logical bucket quota is still free.
- Bucket accounting is configurable: `logical` counts the logical object length (excluding multiple counts of replicas), and `physical` counts the physical bytes attributable to the bucket, including all required disk/RAM copies, as well as index/arena portions. Shared metadata is deterministically accounted for in proportion; free operational reserve is not a bucket usage load.
- `guaranteed_quota_bytes` G is a guaranteed quota, and `absolute_quota_bytes` A is its hard usage limit; A can be `unlimited`. For finite A, the condition `0 <= G <= A` must hold. When setting up/increasing G, it is physically reserved, taking into account the class, replica factor, and failure domains; if this is not possible, the change is rejected atomically with **507**.
- In physical accounting, the physical allocation is derived from the payload requirement according to the policy, plus the configured estimated metadata/alignment/arena surcharge (`metadata_reserve_ppm`). Minimum object count/Tiny-append profiles may require additional reserves. An estimate is not a mathematical guarantee for arbitrarily unfavorable metadata requirements: if the actual requirement exceeds the reserve, admission is rejected with 507, and the insufficient allocation is clearly indicated. A predefined workload profile or physical accounting enables more reliable allocations.
- Unused **physical** reserves from other buckets remain protected. HDD replicas may be covered by §7.4 on SSDs; SSD replicas never on HDDs. Capacity is checked based on the suitable volume/failure domain, not solely as a cluster-wide sum.
- Before each mutation, logical growth and **all newly required physical bytes** are reserved. Any outstanding parallel reservations are taken into account. A partial success with 507 will prevent double-counting; failed operations release reservations. Overwrites must be protected against partial or incomplete changes that may become visible or incomplete after a crash, using the physical redo/recovery journal; a historical object copy is not required.
- DELETE/TRUNC reduces logical usage after commit, and physical usage only after actual secure release. These protected G-reservations are therefore not freely consumable as spare space. SSD fallback, migration, and garbage collection should also not consume them.
- Distributed allocation separates **physical node/volume quotas** and, in addition to logical accounting, **additional logical growth quotas per bucket/primary**. The sum of already used and still available logical quotas must not exceed A. Replication consumes the logical quota only once, while physical quotas are consumed on each copy. Nodes reserve locally within both limits; quota transfer is a controlled decision, and migration transfers any remaining quotas without double allocation. Physical reservations alone do not guarantee a hard logical upper limit.

### 5.5.1 Quota Check Times

- When writing, the owner checks for logical growth and any physical allocation, including parallel reservations. Retries are counted once.
- When making configuration changes, the solver checks the proposed usage against remaining quotas and permissible capacity. A reduction must not violate existing guarantees or double the use of old quotas.
- When opening a bucket, no quota check is performed. When restarting, counters and reservations are taken from checkpoints and confirmed journal changes.
- When executing, the target checks the actual space. Temporary copies occupy physical storage without doubling the logical usage.

### 5.6 Placement Mode

- **`placement_mode=count`** uses the configured number of replicas. **`placement_mode=everywhere`** means a complete copy on every member node allowed by the PG node mask, including nodes without previous bucket placement. Offline nodes remain required as long as their membership or effective PG assignment exists; a timeout does not reduce the set. A volume suitable according to the PG volume mask must be available on each such node. The system PG includes all members. This is the explicit representation of "replication=infinity", no numerical overflow/Sentinel in replicas.
- EVERYWHERE has a unique write authority per key. A join or leave changes the target set via the solver. For reads and writes, §10.5 applies.
- EVERYWHERE can be combined with HDD, SSD, and RAM; CACHE remains reserved for later. Each node needs the appropriate storage class (HDD can use SSD). The global physical accounting counts all copies; the logical bucket usage remains only once. EC and EVERYWHERE are not combined.

### 5.7 System Bucket and Account Data

**Catalog and Bootstrap (initially specification, not bucket management in the current volume order):**

- In the replicated system bucket, each bucket contains its own object with its complete configuration, including the storage schema and administrative revision. Account records contain public credentials. Passwords and private keys remain on the client.
- A separate bucket list object contains only the **sorted 256-bit object hashes** of the bucket configuration objects, without any embedded configurations. The sorting is lexicographical based on the 32 hash bytes; duplicates are invalid.
- The system bucket and the entry point of the bucket list object require fixed, catalog-format-bound IDs, so that the catalog can be found without having to load it first. When creating a new cluster, first write the configuration object of the system bucket, then publish the initial list with its hash. New bucket configurations are persisted before being added to the list; the catalog switch must be atomic and resumable. The precise multi-object recovery is specified before implementing bucket management.
- When resuming, continue the catalog from checkpoints and journal. Missing records do not allow the creation of an existing cluster or the release of resources under suspicion.
- The automatically created **admin volume is a dynamically growing file volume**, not a fixed system partition. It starts at **1M** by default and, among other things, stores accounts and later the bucket catalog. The configured size is only an initial size; necessary growth occurs automatically, limited by the actual available physical space. Automatic file growth is not allowed for block devices.

- The reserved system bucket has the format **`admin`** (Bucket configuration schema 2). The value is only valid for its fixed system bucket ID; normal clients cannot bind to it or use it to convert a normal bucket into a system bucket. Existing empty format specifications are displayed as `admin` after validation of the original configuration bytes/hashes during restart; old, confirmed manifest hashes remain valid, and the next regular system metadata publication stores the explicit format. The dashboard displays the system bucket as `admin` without modification or file system sub-menu. Internal system object access remains normal raw object operations.
- The persistent system bucket contains public account keys, roles, ACLs, wrapped bucket keys per access grant and catalog data. The bootstrap follows §16.1. Required control information comes from the last valid checkpoint and the journal.
- Changes continue to persist normal system objects and then publish a complete, immutable RAM image. Private admin drafts and inactive cluster proposals do not change the valid RAM state. A failed persistent write operation cannot reveal new accounts or permissions; successful changes revoke old sessions and permissions as before. Control decisions can reference content digests and the identifiers of their control transactions; they do not replace the system bucket as the authoritative storage. A valid local system replica allows authentication even when the primary is missing.
- The cluster token from the local configuration enables node authentication before taking over the system bucket copy; further user authentication is only unlocked after synchronized takeover. Each joining node must obtain the system bucket. The bootstrap copy is an explicit exception to "new nodes only in the next regular storage placement"; all other EVERYWHERE buckets must be synchronized to the new member before activation.
- The daemon automatically creates its own **dynamically growing admin file volume** in `VOLUMES_DIR/admin` and makes it visible in Config/Stats. `system_volume_bytes` is exclusively a configurable initial size, not a limit. No additional init/format step. Restart uses its existing header and does not blindly overwrite damaged account data; a block device does not automatically replace this growing file volume.
- The server invalidates all affected sessions and cached permissions when a permission change is published.

---

### 5.8 Placement Groups and Volume Filters

In STQR, a **Placement Group (PG)** refers to a central, versioned storage policy, including a placement mask (§5.2). Each bucket references exactly one PG. Node selection can be unrestricted (`node_selection=all`) or use an explicit list of allowed nodes (`node_selection=list`); an empty explicit node list does not allow any node. The selection of data volumes for each listed node can be restricted. An unrestricted mask still means a central PG storage policy, not the absence of a PG. For easy setup, a standard PG with unrestricted data volume selection exists. The mask determines permissible destinations; the remaining PG settings and bucket quotas also apply. The node list alone does not require a copy on each listed node.

Each volume filter entry has an explicit mode and a list of stable volume IDs:

| Mode | Allowed volumes for the listed nodes |
|---|---|
| **All** (`all`, Standard) | All other suitable data volumes; no list filtering. |
| **Blacklist** (`blacklist`) | All other suitable data volumes except for the listed volumes. |
| **Whitelist** (`whitelist`) | Only the listed, other suitable data volumes. |

An empty blacklist excludes no volume; an empty whitelist excludes all volumes. Newly added volumes are generally permitted under "All" and "Blacklist," but only after explicit inclusion in the whitelist. The "All" list is not effective. A lack of space or an offline state allows for operation outside the mask. Changes follow the Desired-/Effective- and NEXT generation model (§5.3); for offline placement and pre-booked rebuild reasons, §4.3 applies. The reserved system bucket retains its cluster-wide EVERYWHERE placement.

**System Data and Bootstrap:** The system bucket also references a PG. The EVERYWHERE policy of its system PG continues to define a copy on each required node; the PG selects the specific, persistent metadata volume using stable volume IDs from the whitelist. There is no separate runtime rule "Bucket ID system ⇒ physical admin volume." The local volume configuration only provides the minimal bootstrap anchor for reading the PG and system objects. Subsequently, the persisted effective masks apply. A missing node entry, an empty whitelist, or a conflicting bootstrap/PG state results in a halt, never in a fallback to another volume. New members require their metadata volume entry before activating the system copy. The cluster-wide PG update follows the same control/generation barriers as other placement changes.

PG descriptions are maintained as normal system objects with a stable Group ID, Name, Revision, and immutable Storage Policy versions. Each version contains all storage settings from §5.2, including `node_selection` and `nodes`; a node entry contains `node_id`, `volume_filter` and `volumes`. The shared target version and any still-effective previous versions remain addressable in parallel (§5.3). The bucket stores its `placement_group` ID and the separate Desired-/Effective references. Object clients do not require the complete PG mask; existing object/policy response bytes are not silently extended. The administrative PG editor/message interface is versioned separately. The volume and quota selection path must use the currently effective PG version and the same effective mask.

**Dashboard:** The bucket provides a PG selection, including the default PG. Storage class, replication, and cache settings appear there as values derived from the PG; they can be centrally modified in the PG editor. This editor also offers the "All / List" node selection. In "List," each node entry has a dropdown **"All / Blacklist / Whitelist"**. Only in **Blacklist** or **Whitelist** does the editable volume list with **Add** and **Remove** appear; in **All**, it is hidden. Volumes are selected with a readable label and stored using their stable ID. Volumes that have already been selected remain visible and removable; their unavailability does not change the filter. This describes the intended PG expansion, not already implemented dashboard features.

**Add a volume and supplement existing filters:** When adding a data volume, the form also displays the existing PG/node entries with an explicit blacklist or whitelist mode, whose node the new volume belongs to. The selection is labeled by PG and node and offers a checkbox for each target list. Entries with the "All" mode do not require a checkbox; other nodes' lists must not contain foreign volume IDs. For each selected target list, the stable ID of the newly added volume is recorded. The selection does not change the list mode: inclusion in a whitelist allows the volume to be included there, while exclusion from a blacklist prevents it. Without a checkmark, the respective list remains unchanged; the normal rules for new volumes still apply.

The selected list additions are considered before the first placement assignment to the new volume. Volume creation and necessary PG control changes follow their respective commit paths; the interface must not report a partially completed operation as fully successful. Volumes that have already been successfully created remain visible in case of an error; missing list additions can be repeated without creating a new volume. If a required PG change is still pending, the new volume remains locked for new placement assignments until it is completed.

### 5.9 Copy-on-Write and Shared Placement

A KV entry carries the rebuild generation of its last logical write.
It is comparable within the common scope across the entire cluster. Replication, garbage collection and physical moves preserve this generation. The local transaction number of the volume
has a different meaning. There is no history of regular object versions.

When cloning, the coordinator publishes the empty target, both links,
the common map, and the new generation boundary atomically. An already created
empty target is allowed (§27). After confirming these metadata, the
clone is usable. The effort does not depend on the number of keys. Parallel
writes are clearly before or after the boundary. Publishing
does not require inventory, payload copy, or bucket-wide write lock.

Example with boundary 43 between A and B

| Access | Result |
|---|---|
| B has a local value | B provides this value. |
| B has no local entry | A value accessible via the connection from Generation 42 or earlier is visible. A value that only appears from Generation 43 onwards remains invisible. |
| A replaces or deletes an inherited shared value | The old view of B is retained locally if needed before the mutation. |
| A writes a new key | B does not require a copy. |
| B deletes a solely inherited key | B must suppress fallback to that key in A. The representation of this local absence remains open. |

All connected buckets share CURRENT and NEXT, as well as their generation space.
The solver sums per-range load and growth across the group and counts shared physical allocations only once. Co-placement keeps COW lookups local to a node. Each link on an inheritance path has its own generation boundary. A change of scope must not compare independent PG counters.

Detach runs as a resumable task within the regular rebuild process. In A → B → C, the views of A and C are preserved when B is detached, including overwritten and deleted keys. Only after all dependencies have been removed can connections and storage be released.

## 6. Placement Map: Binary Model and Ranges

### 6.1 Hash Space and Start Boundaries

The hash space encompasses all `2^256` values from `0` to and including `2^256-1`. The map stores **only range start values**; an entry is valid from `start` up to, but not including, the next higher start value. The last one implicitly extends to `max256`. **No 257-bit end value is required.**

Lookup per bucket: binary search for the **largest `start <= hash`**. Servers maintain each published map in a sorted and immutable manner as a **contiguous RAM memory area**; headers and locations are addressed via offsets. A new buffer is fully validated and atomically published, while old readers maintain their references until the end. Clients maintain a **segmented partial map** as described in §6.4.

### 6.2 Desired Flat Representation and Normalized Representation

The preferred compact representation allows for multiple identical starts:

```text
(bucket_id, from, mode/role, node_id [, fragment, policy_id, flags])

bucket A, 0000, PRIMARY,      node-1
bucket A, 0000, REPLICA,      node-2
bucket A, 0000, REPLICA,      node-3
bucket A, 8000, PRIMARY,      node-2
bucket A, 8000, READ_CACHE,   node-4
```

**Semantics:** A maximum block of identical `(bucket_id, from)` values constitutes a **Range-Group**. The first logical group entry defines a single, consistent `policy_id` and the `ownership_epoch`; all locations possess unique roles/fragment indices. The `PRIMARY` role is active exactly once per writable range. For EC, there exists a unique coordination/write authority independent of `DATA_0`.

To enable efficient local access, the internal, immutable server-RAM map uses two arrays within the same contiguous memory area. The serialized transport format is separately defined in §13.3 and is decoded when loaded into this representation:

```text
RangeHeader[]:
    bucket_id, start_hash[32], policy_id, location_offset,
    location_count, ownership_epoch, state, runtime_id
Location[]:
    node_id[16], role, fragment_index, flags
```

The flat triple view can be deterministically reconstructed from these arrays. This means that `policy_id` does not need to be repeated in each replica location.

### 6.3 Scale

With **1 PB** of logical data and **10 GB** per range, there are approximately **100,000 ranges**. The basic entry `(start: 256 bit, node: 128 bit)` requires 48 bytes: **4.8 MB** per generation, **9.6 MB** at two generations. With `(from, to, node)`, it would be 80 bytes and **8 MB** or **16 MB**. **Not 16 GB.** Replicas, policies, epochs, and buckets increase the actual size; even then, the map remains small for many deployments. The values mentioned are decimal sizes and are only rough data estimates.

### 6.4 Adaptive Partial Client Map

- Version 1 does not require a Map Agent. A client starts with an empty map or exclusively with dummy areas marked as **UNKNOWN**, and must have at least one contact address. For an unknown hash, it can optimistically contact a known node.
- If the responsibility is incorrect, this node pushes an authenticated **MAP_PATCH** and provides a 301 redirect along with the same patch in the subsequent header. The double transmission is idempotent; an additional Map-GET round is not necessary. The patch includes complete range groups, including explicit segment boundaries, policy, locations, membership/placement version, and ownership epoch.
- The client only replaces the covered area of its segmented map. Uncovered areas remain unknown; the last learned range must **not** accidentally be interpreted as max256. `end_exclusive` is optionally encoded in the patch with a separate `to_end` bit for the end of the hash space. For split/merge, the patch contains the complete replacement partition of the specified interval.
- Within the same membership, all overlapping sub-areas are merged separately: the higher confirmed `owner_epoch` wins, regardless of the map revision of another scope. If the owner, runtime, and range boundaries remain unchanged, a higher `policy_version` can update the policy. Otherwise, the same contradictory information only applies to the UNKNOWN area; other parts of the same patch are still taken over. `map_revision` is a notification of the latest entry, not a global total order of disjoint rebuilds. An old overall snapshot must not roll back to a newer handover or block new information for other areas. The client's map learns routes; the server-side authority still requires validated handover proofs. A newer committed membership discards old client segments; patches from older memberships are ignored.
- Servers can actively push relevant patches to connected clients. An explicit `MAP_GET` is only an optional pre-loading optimization. Patches do not contain foreign bucket rights or secrets.

### 6.5 Splitting

- Only **binary halving of the hash range**, mathematically precise to bit/prefix boundaries.
- **Splitting alone does not cause payload migration**; both child ranges can initially belong to the same location group.
- Actual `live_bytes`, `objects`, `read_ops`, `write_ops`, `read_bytes`, `write_bytes` are determined before and after the split.
- Split based on capacity or load; size heuristics, e.g., `target=4 GiB`, `split_trigger=8 GiB`, with hysteresis and exceptions for hotspots.
- Hash range ≠ data volume. Halving does not necessarily create the same number of bytes; statistics must actually be measured or derived from the local index.
- A single hot object can be isolated through repeated splits, but not distributed within the same object through range moves; this requires read caches/chunking.
- For splitting based on formats, the recommendation from §1.1 applies, including the exception up to 3 MiB. FS and block device use data objects of up to 1 MiB. This limits the smallest movable data unit, not automatically the size of a range. Split decisions respond to actually measured size **or** traffic; repeated splitting allows a problematic object to be isolated from cold neighbors. The split creates additional placement options without requiring a move itself.

### 6.6 Merging

- Adjacent ranges **CAN** be merged; for a pure binary prefix tree, a merge is only possible initially with compatible sibling ranges. Larger contiguous free spaces are built up through repeated sibling merges.
- **At least adjacent, compatible empty ranges** should be merged as much as possible; a range is only "empty" when there are no remaining live data, necessary tombstones, snapshots, or open migration states.
- Merges are a **generational decision**. They may require new data ownership and copying if the merged ranges have different nodes.
- For non-empty ranges, the planning process prefers the node that already holds the majority of the bytes of the subsequent range (**minimal copying effort**), provided that capacity, failure domains, policies, and I/O load allow.
- A merge and split can be prepared as logical map changes before a subsequent migration is necessary; physical segments do not need to be reorganized immediately.
- Small, hot sibling ranges with identical locations/layouts are preferred to be merged without copying. Size and load hysteresis prevents merge/split oscillations; a currently isolated hot spot cannot be immediately merged back with its cold neighbors. This granularity planning is separate from the subsequent budgeted allocation improvement.

### 6.7 Range Policy and Locations

| Role | Significance | Durable? |
|---|---|---|
| `PRIMARY` | Authoritative/Coordinator of a replicated range | Yes, if on a Persistent Volume |
| `REPLICA` | Complete copy according to the effective Placement Group (PG) strategy | HDD/SSD: persistent; RAM: Duration of the process with Replica Restore |
| `EC_DATA_i` | Encoded data fragment `i` | Yes, according to the defined EC profile |
| `EC_PARITY_i` | Parity fragment `i` | Yes, according to the defined EC profile |
| `READ_CACHE` | Additional, fault-tolerant or volatile read copy | **No**, does not count as redundancy |

The replication factor, EC parameters, base storage class, and read cache budget are **central PG policies**. The bucket references the PG. The range map describes the **specific** locations, layout versions, and effective PG ID/version relationships. If policies are changed, NEXT may already contain a new layout, while CURRENT remains the primary reference.

---

## 7. Real-time Statistics, Balancers, and Hotspots

### 7.1 A Unified Statistics Snapshot

Each volume operation incrementally updates the relevant counters.
Utilization, free space, object count, growth, throughput, and latency are tracked
by volume, bucket, and range. Node- and client/user aggregates provide
network load and access proximity. Time-weighted averages smooth out peak loads.
Persistent counters leverage existing transactions and checkpoints without
requiring an additional synchronous write operation per counter.

The dashboard and solver utilize the same filtered statistics source. Before a
planning session, the coordinator only receives the necessary aggregates. Normal accesses,
start, monitoring, and planning do not trigger KV scans or complete metadata scans. Object lists are never transmitted for planning purposes. A dashboard subscription does not justify an inventory. Specific recovery, scrubbing, and administrative tasks can be limited and resumed as needed.

```go
type ID [16]byte
type ObjectID [32]byte
type StatsFilter struct {
    Scope uint8                 // LOCAL=0, CLUSTER=1
    Nodes, Volumes, Buckets []ID // Empty selects all permitted entries
    IncludeRanges bool
}
type IOStats struct {
    Ops [6]uint64      // READ, PUT, APPEND, DELETE, TRUNC, CAS since BootID
    LogicalReadBytes, LogicalWriteBytes uint64
    PhysicalReadBytes, PhysicalWriteBytes uint64
    Errors, InFlight, Queued, Flushes, FlushNS uint64
    LatencyNS [6][3]uint64 // Per-operation p50, p95 and p99 over WindowNS
    LatencySamples [6]uint64
}
type VolumeStats struct {
    ID ID
    Path string
    Class, State uint8
    CapacityPhysical, AllocatedPhysical, ReclaimablePhysical uint64
    PayloadPhysical, MetadataPhysical, ArenaUnusedPhysical uint64
    GuaranteedRemainingPhysical, InFlightReservedPhysical, OperatingReservePhysical uint64
    AdmissionFreePhysical uint64
    Health uint8
    IO IOStats
}
type RangeStats struct {
    Bucket ID
    Start ObjectID
    PrefixBits uint16
    Volume ID
    Role, State, ActualClass uint8
    RuntimeID ID
    OwnerEpoch, ObjectCount, LogicalLiveBytes uint64
    AllocatedPhysical, MetadataPhysical, ArenaUnusedPhysical uint64
    TombstonePhysical, MigrationPinnedPhysical uint64
    CacheBytes, CacheHits, CacheMisses uint64
    SubscriptionCount, HandoffPending uint64
    IO IOStats
}
type BucketStats struct {
    ID ID
    Accounting, Strategy uint8
    LogicalBytes, AttributedPhysical, ObjectCount uint64
    Guaranteed, Absolute uint64
    AbsoluteUnlimited bool
    GuaranteedReservedPhysical, CacheBytes uint64
    IO IOStats
}
type StatsSnapshot struct {
    Schema uint16
    Node, BootID ID
    Sequence, CapturedUnixNS, WindowNS uint64
    MembershipEpoch, Generation, MapRevision uint64
    NodeState uint8
    NeedRebuild bool
    ReasonBits uint64
    Coordinator ID
    Round RoundID
    CPUTimeNS, ResidentBytes, NetReadBytes, NetWriteBytes uint64
    IO IOStats
    Volumes []VolumeStats
    Buckets []BucketStats
    Ranges []RangeStats
}
```

**Units of Measurement:** All capacities within the volume are physical bytes. `AllocatedPhysical` includes the entire occupied space, including reclaimable, metadata, and unused arena portions; these are subsets, not to be added to each other. Free physical bytes are `CapacityPhysical - AllocatedPhysical`. `AdmissionFreePhysical = max(0, free - GuaranteedRemainingPhysical - InFlightReservedPhysical - OperatingReservePhysical)`. The three reserves are disjoint; already allocated arena bytes that have been reserved are not deducted a second time. Shared metadata/GC are recorded separately within the volume, even if the sum of assigned range bytes is smaller.

Logical bytes in a bucket and range within a node snapshot count local copies and **must not be summed** when aggregating the cluster: logical usage/number of objects per range is only taken from the valid primary. Physical usage across all authoritative/replicated HDD/SSD/RAM locations is summed; caches must be kept separate. If the primary is unknown/missing, the last known value is displayed with `STALE`, not replaced with zero. The aggregator derives STALE from CapturedUnixNS/BootID and connection status; STALE is not an exclusion/failover signal.

### 7.1.1 Binary Format, Push and Fragmentation

- Wire layouts are **not** the Go memory layout: Fields are encoded in the order shown in §13.2 using primitives. `ID=16 Byte`, `ObjectID=32 Byte`; `uint64=LE-u64`, `uint16=LE-u16`, bool/u8 each one byte; string=`Text`; Slice=`Vec(T)` with count-varint, fixed arrays without count. RoundID is defined in §13.3. `Schema=1`.
- `STATS_GET(filter)` provides a single snapshot. `STATS_SUBSCRIBE(filter, interval_ms=3000)` sets up a push subscription; the daemon pushes immediately and then every **3 seconds** `STATS_SNAPSHOT`. The dashboard subscribes once and renders these binary data; it does not poll every 3 seconds via HTTP. `STATS_UNSUBSCRIBE` ends the stream.
- When `Scope=CLUSTER`, the called daemon sets up corresponding peer subscriptions, aggregates based on Node/BootID/Sequence, and forwards individual snapshots along with stale status to its dashboard. Multiple recipients share a collector; filtering/ACL occurs before delivery. Any missing peer snapshots remain visible as stale, without membership changes.
- For the election, each member sends the **same** snapshot bytes as `STATS_FRAGMENT` to the known candidate **after REBUILD_OFFER**. Additional fields bind RoundID, Snapshot Digest, PartIndex/PartCount, and local pending Admin/Volume states. The fragment replaces an explicit request round; NodeState contains, in particular, DRAINING/PAUSED.
- Large snapshots are split into pieces of up to 1 MiB after encoding. The digest and SnapshotSequence bind the entire byte sequence. Only after all validated parts does the election fragment count as complete. Dashboard snapshot fragments are also fully assembled before a new rendering state is activated.
- Cumulative I/O counters apply to each BootID. Rates are derived from deltas/time; new BootID, missing samples, and counter overflows do not create negative throughput. Per-operation latencies come from the measurement window; without samples, the dashboard shows "—". EWMA/Hysteresis/Cooldown limit rebuilds; child range estimates come exclusively from RAM aggregates or proportional hash widths; a planning tick may not read any indices for this purpose.

### 7.2 Balancing Goals

**The existing valid placement is the starting point, not uniform target distribution.** A published map allows data to remain in its original location. Differences in hash shares, absolute free bytes, or percentage utilization alone do not justify migration. In particular, new nodes/volumes and increased masks should not automatically trigger the redistribution of existing payloads if there is sufficient free space. A PG/Policy version can be effective without payload I/O if all existing locations already meet the new requirements.

Planning should be carried out in the following order:

1. **Mandatory Constraints:** Obtain or establish the required number of copies, permissible storage classes/PG masks, failure domains, and guaranteed reserves; perform explicit draining. Unavailability alone does not allow for a change of owner or reduction in replicas.
2. **Verify Necessity:** Determine the actual space required for a write or significant relative scarcity according to §7.2.1. Without such a reason and without a mandatory placement change, the existing map remains unchanged. Last migration requires a specific, justified reason with hysteresis.
3. **Use Existing:** Check for metadata/policy updates and role changes before copying the payload. Existing valid copies remain unchanged; when reducing the number of copies, no replacement copies are created if a valid set is sufficient.
4. **Minimize Work:** First, minimize the total number of payload bytes to be read, written, and transferred under the necessary permissible plans. Local copies also count as work. Only then, consider last/tier preferences and stable tie-breakers. Keep data that is not directly affected as much as possible.
5. **Stop:** Once the constraints and required flexibility are met, do not continue with cosmetic adjustments. Small changes should not trigger a back-and-forth migration.

A weighted objective function cannot replace this necessity check: even a very small improvement in data distribution cannot justify a positive amount of data movement. For v1, a deterministic greedy plan with traceable costs and simulation before commit is sufficient. Range splitting is a metadata operation and does not need to be associated with a migration; the cost of additional map entries is taken into account when selecting small relief areas.

### 7.2.1 Slow Capacity-Based Rebalancing

The key factor is **usable physical space per volume**, including metadata, reservations, and bucket/PG permissions. An average over the entire node should not hide a nearly full single volume. Protected guarantees of other buckets, operating and in-flight reservations are not available as a target destination. Non-replaceable classes and disallowed targets are not included in a common balancing pool.

A specific lack of space is immediately reported. When proven insufficient, the owner responds with 507. The solver can independently plan relief. The write does not wait for a volume to be cleared.

For proactive relief, there is a starting threshold and a higher recovery target. For example, relief can begin at 2% free space and end at 5%, provided the pool allows it. These numbers illustrate the hysteresis. Only the coordinator selects source areas and targets. It compares existing copies and possible splits and allows the target to have sufficient space.

### 7.3 Read vs. Write

- A proven read bottleneck can justify additional read copies or a split (§5.3.2).
- High write or append load alone does not justify adding caches or extra replicas. The solver may move the primary or spread independent ranges across nodes.
- A single hot object remains a single serialization point for atomic appends; an unlimited number of range splits do not change this boundary.

### 7.4 Node/Volume Planning

- Only the central solver chooses both node and volume. An HDD policy may use SSD capacity if all protected guarantees remain intact. An SSD policy never falls back to HDD.
- The owner reserves actual space at the assigned target. If the assignment no longer applies, they report the changed condition to the coordinator. They do not choose a replacement target themselves.
- **RAMCACHE** should only contain `READ_CACHE`, never the authoritative copy; authoritative RAM buckets use a separate RAM pool.
- A new node is not automatically populated with existing data: NEXT can initially assign new ranges or growth and carefully plan actual migration. However, if object hashes are evenly distributed, existing ranges cannot be routed to new nodes without additional indirection "for new objects" only.

---

## 8. Volumes, Classes, and Hotplug

### 8.1 Types of Volumes

- **Regular file:** A file formatted with STQR in the standard file system.
- **Raw block device:** The same STQR on-disk structure directly on a block device.
- **RAM pool:** Authoritative, process-bound data from RAM buckets, without on-disk formatting.
- **RAMCACHE:** An additional, volatile read copy; not a standard persistent volume.

Persistent volume classes are `hdd` and `ssd`; in addition, the daemon manages volatile RAM pools. The **storage strategy for a bucket, chosen via the PG**, is separate from this:

| Strategy | Placement and Durability | Scope |
|---|---|---|
| `hdd` | HDD with SSD fallback if capacity permits. Only explicit sync guarantees persistence. | v1 |
| `ssd` | Only SSD; never HDD fallback, otherwise 507 | v1 |
| `ram` | Authoritative data in replicable RAM pools; no arbitrary eviction, each copy lives as long as its process. Local restart clears the copy, live peers restore it. | v1 |
| `cache` | Best-effort objects; STQR can lose/evict objects at any time, even without a restart. | Reserved for future versions |

**RAM is not a READ_CACHE:** A RAM bucket has RAM as its authoritative base storage, for example, for game states or application caches with long-term lifespans. `READ_CACHE`/RAMCACHE remains an additional, unnecessary acceleration for other buckets and never counts towards the guaranteed redundancy. CACHE is a separate bucket semantics, not an alias for additional read replicas. In v1, activation of CACHE with 501 is rejected; there is no implicit conversion to RAM.

### 8.1.1 RAM Buckets and Process Lifespan

- The daemon has a configured `ram_bytes` pool in addition to `ramcache_bytes`. This is tracked in statistics/admission as a RAM volume with an ID and the actual allocated memory bytes, including index, arena, and buffer reserves, but it does not have a persistent volume header. A restart creates an empty pool; bucket configuration/ACL/placement in the control journal remain intact.
- The RAM usage follows the same solver and response agreement (§10.5). A local copy after a restart must not indicate absence.
- During the process's lifetime, the same atomic GET/PUT/Range/APPEND/TRUNC/CAS and Dedupe rules apply as for persistent objects. No automatic eviction: When the RAM/quota budget is exhausted, a 507 error is returned. A successful ACK indicates entry into the authoritative RAM state, **without any disk flush or restart durability**. The SYNC_BARRIER assigns RAM operations, but does not make them persistent.
- Each RAM range has a shared `runtime_id` for its associated replica versions, **not** the boot ID of a single process. When restoring from live replicas, this ID is retained. Only when all required members have reported their state and there is no longer a valid RAM copy (or after explicit release), a new empty runtime is started through an ordered control decision. For a single copy, the corresponding loss detection is sufficient. After a complete cluster restart, all RAM contents are empty; bucket/placement configuration remains intact.
- Clients can send `runtime_id=0` for "still unknown"; after learning, they must include the runtime ID. Retries from a previously completely lost runtime return 410/RUNTIME_RESET along with the current map patch, instead of re-executing an old mutation. There is no guarantee of complete RAM loss when `0` and an unknown original outcome are present. There is no disk-persistent RAM payload/dedupe copy; a still-live replica is the recovery source.
- DRAIN receives data, deduplication, and runtime ID. SHORT only loses the local copy. When restoring, valid replicas respond directly, or §10.5 applies. A complete restart of all RAM copies clears the RAM contents.
- Guaranteed/Absolute Quotas use the same rules, but reserve physical RAM pool capacity, including metadata overhead, for RAM. Disk space is not a substitute for RAM guarantees. An HDD/SSD bucket never falls back to RAM/CACHE, and vice versa. A process OOM is a process failure, not an allowed RAM eviction strategy.

### 8.2 Adding/Removing Live Volumes

1. The `VOLUME_ADD` command validates the path/device and size via the Dashboard/HTTP/WebSocket. If a valid STQR header is missing, the daemon automatically formats the specified target, creates headers/index/segments, and stores the volume configuration; no separate formatting call is required. A valid header is mounted, or its cluster/volume membership is checked. If a volume with a damaged header already exists, recovery/error handling occurs instead of automatic reformatting on restart. Authorization to add applies only to the specified path.
2. A new persistent volume initially appears as `PENDING`; **it will only be used for new range placements in the next placement generation.**
3. The `VOLUME_REMOVE` command marks the volume as `DRAINING`; **the regular removal process will occur in the next generation plan.** A physical defect must be immediately removed from the I/O path.
4. `UNMOUNT_COMPLETE`/`DETACH_COMPLETE` are only triggered when there are no more required durable copies, ongoing flushes, or authoritative ranges on the volume.
5. Volumes can be configured by path/filename, independently of node IDs. When remounting, the volume ID from the header is checked to prevent confusion.

### 8.2.1 Creating Volumes in the Dashboard and Library Management

- **Size Selection:** The slider uses fixed, discrete steps: `1M, 2M, …, 9M, 10M, 20M, …, 90M, 100M, 200M, …`, corresponding to K/G/T/P. K/M/G/T/P represent powers of 1024. Its position is a step index; dragging never changes the scale/upper limit. Text input and the slider are linked in both directions, and the size field displays compact units. A valid individual text input also receives an exact slider position. The minimum remains 256K; the exact upper limit, rounded to the volume side size, is also reachable.
- For new file volumes, the upper limit is the currently available space on the file system from `VOLUMES_DIR` (`Statfs.Bavail`, similar to `df`, but not blocks reserved for the root user). For RAM, `MemAvailable` is used; a specifically configured RAM budget also limits the unallocated portion. `ram_bytes=0` automatically uses the available system RAM. The daemon provides these values via `VOLUME_CAPACITY_GET` and checks them again when creating; exceeding the limit results in an error code of 507. Block devices always use the full available size and have no size control. Existing file volumes are also not changeable using this control.

- **Capacity Changes:** Regular files and RAM volumes can grow using the explicit library management operation `Volume.Grow(sizeBytes)`; the admin file volume uses this automatically when space is needed. No implicit expansion of existing files when adding, and no truncate/grow for raw block devices. After an external expansion (e.g., an LVM LV), `VOLUME_RESCAN` reads the current kernel capacity of the already mounted device again and takes additional space into the volume layout using `Volume.Rescan()`. The dashboard provides a **Grow** function for each active volume. File and RAM volumes use the same stepped, bidirectional-bound size controls: the minimum is the previous size, the maximum is **previous size + currently free space** (file system or RAM, additionally limited by a configured RAM budget). The limits are checked again during execution. Block devices have no control; they always take the full current physical device size. Only the admin file volume grows automatically; normal volumes only grow on explicit request. There is no switch for automatic growth of regular files. It does not change the LV size or the partition table; shrinking is rejected. New backend areas are atomically added to the free space; existing objects and tree pages are not fully copied when growing. A larger backend scope alone does not change the committed volume capacity when opened.

- An administrator can create new volumes at any time in the dashboard, assign a **name**, and choose the size using a slider or by entering a number and unit, e.g., `50M`/`50m`. The conversion of the UI input to bytes is the responsibility of the later dashboard/server layer; the volume library only accepts byte sizes. The HDD/SSD/RAM storage class can be set in the UI; for block devices, it should be automatically pre-filled with Linux device information as much as possible and can be corrected by the administrator.
- `VOLUMES_DIR` is the data directory, the standard **`volumes/`**, relative to the working directory. It is created and completely excluded from `.gitignore`. The Go library source code is therefore in the separate **`volume/`** package, not in the ignored directory.
- File volumes are located in `VOLUMES_DIR/<name>`. Simple filenames without path traversal are allowed; no implicit file extension. If the file does not yet exist, it is created and formatted to the desired size. Existing files are not silently increased/decreased in size; valid headers are opened, and a specifically added unformatted target can be formatted according to §8.2.
- Alternatively, the administrator can select from the block devices of the system: physical disks/partitions and LVM/Device Mapper volumes. **Mounted devices must not be opened/formatted**, even via another path/alias. Identity and mount verification are performed using Major/Minor and `/proc/self/mountinfo`, for disks also for mounted partitions and for mounted dependent Device Mapper/LVM devices. The later dashboard provides the selection. The library constructor checks the mount/exclusive state for the actual device path passed; there is no UI or CLI in the library.
- The `Volume` struct holds the volume ID, name, backend/class, size, status, open I/O/recovery state, and physical statistics. Local management supports Add/Open, Pending/Active, Draining, Sync, and controlled Close/Detach. The cluster/dashboard layer decides later on placement and secure handover; the library does not take this into account.
- UI size input: Suffixes K/M/G/T and k/m/g/t can be entered without regard to case. The conversion is not part of the volume library. The constructor receives the filename, optionally required new volume size **in bytes**, and HDD/SSD/RAM class. Existing formatted volumes retain their stored values; raw devices retain their physical size.

### 8.2.2 Device/File Listing for Later Admin API

`volume.ListBlockdevices()` provides type-specific exported structs for all usable device paths (disks, partitions, LVM/Device-Mapper) and unclaimed regular files in `VOLUMES_DIR`. JSON marshalling is performed later in the admin layer; the library already provides JSON tags for `path`, `size_bytes`, `type`, `class`, `class_detected` and optional `aliases`. Mounted, swap/loop-used, or already claimed targets are excluded. The constructor checks the specific path again; Linux block devices also receive an exclusive kernel claim. Sizes in the library are always in bytes, while text input remains a pure UI task.

### 8.2.3 Recovered Volumes after Permanent Node Failure

The replacement node retains its own new node ID. Multiple running processes with the same node ID are not allowed. The admin confirms the permanent shutdown or network disconnection of the old node (external fencing) before taking over. A single unknown connection state never grants permission to take over.

1. `NODE_RECOVERY_BEGIN` removes the fenced node from the membership and preserves its previously persistent range responsibilities as recovery origins in the replicated system state. These ranges respond to `HOLD` (State 4): Reads and Writes return 503, and LIST does not provide a partial inventory. This process **does not result in data loss**. Other ranges remain usable; a replacement node can then join normally. RAM contents are not restored by expanded drives.
2. `VOLUME_RECOVERY_STAGE` exclusively opens a pre-formatted, exclusively accessible storage device within the same cluster. It does not create, format, or assign a new node ID. The pre-note only exists in the local node configuration (`recovery_volumes`); its contents are invisible to clients. `VOLUME_RECOVERY_RELEASE` releases such a pre-note without taking ownership.
3. Each data volume has a local, checksummed administrative record: Cluster/Node/Volume ID, Bucket/Range responsibility, Owner Epoch, Active/FENCE status, and the complete volume group for unbound ranges. The header contains the root and length. Changes to the volume group must persist on **all** involved volumes before the next mutation ACK. A Source FENCE invalidates these records before its local FENCE/READY claim. Missing, contradictory, or still fenced records result in 409; the implementation does not recommend a state for an interrupted migration.
4. `VOLUME_RECOVERY_COMMIT` verifies the complete groups of the selected volumes against the stored origin, current placement groups, storage classes, and quotas. A missing drive is never assumed to be empty. All current members confirm the identical control decision; the target node provides its READY proof first. If proofs are missing, the decision remains open (§10.5). An unfinished takeover can be aborted; a definitive COMMIT is completed upon restart.
5. The takeover changes the owner epoch and consolidates the map through a persistent control decision, without waiting for a new placement generation or payload copy. Header-Node-ID and volume confirmations are only updated in a local redo transaction and the local configuration is saved after COMMIT. Version states, tombstones, and request-ID records remain intact. APPLIED follows only after activation is available. Unclaimed ranges remain HOLD; previously LOST ranges also remain after recovery, so that unknown absences continue to return a 410 error.
6. Recovered volumes remain locked for foreign, unbound ranges and new migration targets. Only their claimed ranges are used; old foreign object copies must not overwrite newer data. During a subsequent drain, these ranges are migrated normally; only when there is no active authority and no open recovery origin does the disk need to be removed.

The dashboard provides **Node Replacement** with fencing confirmation, as well as **Recovered Volumes** for each reachable node, allowing you to pre-claim, release, and jointly take ownership. The interface uses the same binary admin messages, even via `NODE_ADMIN`, to other nodes. `--connect` remains a bootstrap helper; old node configurations, admin volumes, and private control logs are not required for the normal recovery of a fully proven data volume set. This means that a cluster without a known system state cannot be automatically reconstructed.

**Proven Failed Migration:** A stored SOURCE FENCE can be considered resolved only when the live target of the same plan/attempt ID never publishes TARGET-READY and has permanently saved a rejection under the bound recovery exclusion round. After ALL reservation and reconciliation of transfers, the plan and target rejection proof are canonically recorded in `VolumeRecoveries[].CancelledMigrations`; each affected target checks its own journal proof before READY. These proofs survive the coordinator restart before READY, are not modified retroactively after commit, and do not apply to other attempts or ranges. Sealed/committed transfers remain on the normal recovery/promotion path. Without a clear target proof, it remains at 409. The volume group must still be fully consistent. The HELLO capability **1024** indicates the extension; recovery assumes this for all survivors. If the parent state contains such proofs, an incompatible new peer is put on hold before joining a round. `FORCE_SCOPES` only adds an optional `Cancellation:Proof` for the appropriate recovery round; normal FORCE reports retain their format.

Volume Format **3** complements the existing `STQRVOL2` format family by adding management root/length at header offset 160/168 (both `u64`). Management pages are 4 KiB in size and contain the `STQRMET1` magic number, volume ID, sequence pointer, utility length, and CRC32C; they are considered physical metadata and are never used for client objects or logical bucket usage. Volume 2 formats remain readable and are written to format 3 during the next transaction. Without previously generated provenance records, a journal-independent recovery is not possible. Old format 2 binaries must reject format 3; no downgrade is possible after upgrading.

### 8.3 Read-only Memory Mapping of Volumes

- Native Linux file and raw block device volumes are fully mapped as **read-only `MAP_SHARED`**. Pages remain demand-paged: no `MAP_POPULATE`, no full pre-loading of the volume, and no mandatory RAM directory of all objects. Point queries and range scans of the object/request B+-tree search directly in validated, encoded pages; only modifying algorithms require their own decoded nodes. Existing metadata caches remain limited.
- Use controlled positioned writes and batched physical redo (§9.6). Keep the mapping read-only. A memory mapping alone provides no ordering or durability guarantee.
- Visible private/staging, accepted, and running fence pages have priority over the physical mapping. A reader cannot take any older or partially overwritten bytes from the mapping while the checkpoint is working outside the metadata mutex. The fence pins its already published RAM pages immutably; completion and state release occur shortly after the metadata mutex.
- Active method calls and explicit pins to read states or mapping areas prevent premature remapping/unmapping by `Grow`, `Rescan`, `Shrink`, and `Close`. A merely opened, currently unused handle does not hold a volume mutex and does not protect separately borrowed slices on the backend. `Grow` first maps the new physical capacity; in case of a mapping error, the existing mapping remains valid. Internal shrinking removes the old mapping before truncation. External truncation/remapping of an active backend violates exclusive ownership.
- RAM volumes provide their existing, sparse RAM pages directly. Own `VolumeIO` providers and unsupported platforms maintain a limited, aligned `ReadAt` fallback; this is not considered a copy-free mapping access.
- `ReadOps`/`ReadBytes` measure positioned backend reads; `ViewReadOps`/`ViewReadBytes` separately capture accesses via mmap or RAM views. **None of these measures actually measure OS page faults or disk accesses.** The existing wire fields `PhysicalReadBytes`/`PhysicalWriteBytes` retain their names for compatibility reasons, but actually represent **memory access bytes** rather than actual data storage I/O. For volume/node read rates, positioned `ReadBytes` and separate `ViewReadBytes` are precisely added; the display explicitly names RAM/mmap, metadata, and migration. Even hung volumes retain the same count in the node history. Backend operation counters remain separate from object operations. The logical bucket/user counters continue to track delivered data; the wire layout remains unchanged.

### 8.3.1 Volume Library Software Contract

- A volume belongs exclusively to a single node. Multiple nodes/processes or two instances cannot mount the same file/device in parallel; the constructor also uses an exclusive local lock. Linux-mounted block devices are excluded. The contract is directly documented in the Go comments for the volume type and the constructors.
- `volume/Volume.go` provides the `Volume` struct, constructors, and local management. The filename, byte size (if a new volume is created), and storage class are sufficient. If a missing or explicitly opened unformatted target is found, it is automatically created/formatted; a valid format is opened. Journal/payload corruption detected from an already valid volume ID is a recovery error, not a reason to silently delete.
- The backend is I/O-bound. A single, shared pool of 1024 private `sync.RWMutex` stripes, each filled with cache-line-sized data, serializes object access in the server and volume library. The index is `(last64(objectID) ^ last64(bucketID)) & 1023`; the last words are interpreted as Big-Endian numbers. This ensures that the mapping remains unchanged during migration. Reading uses the shared stripe, while writing uses the exclusive stripe. Collisions only incur waiting time. All object paths, including Replica Apply, Relocation, and integrated S3, use the same pool; recursive locking of the same stripe is prohibited. Multi-key operations deduplicate their stripes and lock sequentially; the highest priority stripe wins in case of a collision. Future extensions can only be performed using `TryLock` with release and retry on conflict.
- `maxram` is a cluster-wide replicated **percentage**, not a byte value. The default is 25%, with a maximum of 50% of the physical RAM of each node allowed. The resulting usable budget is at least **16 MiB**, without exceeding the 50% limit; a node that cannot provide this minimum is configured to fail. The shared RAM broker includes payload/message buffers, retained pages, and their management data, reservations, and embedded client libraries. For each connection, the maximum allowed is `min(effective node budget, 10% of node RAM)`. Exhaustion creates backpressure or repeatable resource errors, but never an unsolicited sync. Write operations below 8 MiB are not rejected with a 413 due to budget constraints. The dashboard displays the percentage and also shows the effective byte budget of each node. The manifest field belongs to Peer Protocol version 6. The ALL member validation prevents the publication of a management image that a required member cannot read; older nodes are displayed as outdated. Compatible object operations remain allowed.
- Keep local synchronization short when reserving space, linking redo records and publishing index changes. Do not hold the volume mutex across payload I/O, network calls or persistence barriers. Independent keys can proceed concurrently.
- Readers pin a consistent view for the duration of a local read. A pin protects lifetime and does not guarantee persistence. Coordinate in-place changes with readers so a read never mixes states. Reserve new payload space only for genuinely new storage. Reclaim abandoned reservations safely after a crash.
- Waiting solely for replica ACKs does not require either the object stripe or the volume mutex. Before releasing the stripe, the transfer must pin its immutable read state or reservation. Validation and publication then take place under the object stripe; the order of simultaneous operations on the same object must be maintained, so that a delayed older completion does not overwrite a newer state. A timeout does not mean "not executed"; retry/dedupe records remain decisive. Therefore, an implementation should not simply remove the existing lock and publish ACK callbacks in an unordered manner.
- A direct GET grants mmap areas to the socket and keeps the shared object stripe only for the sending segment that is currently accessing it. Waiting for client backpressure occurs between segments without the stripe and without the volume mutex. After reacquisition, a check is performed to see if the object has been modified; otherwise, a repeated abort occurs instead of a successful mixed completion. The sending loop takes frame overhead and partial non-blocking writes into account; `SIOCOUTQ` alone does not guarantee a subsequent non-blocking write. If the object fits into a segment, its output remains atomic with respect to object changes.
- `Volume.Stat(key)` remains a standalone, general metadata query. `Volume.Open(write bool)` provides a handle for individual read operations, or allowed mutations, but does not create a fixed snapshot upon opening, nor does it maintain a volume mutex throughout the handle's lifetime. The caller immediately sets `defer handle.Close()`; the `CopyTo` function can be called multiple times and does not close the handle whether the operation is successful or encounters an error/panic. A write handle also provides individual, atomic mutations. Handles and volumes cannot be copied; reentry into handles/volumes via callbacks is prohibited.
- A sequence like `Stat` followed by `CopyTo` is not atomic if there is no additional object guard. `Volume.PinRead` or `PinReadChecked` provides an explicitly "closeable" read view that is immutable; its lifetime is independent of the original handle. The conditions, metadata, and payload of such a view come from the same published state. Multiple reads from the pin should not be mixed with subsequent writes or memory reuse.
- The library requires Go ≥ 1.24. `runtime.AddCleanup` registers for forgotten handles the release via a separate, non-handle-referencing lease state. `Close` removes the cleanup and releases pins/reservations synchronously and exactly once; parallel `Close` operations wait for ongoing handle operations. `runtime.KeepAlive` prevents premature release during active operations. Cleanup is a safeguard, not a guaranteed, time-based/absolute release by the Go runtime; explicit `defer Close()` is part of the software contract.
- The object API is exclusively located on the handle; there is no second, automatically locking variant of GET/PUT/APPEND/TRUNC/CAS or `CopyTo` for `Volume`. Read and write handles provide `Stat`, `Get`, `GetRange`, `ReadAt`, `WithReadView`, `CopyTo`, `Extents`, `Scan`, `OperationStatus` and `ScanRequests`. Only write handles also provide mutations (including reader variants), `Restore`, `Repair`, `RestoreRequest`, `ForgetRequest` and `SyncThrough`. A read handle rejects these with `ErrReadOnly`. `Volume` maintains its own independent general `Stat` query, as well as volume management, sync, checkpoint, compaction, scrub and full export/import with its own locking management; these calls occur outside of open handle sessions. `Handle.Close` ends the session, `Volume.Close` closes the backend.
- `Handle.WithReadView(key, offset, length, callback)` provides validated, **read-only** segments within the callback. RAW data references mmap/RAM pages; sparse gaps are specified as null ranges without payload buffers. Slices cannot be modified or retained after the callback ends. The active method call prevents parallel handle closing and premature runtime cleanup. Re-entry of the callback in Handle/Volume is prohibited. A view range is limited to `MaxBufferedRead` after EOF clipping; `CopyTo` also streams larger objects into limited views and does not require full object allocation. `Get`/`GetRange` continue to provide their own modifiable copies. This strategy does not change object IDs or the volume format.
- Indexes/metadata are cached in RAM for fast access. When dealing with many small objects, a **limited cache plus on-volume index** is used; lookups/recovery must not require an unlimited full index or any payloads in RAM. The specific library documentation details cache limits, disk fallback, checkpoint/compaction, and their tests.

### 8.3.2 Availability During Recovery

After local identity and security verification, the node remains accessible for status, administration, and securely executable operations. It restores responsibilities, counters, and reservations from checkpoints and journals. Recovery and new requests can proceed independently.

Missing counters indicate unknown usage. Only operations that require this specific proof will receive a 503 error if no alternative is available. A valid replica can already respond. Other volumes, ranges, and buckets remain usable. A missing cache will not initiate a routine object census.

### 8.4 VolumeIO

```go
type VolumeIO interface {
    ReadAt(p []byte, off int64) (int, error)
    WriteAt(p []byte, off int64) (int, error)
    Sync() error
    Size() (int64, error)
    Close() error
}
```

A `VolumeManager` manages separate device capabilities, minimum alignment, caching/flushing functionality, class, SMART/health status, and lifecycle status.

---

## 9. Custom On-Disk Format and Append Arenas

### 9.1 Basic Principle

A disk volume (HDD or SSD) contains recoverable headers and checkpoints, an ordered
index keyed by `(bucket_id, object_id)`, a free-space index, a reserved redo
journal and reusable payload extents. The index supports ordered range access
during transfer. Each object occupies records within the volume. Neither an
ordinary payload overwrite nor an index edit requires a new file, a replacement
tree or a new object version. Section 9.6 defines the required update protocol.

### 9.2 Superblock

- Magic `STQR`, format version, byte order, cluster ID, 128-bit volume ID, node ID (or explicit transfer/adoption identifier), storage class, physical size, alignment, checkpoint/log root, monotonic superblock generation, checksums.
- Redundant superblocks with verifiable generation and CRC/hash for crash recovery.
- Cluster/volume ID prevents unintentional reinitialization or the simultaneous mounting of the same volume ID on multiple nodes.

### 9.3 Record Formats

```text
RecordHeader:
  record_type {PUT, PUT_RANGE, APPEND, TRUNC, CAS, DELETE, CHECKPOINT, ...}
  bucket_id
  object_hash
  request_id / transaction_id / journal_position
  deprecated:u8=0 / layout_version
  extent_kind {DATA, ZERO}
  logical_extent_length / stored_payload_length
  payload_length
  logical_offset / new_logical_length (opcode-specific)
  flags
  header_checksum
Payload:
  bytes
RecordTrailer:
  reserved_payload_checksum
  commit/record-validation marker
```

V1 treats `PUT`/`PUT_RANGE`/`TRUNC`/`CAS`/`DELETE` operations as atomic changes to the current object state. A record contains a storage format identifier and a transaction/journal association, but not an object content version. A logical object can contain an arbitrary number of records/extents; record, segment, and frame sizes do not limit the size of the logical object. Range updates and truncation update the extent index without rewriting the entire object. In `APPEND`, the extent index references the previous ranges and the new tail allocation, so that the entire TX log does not need to be rewritten. A damaged or incomplete end record should never be considered confirmed.

### 9.4 Indexing

The local index maps `(bucket_id, object_id)` to existence/deletion state, lengths, layout identifier, and logical write generation, DATA/ZERO-extent locations, optionally the Append Arena, Tombstone, and checksum. In the case of multiple physical copies, authoritative placement, ownership epoch, and handover/commit records determine the valid copy; a maximum of object content counters is not a selection criterion. A missing index entry and an existing Tombstone are explicitly different states, and cannot be distinguished by a version value of 0.

- Cache index pages within the configured memory budget. Update persistent pages in place under §9.6.
- Restart from the last valid checkpoint and replay committed redo. Normal startup requires no scan of all objects or metadata.
- RAM indexes are restored from surviving copies or follow the runtime reset contract after total loss.

### 9.5 Garbage Collection

- Reclaim superseded allocations only when readers, COW links, transfers and recovery no longer need them. There is no ordinary object history.
- Explicit compaction may relocate live extents. Commit the new references and free-space changes together under §9.6 before reusing the old storage.
- Ongoing range migrations, open readers, snapshots (if supported later), and append chains pin the required records.
- A reserve for GC/migration is necessary; **99% utilization of user data does not automatically guarantee 99% physical utilization**.

### 9.6 In-place updates and batched physical redo

**Decision.** HDD and SSD volumes use a batched physical write-ahead redo
journal with in-place writeback. An allocated block's *home address* is its
location in the volume. Temporary buffering and redo records never change that
address or create an object version. RAM follows §8.1.1.

#### 9.6.1 What changes in place

- **Payload.** PUT_RANGE and a successful range CAS MUST overwrite the
  affected allocated bytes at their existing addresses. A failed comparison
  changes nothing. Reuse existing space for full PUT as well. Growth and
  materializing a ZERO extent allocate only the additional storage needed.
  An overwrite must not require a second live allocation for the object.
- **Metadata.** Update existing B+ tree nodes, extent descriptors, allocation
  maps, counters and retry records in place. A split reuses the original node,
  allocates the additional sibling and updates affected parent entries in place.
  Apply the same rule to cascading splits. A root split may allocate the
  additional nodes needed for the new level. Never copy the path to the root
  just to publish a change. Unaffected pages keep their addresses.
- **Shared data.** Preserve any preimage still needed by a COW peer (§5.9).
  This is a logical clone obligation. It does not turn ordinary volume writes
  into shadow paging. In-place updates must also work during replication and
  ownership transfer.

#### 9.6.2 Visibility, writeback and Sync

1. **Publish in memory.** Reserve bounded working space and recovery capacity.
   Validate the operation and publish its complete effect atomically, including
   the index, allocation changes, logical write generation and retry result.
   Readers see the published state even while disk writeback is pending.
   An ordinary success response needs no persistence barrier.
2. **Batch changes.** Collect complete mutations and their dependencies.
   Coalesce repeated edits to the same block where the final image preserves
   every required result, including retry evidence. A batch has a fixed cut.
   Later writes cannot change its images or delay a Sync covering that cut.
   Stream large recovery records with bounded memory. Reserve journal capacity
   separately from user space. Exhaustion of user space alone must not block
   a non-growing update that fits the reserved recovery budget. Redo still
   needs temporary space proportional to the protected changes. Under pressure,
   checkpoint committed work and apply bounded backpressure. If a single
   atomic operation cannot be staged safely, reject it before publication.
   Never fall back to an unsafe overwrite or expose a partial mutation.
3. **Make redo recoverable before overwriting.** Record the target addresses
   and final bytes required to reconstruct the batch. Include structural changes
   together, such as the two halves of a split, parent entries, allocation
   state and any root change. Protect all bytes a torn write could damage,
   including neighboring values in the same physical failure unit. A byte
   delta alone is insufficient if the surrounding block could tear. Entirely
   new blocks may be written directly if no recoverable state references them
   and their writes cannot damage live bytes. Make such data and the redo
   records durable before publishing a verifiable durable commit for the batch.
   A commit must cover every required fragment, including any directly written
   data. Protect journal and checkpoint boundaries from torn writes as well.
   Until then, no dirty write may reach a home block needed by recovery.
4. **Confirm explicit Sync.** Once the committed redo and its dependencies can
   reconstruct the requested state, the local persistence requirement is met.
   Confirm the caller's Sync when all affected owners satisfy §§10.5 and 10.8.
   Several calls may share a barrier. A failed barrier cannot establish success.
   A background commit gives no additional client-visible guarantee.
5. **Write back and reclaim.** Apply committed images to their home addresses
   in recovery order. Prevent older writeback from overwriting newer changes.
   Once those writes are durable, publish a recoverable checkpoint before
   reusing the covered journal space. Keep blocks needed by readers, transfers
   or recovery pinned. Neither home writeback nor log reclamation lies on the
   Sync response path for an already recoverable batch.

#### 9.6.3 Recovery

Start from the last valid checkpoint and replay complete committed batches
in order. Validate record integrity, volume identity, sequence and commit
coverage. Discard an incomplete uncommitted tail. If a committed batch cannot
be reconstructed, report the affected state as unavailable. Never guess its
contents. Replay is idempotent, including after a crash during replay.

Metadata must always recover to a consistent state. Every reachable extent
has valid ownership, allocated space is never simultaneously free, and a
split is either fully applied or absent. A normal write may survive a crash
without Sync. Only a successful explicit Sync guarantees the caller's prior
writes. Unsynced changes may be lost, but no partial mutation may appear.
This ordering assumes that the storage backend honors successful barriers.

### 9.7 Append Arenas and Extent Block List

**DECISION:** Indexed extent block list instead of a linked on-disk list. The object index references a checkpointable sequence `(logical_start, physical_extent, capacity, used)`; Tail append and range lookup do not require traversing all previous blocks.

- Pure PUT objects only occupy the necessary data/metadata extents and do not have a pre-allocated append arena. When the first APPEND (even after PUT) is performed, a separate tail arena is created.
- v1 starts with a physically reserved 4-KiB arena or at least one device alignment block. Growth occurs through new arena extents in blocks, doubling up to 1 MiB; no O(n) copying of the existing object. Reserved unused bytes are counted physically, not as a logical length.
- Many small appends can share an arena. Publish the new bytes, length, offset and retry information together. If appending can tear a block containing existing bytes, protect the whole affected failure unit through §9.6. Preallocation alone provides no crash protection.
- An explicit `Sync` covers the payload, descriptor and deduplication state together. Small appends may share a checkpoint without allocating another file or copying the entire object.
- Updating TRUNC/CAS/Range-PUT to maintain the same current extent view atomically; free arena tails are only returned after a secure checkpoint. Unwritten slots are not visible after a crash.

### 9.8 Sparse Areas and Raw Data

- The extent block list distinguishes between **DATA** and **ZERO**. A ZERO extent encodes `(logical_start, logical_length)` without data bytes. GET/GET_RANGE generates zero bytes for these areas; the logical length and logical quota count the entire area, while physical admission only counts extent/index metadata. Equivalent ZERO neighbors are combined.
- PUT_RANGE, via EOF and extending TRUNC, creates ZERO gaps without physically writing them with zeros. A later partial write splits the ZERO extent into received zero-byte areas and DATA extents. Recovery/migration maintains this semantics; large gaps are not materialized as a stream of zero bytes during copying.
- DATA extents contain raw bytes, logical offsets, lengths and physical locations. Update allocated portions in place under §9.6. Only the newly materialized part of a sparse hole needs payload space. Preserve reserved header fields and existing volume readability.
- Guaranteed reserves consider both data and metadata. Actual physical usage measures stored bytes, including this metadata.

### 9.9 Volume format and compatibility

The volume stores small inline values, external extents, append arenas and
indexes for objects, retry evidence and free space. Existing allocations
remain reusable across PUT, PUT_RANGE and CAS. A full PUT may change the
logical length without relocating the part that still fits. Do not force a
segmented object into a new contiguous allocation on replacement.

[Volume format notes](docs/volume-format.md) describe existing encodings.
Preserve recovery of previously committed records during upgrades. Page size,
journal layout and the number of flush calls in an older implementation are
not architectural requirements. Section 9.6 defines the recovery order.
Explicit relocation, compaction and device resizing must preserve that order
and must not become prerequisites for ordinary overwrites.

---

## 10. Object API and Atomic APPEND for Journals and TX Logs

### 10.1 Native API (v1)

```go
type ObjectStore interface {
    Get(ctx context.Context, object ObjectID) ([]byte, ObjectInfo, error)
    GetRange(ctx context.Context, object ObjectID, offset, length uint64) ([]byte, ObjectInfo, error)
    Put(ctx context.Context, object ObjectID, data []byte, opt PutOptions) (ObjectInfo, error)
    PutRange(ctx context.Context, object ObjectID, offset uint64, data []byte, opt PutOptions) (ObjectInfo, error)
    Delete(ctx context.Context, object ObjectID, opt DeleteOptions) error
    Append(ctx context.Context, object ObjectID, data []byte, opt AppendOptions) (AppendResult, error)
    Trunc(ctx context.Context, object ObjectID, length uint64, opt TruncOptions) (ObjectInfo, error)
    CAS(ctx context.Context, object ObjectID, offset uint64, expected, replacement []byte, opt CASOptions) (ObjectInfo, error)
    Stat(ctx context.Context, object ObjectID) (ObjectInfo, error)
    Sync(ctx context.Context) error
}
```

The connection is already bound to exactly one bucket ID in the constructor; individual operations do not receive a bucket ID and do not provide bucket/node/admin management functionality. The server uses the object ID received from the client directly without re-hashing (§16.1). `GET_RANGE`, `PUT_RANGE` and `TRUNC` belong to the native base API. The byte slice methods shown are convenience functions for transfers that fit in memory; full and ranged reads/writes also require streaming variants with `io.Reader`/`io.Writer`. The size of the object and the transfer size must not force a complete buffering of the object. Finite integer/address spaces and explicit frame/resource limits remain technical constraints, but there is **no internal fixed object size limit**.

**Object Model:** A native object is the current byte sequence under `(bucket_id, object_id)`, including length and existence/deletion status. It has **no content version number** or general object change counter. Neither responses nor mutation conditions affect such a counter. Storage/layout and protocol format versions describe the encoding and remain intact. Membership/ownership epochs, placement/policy states, request/transaction identifiers, durability commit marks, and subscription cursors fulfill their respective tasks; they are not converted into object content versions or replacement conditions for PUT/CAS.

**Comparison with Existing Code:** The object counters in the current implementation are a deviation that needs to be cleaned up. Modified wire and storage field sequences must be explicitly distinguished by protocol/schema/format identifiers; old readers must not silently read them as their previous encoding. This correction alone does not claim a client/data format migration that has already been completed.

CAS already belongs to the base API (§10.6). SUBSCRIBE/UNSUBSCRIBE are available via the optional HELLO capability `512` (§10.7). Listing and other frontend metadata indexes are created exclusively from normal objects in the respective client libraries. Any remaining API edge cases are listed in §20.2.

### 10.2 APPEND Semantics – **Mandatory Requirement**

- `APPEND(bucket, key, bytes)` appends bytes **atomically and completely** to the end of exactly one logical object. If the object does not yet exist, `APPEND` creates it atomically; the first offset is 0. If the object already exists and is empty, the first offset is also 0.
- Multiple parallel appends to the same object are guaranteed to have a **strict order**; there is no byte interleaving or lost appends.
- The result includes the starting offset and new logical length. A receipt can identify work for a later `Sync` (§10.8). It is not an object version.
- Successful `APPEND` makes the appended bytes visible atomically. The caller must explicitly sync to guarantee recovery on disk. RAM follows §8.1.1.
- Subsequent reads from an authorized owner, replica or cache see the complete published prefix. A concurrent read may see either complete state. A stale copy must never serve an older prefix as current.
- The owner orders mutations per key. After a crash, the guaranteed recovery boundary is the last successful explicit sync. Retry handling must match the recovered data.
- `APPEND` with an empty payload does not modify an existing object; if the object does not exist, a new empty object is created. This is not a substitute for an explicit sync barrier command.
- The optional `expected_length` allows conditional appends. The length check and append operation are performed atomically under the exclusive object stripe; conflicts return `PRECONDITION_FAILED`. There is no internal fixed limit on the logical object size; the example workloads with 2–250 KiB and the 1-MiB objects of the frontends do not limit the native API.

### 10.3 Unknown Outcome and Idempotent Retry

A **Request-ID** is a 128-bit identifier generated by the client for a **specific operation**. It is neither an object ID nor a connection ID. Responses carry this ID to map parallel requests. Retrying an `APPEND` after a connection error uses the same ID; a new operation receives a new ID. Other native mutations do not create a permanent Request-ID claim.

Example: `APPEND(log, "abc", id=X)` was saved, but the ACK was lost. A retry with X returns the original result/original offset instead of appending "abc" a second time. Another intended `APPEND` uses Y. This is the reason for the deduplication entries; how long they remain is still open.

Network errors can occur **after an `APPEND` has been permanently written, but before its response reaches the client**. Blindly retrying would double-append TX log data.

**Therefore, mandatory:**

```text
request_id = 128-bit client-generated unique id
APPEND(bucket,key,payload, request_id, [expected_length])
```

- Keep an append’s request ID, offset and result with the mutation. Persist them together. A retry of a surviving append returns the same offset and result without appending again. If recovery cannot establish the outcome, never apply it blindly.
- A request with the same ID but a different payload/key will be treated as a protocol error.
- The deduplication window/retention period is **OPEN**, but it must be long enough for TX log recovery and client retries. An unlimited deduplication directory requires corresponding garbage collection (GC) scheduling.
- Clients should not equate `TIMEOUT` with "failed and not written"; they must be able to retry based on the request ID or query the status.

### 10.4 Complete and Range Operations, DELETE and TRUNC

- A complete `PUT` replaces or creates a single logical object as a whole (either existing or new content, never a partially visible payload).
- `GET_RANGE(bucket, key, offset, length)` reads a byte range of a consistent object state. The response includes the actually delivered range, the logical total length, and the unversioned object metadata from §13.3. Full reads use status 200, range reads use 206.
- `PUT_RANGE(bucket, key, offset, bytes)` creates a missing object and atomically overwrites the specified byte range. The new length is max(old length, offset+payload length); existing bytes outside the range remain unchanged. Gaps up to offset are logically zero and are encoded as ZERO-Extents. Range writes must be able to efficiently update smaller blocks within a larger object without a client-side `GET`-Modify-`PUT` cycle or a complete rewrite of the object.
- `TRUNC(bucket, key, length)` atomically sets the logical object length, **even when increasing it**. New ranges are read as zero and encoded as ZERO-Extents. When truncating, bytes from this position are logically removed and later safely released. Behavior for missing objects see §20.2.
- `DELETE` protects against old copies and late imports. Footprints remain as long as they are needed. For inherited values, see §5.9.
- `PUT`, `PUT_RANGE`, `APPEND`, `TRUNC`, `CAS` and `DELETE` are **serialized together per bucket/object ID**. Checks and modifications are performed locally under the exclusive object stripe; only the short metadata publication requires the volume mutex. There is no object versioning. Reads see a consistent state; with parallel range writes, there are no lost changes outside the currently written range.
- The same quota, placement, and retry rules apply to all mutations. A retry must not overwrite a change that has already been confirmed. Non-idempotent operations require a proof according to §10.3. The result of a lost CAS-ACK cannot be derived solely from a later comparison.

### 10.5 Durability vs. Redundancy

**Response Time.** The server responds as soon as the specific request has been processed. It does not require a blanket confirmation of all replicas or the completion of a migration. The desired number of copies is a hard placement requirement. It does not define an ACK threshold on its own.

| Request | Sufficient Proof |
|---|---|
| GET / GET_RANGE | A valid owner or replica must indicate the current, fully visible value, or its authoritative absence. An outdated replica must neither provide old data nor return a 404 error. |
| Mutation | The owner has ordered and published the change atomically, secured retry safety and satisfied the applicable replication contract. Lagging copies cannot serve stale data or overwrite a later change. No disk barrier is implied. |
| Explicit `Sync` | All preceding writes covered by the call are recoverable under the agreed failure model (§10.8). Queuing replication alone is insufficient. RAM stays volatile. |
| Administrative request | 202 confirms acceptance of a resumable operation. The publication of a configuration and the complete physical implementation are observed separately (§5.3). |

For example, if the replication is extended from one to three copies, a
currently valid read can immediately respond. A write to an already delivered
key does not wait for other keys. A new redundancy guarantee can only be considered
fulfilled if it has been proven. Existing guarantees remain protected.

**Missing Proof.** The node uses a known and valid alternative or
directly refers to it. Otherwise, it returns a 503 with a Retry
instruction. This also applies to a known offline node. A timeout
does not prove absence or non-execution. In unclear cases,
§10.3 and the same Request-ID apply. The time budget only limits
a single attempt. The client continues the operation according to §14.1.

**Open Protocol Question.** For each supported failure guarantee, the
replication protocol must demonstrate when a result is secured
despite pending copies, and how it excludes outdated readers and
subsequent owners.
A fixed majority rule or a general Primary-ACK cannot be derived
from this. Without proof, there is no early success confirmation.

---

### 10.6 CAS for Blocks and Frontend Metadata

`CAS(bucket, object_id, offset, expected, replacement)` compares the expected bytes and replaces the **same-length byte range atomically and in-place under the exclusive object stripe**. If the comparison bytes do not match, a 412 error is returned without modification. Changes outside this range do not cause a CAS conflict. There is no object versioning requirement or hidden replacement using an object counter. v1 limits a Range-CAS block to 1 MiB; this is an operational limit, not an object limit. RAW ranges remain at their existing address; necessary compression block adjustments follow §9.8. Crash atomicity creates the redo/recovery journal.

The comparison bytes are read as virtual null bytes at the previous object end; a missing or deleted object is also treated as empty. If Range-CAS is successful, the object grows to max(old length, offset + payload length), including a sparsely encoded null gap. If the comparison bytes are different, the object, including its length and existence, remains unchanged. An explicit `ExpectedLength` remains an additional precondition; `scope=OBJECT` maintains the exact length comparison. `GET_RANGE` returns only the readable part and its actual byte count; the virtual null extension only affects the CAS comparison.

For a CAS that is limited to creating a new object only (`scope=OBJECT`), `Precondition.absent=true` can be used with an offset of 0; then the object MUST be missing and `expected` MUST be empty. For the atomic replacement of a whole metadata object, including length changes, `scope=OBJECT` is used: `expected` MUST describe the **complete previous content, including its length**. Comparison and replacement take place under the same exclusive object stripe; a suitable prefix alone is not sufficient. For creating a new object, `absent=true` is used instead. The first metadata CAS encoding limits the expected and new byte sequences to 1 MiB each. Frontends cannot replicate larger conditional publications using unprotected GET plus PUT; their atomic streaming/intent representation must be defined before releasing the cleaned API.

PUT and PUT_RANGE require no version predicate. The volume updates existing storage in place under §9.6. A linked clone may require preserving a preimage for the affected key under §5.9 before modification. That obligation never justifies rebuilding the entire bucket, object index or placement map.

CAS has the same visibility, retry and sync rules as PUT. Clients can use CAS for optimistic directory and manifest changes across mounts. A read-modify-write operation must compare the bytes previously read. A lock on a later unconditional PUT cannot protect the earlier read.

### 10.7 SUBSCRIBE, INVALIDATE and UNSUBSCRIBE (Optional Capability)

A cached value may be stale while an invalidation is in flight. The writer
does not wait for cache eviction. On notification discard both the snapshot
and derived views, then refresh on demand. Protect edits that depend on
what was read with CAS. A failed comparison changes nothing.

Use one GET for a coherent snapshot of an entire object, including when
its response is streamed. Each GET_RANGE is individually consistent.
Separate GET_RANGE calls may observe different states. A filesystem may
enumerate fixed-size directory entries with aligned range reads. Each
complete entry is readable independently. Concurrent changes may cause
entries to be skipped or repeated. Variable-length formats must establish
record boundaries before decoding.

An unconditional write requires no preceding GET. Use compare-and-swap (CAS) only when the operation depends on a comparison.

- `SUBSCRIBE` is a request with a bucket/object ID, optional byte range, and resume cursor. Initially, it provides a consistent snapshot along with the subscription ID and associated cursor, similar to GET/GET_RANGE. Subsequent `OBJECT_UPDATE` pushes provide complete or ranged changes, APPEND ranges, TRUNC lengths, and DELETE events, until UNSUBSCRIBE is performed. Permission checking corresponds to GET; changes to permissions terminate the affected subscriptions.
- `INVALIDATE` uses the same whole-object/range parameters and initially provides the same snapshot as SUBSCRIBE. After the first change, an `OBJECT_UPDATE` with `change=6 INVALIDATED` and without data indicates the invalidity of the snapshot; the subscription ends at this point. If a connection is lost or RESYNC_REQUIRED is triggered, the snapshot is also discarded. A client cannot use the old data after receiving the signal.
- Snapshot capture and logging in the update journal occur under the same local object serialization; changes between GET and listener registration must not be lost. Each update carries a monotonically increasing **Subscription Cursor**, which uniquely identifies the stream of events for this subscription and is not a version of the object content. Events can reappear after reconnection; clients deduplicate them. If there is a gap, they do not provide an apparently current state, but request a snapshot/resume. Multiple updates of a mutation share the same cursor and are only atomically applied to the cache after complete reception. During resync, connection loss, or an unresolved journal incarnation, the cache is discarded; missing events cannot be bridged with a fabricated object counter.
- `UNSUBSCRIBE(subscription_id)` is idempotent. As a request, it confirms the termination barrier; updates already written to the connection can still arrive and are discarded based on the ID. FF-Unsubscribe does not provide a completion confirmation.
- When the owner changes, the client continues the subscription with a validated cursor or invalidates its cache and synchronizes with the responsible owner. Revocation of permissions remains effective.
- All active subscriptions must not be silently lost during the drain process. The source remains as a relay until a secure handoff/resume or a specific resync agreement. A short shutdown pauses subscriptions; after reconnection, the process continues based on the cursor. Retention of journal entries/backpressure needs to be further refined in §20.
- These commands are activated via the HELLO capability `512`; nodes without this feature respond to requests with 501. The plan/migration format already includes the subscription handoff counter.
- Implemented resync agreement: Replay can be replaced by a complete authoritative snapshot. After reconnect/SHORT, a significantly larger snapshot cursor is provided based on the provided resume cursor. A range fence explicitly terminates the affected source subscriptions with `RESYNC_REQUIRED` before final HANDOFF READYs are generated; new subscriptions are locked in the fenced area. This ensures that no active descriptors remain without a handover at the old owner. Other ranges remain independently subscribed.
- Resource profile of the first implementation: a maximum of 2,048 subscriptions per session, 16,384 per node; unconfirmed updates up to 16 events/1 MiB per subscription and 64 MiB per node. Push replacements are up to 1 MiB inline; larger changes require `RESYNC_REQUIRED`. Full socket queues prevent the connection from being silently lost instead of changes. The Go client buffers snapshot transfers up to 16 MiB and cumulatively confirms fully validated cursors. Currently, no persistent delta replay over a node restart is guaranteed.
- Subscription snapshots are valid until the observed change/invalidation of their connection; asynchronous delivery does not make them linearizable reads across multiple clients. FUSE caches metadata only with an active subscription, invalidates kernel inodes upon changes/resync, and continues to not use blind metadata TTLs. SDK registries only maintain weak references; explicit close and cache eviction terminate deterministically, Go-GC/AddCleanup clears orphaned handles.

---

### 10.8 Explicit sync and eventual persistence (capability 8192)

Ordinary native mutations, including PUT, PUT_RANGE, CAS, APPEND, TRUNC and
DELETE, use eventual persistence. Success confirms the operation’s visible
result. No native mutation promises recovery solely because it succeeded,
replicated or returned a receipt. The client may omit `Sync` entirely.

An explicit `Sync` captures the caller’s preceding writes on the affected bucket
connections. The client collects the required confirmations from the owners it
used (§10.9), including dependencies that crossed an ownership change. Writes
submitted after that boundary may proceed and do not extend it. A successful
sync guarantees recovery of the resulting state on HDD or SSD, including the
metadata and retry evidence needed to reproduce it. This does not create a
multi-key transaction. Metadata consistency is unconditional. A later unsynced
overwrite or delete must never corrupt the last synced state. Durable redo
and its dependencies suffice for local recovery (§9.6). An explicit Sync need
not wait for the corresponding home-page writes or checkpoint reclamation.

For example, after `PUT A → APPEND B → Sync → PUT C`, a successful sync covers
A and B. C is visible after its write completes and may already be on disk.
After a crash C may survive or disappear. Recovery must never expose a partial
write or duplicate B. Later writes that survive recovery may supersede synced
values in the normal mutation order.

`CommitMark = boot:ID,sequence:u64` identifies a bucket prefix on one node
incarnation. `BUCKET_SYNC` covers the indicated prefix. A mark from another
incarnation returns 410 unless its coverage can be established under the
negotiated protocol. Clients must retain unresolved dependencies and report
failure if coverage cannot be established. A timeout, disconnect or lost sync
reply provides no evidence of success.

`OBJECT_ACCEPTED` conveys a receipt for a visible mutation. Its absence does
not imply synchronous persistence. Neither retrying a request nor closing a
connection requests a sync. Protocol peers must agree on acknowledgement
semantics before use. Never silently weaken a previously negotiated guarantee.

This contract governs user data. The internal journal still protects control
decisions, ownership and recovery invariants. Its persistence does not grant
a client a durability guarantee for an unsynced write.

[Earlier durability notes](docs/durability.md) describe the previous protocol.
Their default durable acknowledgement is superseded by this section.

### 10.9 Concurrent Messages and ConnectionSync (Capability 524288)

Each storage request runs in a separate goroutine. Small RAM queries may
complete inline. No connection lock spans an RPC. Responses can arrive out of
order and carry their request ID. One WebSocket writer frames the messages.
Bounded buffers provide backpressure. Offsets and hash state remain ordered
within each upload.

Up to 1024 accepted, unfinished messages are allowed per client socket, with a shared body budget of at most `min(effective maxram budget, 10% of node RAM)`. `maxram` is the percentage value from §8.3.1. If the budget is exhausted, the
server does not continue to read (TCP backpressure, no error response, no redirection); each
terminal response or the end of a streamed upload frees up space.
`CONNECTION_SYNC` waits for previous work and does not consume this budget; more
than 256 open fences close the connection. Upload chunks have their own
frame budget. Peer sockets are duplex and excluded.

After HELLO with Capability 524288 and 8192, `OBJECT_ACCEPTED` can be sent as F: no success response for PUT/PUT_RANGE, but a correlated error response with the original opcode/request ID, including redirection on failure.
GET and other result operations continue to provide their data asynchronously;
CAS can query its comparison success as Q. This means "fire and forget" implies no implicit durability guarantee and no synchronous waiting on the sender.

`CONNECTION_SYNC` (0x0122, Q, empty body) captures all previously accepted operations for this connection, even if their goroutines are not yet running. Later messages do not extend the captured prefix. Each connection maintains a RAM map that tracks the actual local volumes and their generation; reads and subscription updates can also establish such dependencies. Once the captured operations are complete, the affected volumes are synchronized in parallel up to their target generation. A durable redo commit or completed checkpoint covering that generation satisfies the entry without a further flush (§9.6). Only completed entries are removed; newer writes are marked for the next sync.

This is followed by the response `boot:ID,receive_cut:u64` with status 200. The `receive_cut` is a temporary connection progress information, not an object version. Errors from previous F-mutations are sent before the fence response and are also returned by any fence that includes them. Failure to establish the required recovery guarantee precludes a success ACK. A channel without a fence ACK remains unconfirmed for the client; the client cannot construct a success proof from this.

Bucket/Volume switching does not trigger a flush on this path. Connection close and disconnect also do not trigger a `sync`: the connection map is discarded. A client can completely omit the sync; background checkpoints, capacity limits, or explicit volume/node closing can independently back up data without requiring a later replacement of an unfulfilled promise.

Clients send directly to the relevant owner via the Placement Map and collect
sync responses from their used owner connections. ConnectionSync neither broadcasts nor proxies requests. The existing authentication binding of a
bucket connection remains intact; multiple buckets do not share a mutable
server-side "current bucket". Client formats must independently manage
dependencies: independent payload/index writes in parallel, then wait for
visibility/CAS results before dependent requests.
Physical persistence is only requested by the FS client at its explicit
sync boundaries (§10.10). Overlapping BD write ranges require their own order;
independent stripes do not. The kernel uses
request-ID demultiplexing, event-driven reception, and completion callbacks
for Folio/writeback/asynchronous kiocb paths, instead of locking the entire
channel until the response. Storage remains in-place on stable object IDs; this is
neither a transaction nor a historical versioning API.

### 10.10 File Systems: Persistence only on explicit request

Ordinary writes, directory operations, open, close, metadata changes and
kernel writeback request visibility only. Clients order dependent changes by
observing results, including CAS outcomes. Independent writes can proceed in
parallel. The storage server never interprets filesystem data structures.

The filesystem client calls `Sync` for `fsync`, `fdatasync`, `msync(MS_SYNC)`,
`O_SYNC`, `O_DSYNC` and explicit filesystem sync. The block client does so for
FLUSH and FUA. Each call covers the relevant preceding writes on all affected
owner connections. An ordinary flush-on-close notification does not request
persistence. Explicit unmount and shutdown syncs retain their own guarantees.

For object references, capability `1048576` adds an optional `accepted:Bool`
trailer to `OBJECT_REFERENCE` with capabilities `8192` and `524288`. When
negotiated, `true` requests a tag 48 receipt for the visible change. The
connection tracks the actual volume touched. The trailer does not change the
explicit sync rule. Preserve the existing object IDs and stored formats.

The integrated S3 client explicitly calls `Sync` before acknowledging PUT or
multipart operations that promise persistence. The same rule applies to any
frontend offering a durable operation. Ordinary native writes remain eligible
for batching. A frontend cannot change another client’s sync behavior.

## 13. HTTP, WebSocket, and the Complete v1 Message Catalog

### 13.1 HTTP Introduction and Authentication

A Go `net/http` server running as a daemon serves the dashboard, administration interface, and WebSocket upgrade under the same address. **STQR is exclusively operated on the internal network of the data center without TLS**: HTTP and ws, no certificate/CA configuration. Libraries for HTTP/WebSocket handle HTTP parsing and RFC-compliant upgrade/framing; STQR only implements its own message codec. WebSocket sub-protocol: `stqr.v3`.

| HTTP Path | Method | Meaning |
|---|---|---|
| `/` and `/assets/*` | GET | Embedded Dashboard, static assets without secrets |
| `/api/session` | POST | Verify login and establish a protected browser session |
| `/api/session` | DELETE | End browser session |
| `/api/message` | POST | Exactly one binary STQR request message; binary response with the same codec |
| `/api/volumes` | POST | JSON-friendly API for VOLUME_ADD, same handler |
| `/api/volumes/{id}` | DELETE | VOLUME_REMOVE, same handler |
| `/api/volumes` | GET | Local stats snapshot filtered on volumes |
| `/api/ws` | GET + Upgrade | Authenticated clients, dashboard, and peers with role-based permissions |
| `/api/health` | GET | Authenticated local state, no automatic membership effect |

`POST /api/volumes` accepts `{name, source, path, class, size_bytes}` plus `Idempotency-Key` (128-bit hex), maps exactly to `VOLUME_ADD`, and returns `{operation_id, state, volume_id, status}`. Further administration is performed entirely through `/api/message` or `/api/ws`; a separate REST endpoint per OpCode is not required. HTTP POST requests carry the same request ID as their binary message. HTTP redirects from `/api/message` are not automatically tracked: 301 is evaluated with a binary map patch, credentials are not passed to other hosts without verification.

- Users and administrators authenticate using their private key (§16.1). For browsers, the dashboard establishes a protected session after successful verification. Origin and session are checked during upgrades.
- Node role: HTTP Basic with reserved username `node-<node-id as a 32-hex character>` and cluster token as credentials, bound to verified cluster/node ID in NODE_HELLO. The local cluster configuration provides the cluster token; usernames in the reserved node namespace are prohibited for normal accounts. Long-term, individual node credentials are possible. A cluster token makes a node a trusted cluster participant, not an end-user.
- Authentication occurs before the upgrade; there is no longer a separate `AUTH_CHALLENGE` sequence. After a successful upgrade, only binary messages are allowed. Text messages close the connection with a protocol error.

### 13.2 Primitives and Common Envelope

**Little Endian byte order.** `u8/u16/u32/u64` have fixed widths. `V` is a canonical unsigned LEB128/uvarint, with a maximum length of 10 bytes with checked u64 overflow; overly long encodings are rejected. `ID=16 bytes`, `OID/Digest=32 bytes`, `Bool=u8` with 0/1. `Blob=V(length)+bytes`, `Text=Blob` with valid UTF-8, `Vec(T)=V(count)+T*`, `Opt(T)=Bool+[T]`. Lengths/counts are checked against the remaining message/resource budget before allocation. No implicit padding bytes.

```text
Message := version:u8=1 kind:u8 opcode:u16 id:ID body:bytes-to-message-end
kind := 0 FIRE_AND_FORGET | 1 REQUEST | 2 RESPONSE | 3 PUSH | 4 CONTINUATION
ContinuationBody := parent:ID total_length:u64 offset:u64 data:Blob
ResponseBody := status:V follow_header:Blob result:opcode-specific
follow_header := Vec(TLV)
TLV := tag:V value:Blob
```

A **binary WebSocket message is exactly a STQR message**: no additional TCP length prefix and no reliance on WebSocket frame boundaries. The WebSocket library combines fragmented frames into a message. v1 allows a maximum of 16 MiB per message, with bulk data in <=1-MiB chunks. Compression in the WebSocket transport is disabled by default to avoid unnecessary CPU/memory costs and double compression.

- `id` is a unique event/operation ID in REQUEST/FF/PUSH, and the ID of the responded request in RESPONSE. In mutating object requests, it is also the persistent deduplication ID and remains unchanged in Redirect/Retry. Reuse with a different OpCode/object address/parameters/payload digest is 400. A new session may repeat the same operation ID for recovery.
- **Q** in the tables = Request with exactly one terminal response. **F** = Fire-and-forget without a success RESPONSE (agreed-upon error path see §10.9). **P** = unsolicited push. The sender can choose Q/F; F does not provide a success/durability promise to the sender. In particular, object mutations require Q if an ACK is requested. Errors in F can optionally be reported via EVENT, but are not a mandatory response.
- Requests do not block the receiving loop: SDKs/Dashboard return Futures/Promises and multiplex based on ID. A live request receives a terminal response; if the connection is interrupted or the client is cancelled, the outcome may be unknown and must be clarified with the same ID. This is not an automatic failed mutation or a membership timeout.
- §10.5 also applies to SHORT, Restore, or Partition. Processing is server-side limited, even if the client does not set a deadline. No Retry holds a connection or worker until a peer returns.
- F means "no waiting for remote response", not unlimited memory allocation. Sending occurs via a limited queue; a full queue returns `WOULD_BLOCK` locally. Critical control pushes are logged and repeated after reconnect. Telemetry can be summarized.
- P has no direct response. Semantic READY-/APPLIED-/ACK pushes are separate messages with RoundID/Sequence as a causal reference; they are necessary even though no synchronous Request/Response call is used.

**Status and Follow-up Headers:** 200 Complete data/success, 201 Created, 202 Admin operation accepted, 206 Partial content, 301 Committed by other owner including MapPatch, 302 Temporary valid target, 400 Invalid, 401 Auth, 403 ACL, 404 Missing object, 409 Control conflict, 410 Lost range, 412 CAS/Precondition, 416 Range, 499 Aborted stream, 501 Later/Unsupported function, 503 Currently not executable, 507 Physical space/Quota missing. Numerical values are represented as V, as they do not fit in u8. Tags: `1=ObjectInfo`, `2=MapPatch`, `3=Text Error`, `4=u64 RetryAfterMS` (Note: no failure timeout), `5=ID OperationID`, `6=Vec(NodeAddress)`, `7=RangeResult`, `8=ID SubscriptionID`, `50=NEXT at MAP_GET (Node:ID, Start:ObjectID, PrefixBits:u16)`, `48=CommitMark` (Capability 8192, Bucket prefix not yet confirmed). Unknown optional TLVs are skipped. Success responses can include MapPatches as an optimization. For HDD/SSD, runtime_id is Null, while it is derived from §8.1.1 for RAM. Policy.storage_strategy can only contain CACHE with a later Capability. RAM supports SINGLE and REPLICATION like HDD/SSD; ERASURE remains a later feature for all strategies.

### 13.3 Common Binary Structures

The notation `a:T,b:U` means concatenation in exactly this order. The structures referenced below are fully recursively defined; any remaining bytes in a negotiated body are considered errors. A schema extension requires version/capability negotiation. Go-in-memory layouts are not a wire format.

```text
RoundID = membership:u64,generation:u64,initiator:ID,attempt:u64
Address = node:ID,url:Text
ObjectRef = bucket:ID,object:OID,map_revision:u64,owner_epoch:u64,runtime_id:ID
ObjectInfo = length:u64,flags:u32,runtime_id:ID,
             layout_version:u16
ByteCompare = offset:u64,bytes:Blob
Precondition = expected_length:Opt(u64),absent:Bool,compare:Opt(ByteCompare)
ReadCondition = expected_length:Opt(u64),offset:u64,bytes:Blob
RangeResult = offset:u64,length:u64,total_length:u64
Transfer = mode:u8,total_length:u64,inline:Blob
  # Mode 0 INLINE carries all bytes. Mode 2 STREAM leaves inline empty.
  # A continuation carries the original opcode and has its own envelope ID.
  # Its parent identifies the request. Complete the body at total_length.
NodeAddress = node:ID,addresses:Vec(Text)
Location = node:ID,volume:ID,role:u8,actual_class:u8,fragment_index:u16,flags:u32
RangeEntry = start:OID,prefix_bits:u16,policy_version:u64,owner_epoch:u64,
             state:u8,runtime_id:ID,locations:Vec(Location)
MapPatch = membership:u64,generation:u64,revision:u64,bucket:ID,
           begin:OID,to_end:Bool,end_exclusive:OID,entries:Vec(RangeEntry),
           addresses:Vec(NodeAddress),policies:Vec(Policy)
  # end_exclusive applies only if !to_end. Entries partition [begin,end).
MapImage = revision:u64,buckets:Vec(BucketMap)
BucketMap = bucket:ID,entries:Vec(RangeEntry)
Policy = bucket:ID,version:u64,name:Text,state:u8,storage_strategy:u8,placement_mode:u8,
         redundancy:u8,replicas:u16,ec_k:u16,ec_m:u16,cache_enabled:Bool,
         cache_copies:u16,cache_budget:u64,accounting:u8,guaranteed:u64,
         unlimited:Bool,absolute:u64,metadata_reserve_ppm:u32
Grant = bucket:ID,user:ID,permissions:u32
User = id:ID,name:Text,role:u8,disabled:Bool
Member = id:ID,addresses:Vec(Text),state:u8,tags:Vec(Tag)
Tag = name:Text,value:Text
Membership = epoch:u64,cluster:ID,members:Vec(Member),excluded:Vec(ID)
StatsFilter = scope:u8,nodes:Vec(ID),volumes:Vec(ID),buckets:Vec(ID),include_ranges:Bool
StatsPart = source:ID,boot:ID,snapshot_seq:u64,part_index:u32,part_count:u32,data:Blob
Decision = membership:u64,sequence:u64,previous:Digest,digest:Digest
Proof = node:ID,record_sequence:u64,digest:Digest
Certificate = Vec(Proof)
Reservation = node:ID,volume:ID,bucket:ID,physical_bytes:u64,purpose:u8
LogicalCredit = bucket:ID,primary:ID,credit_epoch:u64,available_growth:u64
Plan = round:RoundID,base_revision:u64,digest:Digest,next:MapImage,
       policies:Vec(Policy),membership:Opt(Membership),reservations:Vec(Reservation),
       logical_credits:Vec(LogicalCredit)
RangeRef = bucket:ID,start:OID,prefix_bits:u16
Cutover = round:RoundID,range:RangeRef,old_epoch:u64,new_epoch:u64,
          source:ID,target:ID,last_sequence:u64,dedupe_digest:Digest,
          subscription_digest:Digest,plan_digest:Digest
ControlChange = decision:Decision,kind:u8,payload:Blob
  # kind 0 ADMIN: payload=AdminChange; kind 1 LOGICAL_CREDITS: payload=CreditChange
AdminChange = admin_opcode:u16,admin_body:Blob
  # admin_body follows the schema of the given C admin command.
  # USER_CREATE/USER_SET_PASSWORD carry only public keys.
  # For TOKEN_ROTATE the blob contains the cluster token for local node configs.
CreditChange = bucket:ID,credit_epoch:u64,assignments:Vec(LogicalCredit),
               source_release_proofs:Certificate
Mutation = operation_id:ID,object:ObjectRef,kind:u8,offset:u64,
           new_length:u64,precondition:Precondition,cas_scope:u8,compare:Blob,payload:Transfer
  # kind 1 PUT,2 PUT_RANGE,3 APPEND,4 TRUNC,5 DELETE,6 CAS;
  # Outside CAS, compare is empty and cas_scope=0. Payload holds replacement or append data.
AdminAck = operation_id:ID,state:u8,entity:Opt(ID)
SubscriptionDescriptor = subscription:ID,client_session:ID,object:ObjectRef,
                         ranged:Bool,offset:u64,length:u64,cursor:u64,
                         principal:ID,control_revision:u64
```

Enums:
*   `NodeState`: `0 ACTIVE, 1 DRAINING, 2 PAUSED, 3 STOPPING, 4 JOINING, 5 EXCLUDED`
*   `VolumeState`: `0 PENDING, 1 ACTIVE, 2 DRAINING, 3 DETACHED, 4 FAILED`
*   `Class`: `0 HDD, 1 SSD, 2 RAM, 3 RAMCACHE`
*   `StorageStrategy`: `0 HDD, 1 SSD, 2 RAM, 3 CACHE`
*   `Role`: `0 PRIMARY, 1 REPLICA, 2 READ_CACHE, 3 EC_DATA, 4 EC_PARITY`
*   `RangeState`: `0 STABLE, 1 PREPARED, 2 COPYING, 3 CATCHING_UP, 4 FENCED, 5 LOST`
*   `PlacementMode`: `0 COUNT, 1 EVERYWHERE`
*   `Accounting`: `0 LOGICAL, 1 PHYSICAL`
*   `Redundancy`: `0 SINGLE, 1 REPLICATION, 2 ERASURE`
*   `UserRole`: `0 USER, 1 ADMIN, 2 NODE`
*   `Health`: `0 OK, 1 WARN, 2 ERROR`
*   `Scope`: `0 LOCAL, 1 CLUSTER`
*   `AdminAck-State`: `0 REQUESTED, 1 RUNNING, 2 FULFILLED, 3 FAILED`
*   `ReasonBits`: `bit0 JOIN, 1 DRAIN, 2 VOLUME_ADD, 3 VOLUME_REMOVE, 4 LOAD, 5 CAPACITY, 6 POLICY, 7 FORCE_DISCONNECT, 8 ADMIN_TRIGGER, 9 GLOBAL_CONTROL`
*   `Purpose`: `0 GUARANTEE, 1 INFLIGHT, 2 MIGRATION, 3 OPERATING`
*   `Bucket-State`: `0 ACTIVE, 1 LOCKED, 2 DELETING`
*   `RebuildPhase`: `0 IDLE, 1 ELECTING, 2 COLLECTING, 3 SEALED, 4 PREPARED, 5 MIGRATING, 6 FINALIZING`
*   `shutdown`: `0 DRAIN, 1 SHORT, 2 CLUSTER`

Permission bits starting at 0: READ, WRITE, APPEND, DELETE, ADMIN_READ. No native LIST permission. `Grant` can only be granted by an admin; a role never arises from an enum claimed by the client.

Statistics layouts are exactly §7.1; in particular, the nested IOStats fields and fixed arrays are part of the binary schema. `StatsPart.data` is a partition of the fully serialized StatsSnapshot byte sequence, not JSON. `Location.volume` can be null if the node selects the specific volume locally within its reserved quota; the actual volume assignment appears in the StatsSnapshot. When explicit reservation/pinning is used, the ID must match.

CreditChange is communicated using the existing CONTROL\_PREPARE/READY/COMMIT/APPLIED messages. Existing credit holders stop new allocation assignments for the affected credits, finalize existing reservations, and claim their remaining allocated amount before redistribution. Only the new `credit_epoch` activates the assignments; after that, old credits cannot be used further. The control decision checks the remaining bucket usage plus all new logical growth quotas against A; a modified plan uses the same transfer agreement. This prevents a quota from being valid simultaneously for both the old and new primary.

Native object transfers do not include a checksum. Metadata and the journal remain protected.

Round/Snapshot digests are SHA-256 over canonical bytes, without their own digest field; in the case of Plan/Decision, the remaining fields are hashed in tabular order. Certificates are sorted by Node ID and contain exactly one proof from each required member. The model protects against crashes/network errors, but not against malicious authenticated cluster nodes; proofs are validated journal entries from mutually authenticated connections, not a fabricated Byzantine signature guarantee.

### 13.4 Common Session/Streaming/Statistics Messages

All `=>` layouts describe the `result` of a successful RESPONSE. Without `=>` and in the case of Q, the `result` is empty; status/sequence headers carry the completion. Error responses have an empty result. F/P never have a response layout.

| Code | Name / Sender Role / Mode | Body and successful response |
|---|---|---|
| 0x0001 | HELLO / All / Q | `min_version:u16,max_version:u16,capabilities:u64,client_name:Text` => `version:u16,capabilities:u64,node:ID,cluster:ID,membership:u64,map_revision:u64` |
| 0x0002 | PING / All / Q/F | `nonce:u64` => `nonce:u64` |
| 0x0003 | GOAWAY / Server / P | `reason:u8,operation:ID,addresses:Vec(NodeAddress),membership:u64,map_revision:u64` |
| 0x0004 | EVENT / Server / P | `cause:ID,status:V,message:Text` |
| 0x0007 | CANCEL / All / F | `operation:ID` |
| 0x0008 | STATS_GET / Admin, Node / Q | `filter:StatsFilter` => `snapshot:StatsSnapshot` or streamed as StatsPart pushes, resulting in `subscription:ID,snapshot_count:u32` |
| 0x0009 | STATS_SUBSCRIBE / Admin, Node / Q/F | `subscription:ID,filter:StatsFilter,interval_ms:u32` => `subscription:ID` |
| 0x000a | STATS_UNSUBSCRIBE / Admin, Node / Q/F | `subscription:ID` |
| 0x000b | STATS_SNAPSHOT / Server / P | `subscription:ID,part:StatsPart` |
| 0x000c | MAP_PATCH / Server / P | `patch:MapPatch` |

`REBUILD_CONFLICT/REBUILD_ABORT` are reserved preliminary messages. Their necessity, along with Reason codes and precise race semantics, will only be determined after §4.2 stress tests; do not derive a fixed GRANT/ABORT implementation from this catalog. Once a mandatory coordinator binding is established, a rejected plan will be corrected by the same coordinator; COPY/Progress identifiers always refer to the same Range/Round state.

`GOAWAY` Reason: `0 DRAINED, 1 SHORT_SHUTDOWN, 2 CLUSTER_SHUTDOWN, 3 EXCLUDED, 4 PROTOCOL_ERROR`. `HELLO` is version negotiation after HTTP authentication, without additional login. The HTTP `/api/message` endpoint supports Q with INLINE bodies; extensive streaming and push require WebSocket. The `STATS_GET` response variant is uniquely marked with the Capability and follow header tag `9=u8 encoding` (`0 INLINE, 1 PARTS`); PARTS are sent before the terminal RESPONSE, under the Request ID. A snapshot count includes the reachable nodes requested, and missing nodes are reported as a Stale contact status in the EVENT.

### 13.5 Client Object Messages

Normal clients receive only object access and the necessary routing/bucket information. No cluster statistics or volume/user access via the native bucket connection. The integrated S3 HTTP endpoint maps its key namespace separately to normal bucket objects.

| Code | Name / Mode | Body and successful response |
|---|---|---|
| 0x0100 | GET / Q | `object:ObjectRef,condition:Opt(ReadCondition)` => `info:ObjectInfo,data:Transfer` |
| 0x0101 | GET_RANGE / Q | `object:ObjectRef,offset:u64,length:u64,condition:Opt(ReadCondition)` => `info:ObjectInfo,range:RangeResult,data:Transfer` |
| 0x0102 | PUT / Q/F | `object:ObjectRef,pre:Precondition,data:Transfer` => `info:ObjectInfo` |
| 0x0103 | PUT_RANGE / Q/F | `object:ObjectRef,offset:u64,pre:Precondition,data:Transfer` => `info:ObjectInfo,range:RangeResult` |
| 0x0104 | APPEND / Q/F | `object:ObjectRef,pre:Precondition,data:Transfer` => `info:ObjectInfo,start_offset:u64` |
| 0x0105 | TRUNC / Q/F | `object:ObjectRef,length:u64,pre:Precondition` => `info:ObjectInfo` |
| 0x0106 | DELETE / Q/F | `object:ObjectRef,pre:Precondition` |
| 0x0107 | STAT / Q | `object:ObjectRef` => `info:ObjectInfo` |
| 0x0108 | CAS / Q/F | `object:ObjectRef,scope:u8,offset:u64,pre:Precondition,expected:Blob,replacement:Blob` => `info:ObjectInfo` |
| 0x0109 | OP_STATUS / Q | `operation:ID,object:ObjectRef` => `state:u8,original_opcode:u16,original_response:Blob` |
| 0x010a | SYNC_BARRIER / Q | `object:ObjectRef` => empty after confirming the previously accepted mutations of this object on this connection; cross-session evidence according to §10.8 |
| 0x010b | MAP_GET / Q | `bucket:ID,object_id:OID` => `patch:MapPatch` |
| 0x010c | BUCKET_INFO / Q | `name:Text` => `policy:Policy,permissions:u32,encrypted:Bool,packed_key:Text,public_credential:Text` |
| 0x0110 | SUBSCRIBE / Q, Capability 512 | `object:ObjectRef,subscription:ID,ranged:Bool,offset:u64,length:u64,resume:Opt(u64)` => `subscription:ID,cursor:u64,info:ObjectInfo,data:Transfer` |
| 0x0111 | UNSUBSCRIBE / Q/F, Capability 512 | `subscription:ID` |
| 0x0112 | OBJECT_UPDATE / P from Server, Capability 512 | `subscription:ID,cursor:u64,part:u32,parts:u32,change:u8,offset:u64,new_length:u64,data:Transfer` |
| 0x0113 | SUBSCRIPTION_MOVED / P from Server, Capability 512 | `subscription:ID,cursor:u64,patch:MapPatch` |
| 0x0114 | SUBSCRIPTION_ACK / F, Capability 512 | `subscription:ID,through_cursor:u64` |
| 0x0115 | BUCKET_MAINTENANCE / Q, Single-Node | `object:ObjectRef` (OID=0, only relevant for Bucket) => empty; exclusive maintenance bound to the Bucket-WebSocket session |
| 0x0116 | BUCKET_SCAN / Q, Single-Node | `object:ObjectRef` (OID=0), `after:Opt(OID),limit:u32` (1..1000) => `count:u32,(id:OID,info:ObjectInfo)*,next:Opt(OID)`; only in own maintenance session |
| 0x0117 | BUCKET_OBJECT_LIST / Q | `object:ObjectRef` (OID=0), `after:Opt(OID),limit:u32` (1..1000) => `count:u32,(id:OID,length:u64)*,next:Opt(OID)`; normal READ inventory without maintenance lock, current view in OID order, no name/prefix sorting; internal runtime and volume metadata are not outputted |
| 0x0118 | OBJECT_ACCEPTED / Q; additionally F with Capability 524288, Capability 8192 | `object:ObjectRef,opcode:u16,remaining_native_body` => original mutation result; Tag 48 contains the CommitMark; only complete inline mutations |
| 0x0122 | CONNECTION_SYNC / Q, Capability 524288 | empty => `boot:ID,receive_cut:u64`; see §10.9 |
| 0x0119 | BUCKET_SYNC / Q, Capability 8192 | `bucket:ID,mark:CommitMark` => confirmed `CommitMark`; old boot => 410 |
| 0x011a | DURABILITY_NOTICE / P, Capability 8192 | `mark:CommitMark`; before a Subscription update with accepted state |
| 0x011b | BUCKET_STATFS / Q | `bucket:ID` => `used:u64,total:u64,free:u64,available:u64,quota:u64,quota_limited:Bool`; authenticated Bucket grant is sufficient; without quota available usable cluster space, with quota additionally limited; see `docs/space.md` |
| 0x011c | BUCKET_OBJECT_LEASE / Q | `ObjectRef,readonly:Bool` => `mode:u8=1,token:ID`; general exclusive object lease for all members. READ as well as RW WRITE for acquisition; each object operation retains its regular grant, DELETE always requires DELETE. RO prohibits all mutations. The old name BUCKET_BLOCK_MAINTENANCE remains as an SDK alias. The server does not interpret FS/disk/stripe formats. The original session remains bound, routed helper sockets carry out the grant in the header X-STQR-Maintenance. General object leases allow internal range migrations; clones follow §5.9. Space pressure goes to the solver. In case of a 503 due to failure, §14.1 applies. 507 only applies when there is no suitable cluster space. |
| 0x011d | BUCKET_MAINTENANCE_END / Q | `ObjectRef` => empty; only the original Owner session; ALL share before ACK |
| 0x0123 | INVALIDATE / Q | `object:ObjectRef,subscription:ID,ranged:Bool,offset:u64,length:u64,resume:Opt(u64)` => once `subscription:ID,cursor:u64,info:ObjectInfo,data:Transfer`; thereafter, exactly one payload-free `OBJECT_UPDATE(change=6 INVALIDATED)` upon the next object change and subscription termination |

**Compatibility with master at b824a3c.** The catalog includes proposed
operations. The bucket socket does not implement OP_STATUS, SYNC_BARRIER,
BUCKET_MAINTENANCE, BUCKET_SCAN, BUCKET_OBJECT_LEASE or BUCKET_MAINTENANCE_END.
Use the sync mechanisms in §§10.8–10.9 and follow §10.3 for uncertain outcomes.
BUCKET_FORMAT_OPEN is an administrative request (§5.1.1). Ordinary clients
select the format during upgrade.

CAS Scope `0 RANGE,1 OBJECT`; OP_STATUS State `0 UNKNOWN,1 PENDING,2 COMMITTED,3 FAILED,4 EXPIRED`. UNKNOWN/EXPIRED does not guarantee "never executed". ObjectUpdate Change `0 REPLACE,1 RANGE_WRITE,2 APPEND,3 TRUNC,4 DELETE,5 RESYNC_REQUIRED,6 INVALIDATED`. SUBSCRIBE/INVALIDATE/UNSUBSCRIBE/ACK require HELLO capability `512`; without support, Q => 501 and F is not sent. The initial SUBSCRIBE or INVALIDATE response does not occupy an update journal space and therefore does not require an additional ACK. During snapshot creation, SUBSCRIBE updates and subsequent SUBSCRIBE pushes that are already buffered are confirmed via their cursors; the final INVALIDATED does not require an ACK. The first SUBSCRIBE implementation publishes complete replacement snapshots, DELETE, or explicit RESYNC_REQUIRED; incomplete or unknown partial update sets invalidate the client snapshot.

**Large payloads.** Stream mode 2 uses continuation frames. Each carries
between one byte and 1 MiB of data, beginning at offset zero and continuing at the next
unwritten offset. The parent request ID, opcode and total length must match.
An upload starts with its request header. A download ends with the original
request’s response. These frames cannot initiate operations. An endpoint
that lacks support for this encoding must reject it without applying a
partial mutation. Mode 1 is retired.

The transport may deliver the bytes of a single GET,
GET_RANGE, PUT, PUT_RANGE, APPEND or subscription snapshot incrementally.
All bytes belong to the original request. The transport must reject gaps,
overlaps and inconsistent lengths. Buffering is bounded. An interrupted
upload must never publish a partial mutation. Discard incomplete reads.
There is one mutation and one result regardless of payload size.

### 13.6 Node/Selection/Plan/Replication Messages

Only authenticated NODE role, bound to Membership Epoch. In the table, `P` means permanent/periodic state transmission without a correlated RESPONSE. On Q/F variants, human diagnostic tools can wait, normal peer flows primarily use PUSHES.

**Catalog Definition:** This section also documents historical
messages and procedures for snapshot, catch-up, source-fence, cutover,
replica topology, and quota checkpoints. These entries are solely for
the purpose of maintaining compatibility and replaying existing decisions.
They do not prescribe the creation of additional workers, write barriers,
payload checksums, or migration procedures. New operations follow §§2.3, 4.3, 5.9, and 10.5.

| Code | Name / Mode | Body and successful response |
|---|---|---|
| 0x1000 | NODE_HELLO / Q | `cluster:ID,node:ID,membership:u64,addresses:Vec(Text),boot:ID` => `membership:Membership,control_sequence:u64,generation:u64,map_revision:u64` |
| 0x1001 | JOIN / Q | `member:Member,cluster:ID` => `membership:Membership` (after committed capture) |
| 0x1002 | RESUME_STATE / P | `node:ID,control:ControlWire,proofs:Vec(Proof)` |
| 0x1003 | REBUILD_NEEDED / F | `membership:u64,generation:u64,reasons:u64,state_sequence:u64` |
| 0x1004 | REBUILD_OFFER / P | `round:RoundID,candidate:ID,reasons:u64` |
| 0x1005 | REBUILD_CONFLICT / P | `round:RoundID,holder:RoundID,preferred:ID` |
| 0x1006 | REBUILD_ABORT / P | `round:RoundID,reason:u8,preferred:ID` |
| 0x1007 | STATS_FRAGMENT / P | `round:RoundID,part:StatsPart,control_sequence:u64,pending_changes:Vec(ID)` |
| 0x1008 | REBUILD_SEALED / P | `round:RoundID,certificate:Certificate` |
| 0x1009 | PLAN_PREPARE / P | `plan:Plan,decision:Decision` (large via ControlTransfer) |
| 0x100a | PLAN_READY / P | `round:RoundID,decision:Decision,status:V,proof:Proof` |
| 0x100b | PLAN_COMMIT / P | `round:RoundID,decision:Decision,certificate:Certificate` |
| 0x100c | PLAN_APPLIED / P | `round:RoundID,decision:Decision,proof:Proof` |
| 0x100d | COPY_BEGIN / Q/F | `round:RoundID,range:RangeRef,source:ID,target:ID,snapshot_seq:u64,transfer:ID` |
| 0x100e | COPY_RECORD / P | `transfer:ID,record_sequence:u64,record:Blob` |
| 0x100f | COPY_END / P | `transfer:ID,last_sequence:u64` |
| 0x1010 | APPLY_LOG / P | `round:RoundID,range:RangeRef,first_sequence:u64,records:Vec(Blob)` |
| 0x1011 | RANGE_PROGRESS / P | `round:RoundID,range:RangeRef,copied_physical:u64,durable_sequence:u64,remaining_physical:u64,handoff_pending:u64` |
| 0x1012 | SOURCE_FENCE / Q/F | `cutover:Cutover` => `last_sequence:u64,fence_proof:Proof` |
| 0x1013 | CUTOVER_PREPARE / P | `cutover:Cutover,source_proof:Proof,target_proof:Proof,decision:Decision` |
| 0x1014 | CUTOVER_READY / P | `cutover:Cutover,decision:Decision,status:V,proof:Proof` |
| 0x1015 | CUTOVER_COMMIT / P | `cutover:Cutover,decision:Decision,certificate:Certificate` |
| 0x1016 | CUTOVER_APPLIED / P | `cutover:Cutover,decision:Decision,proof:Proof` |
| 0x1017 | CLEANUP / Q/F | `round:RoundID,range:RangeRef,through_epoch:u64` |
| 0x1018 | FINALIZE_PREPARE / P | `round:RoundID,decision:Decision,needrebuild:Bool` |
| 0x1019 | FINALIZE_READY / P | `round:RoundID,decision:Decision,proof:Proof` |
| 0x101a | FINALIZE_COMMIT / P | `round:RoundID,decision:Decision,certificate:Certificate` |
| 0x101b | FINALIZE_APPLIED / P | `round:RoundID,decision:Decision,proof:Proof` |
| 0x101c | REPLICA_PREPARE / Q | `header:Blob(ReplicaMutationHeaderV1)` => `already_prepared:u8`; reserves a limited payload transfer or confirms the same persistent request |
| 0x101d | REPLICA_READY / Q | `header:Blob(ReplicaMutationHeaderV1)` => empty after complete verification and permanent, invisible preparation; primary fingerprint and original result must match exactly |
| 0x101e | REPLICA_COMMIT / Q | `header:Blob(ReplicaMutationHeaderV1)` => empty only after permanent decision and local, atomic publication; exclusively bound primary |
| 0x101f | REPLICA_COMMITTED / Q | `header:Blob(ReplicaMutationHeaderV1)` => `state:u8`; persistent state of the identical, bound request, no new commit |
| 0x1020 | REPLICA_ABORT / Q | `header:Blob(ReplicaMutationHeaderV1)` => empty; only before commit, retains abort record against delayed preparation |
| 0x1021 | CONTROL_PREPARE / P | `change:ControlChange` |
| 0x1022 | CONTROL_READY / P | `decision:Decision,status:V,proof:Proof` |
| 0x1023 | CONTROL_COMMIT / P | `decision:Decision,certificate:Certificate` |
| 0x1024 | CONTROL_APPLIED / P | `decision:Decision,proof:Proof` |
| 0x1025 | NODE_STATE / P | `node:ID,state:u8,state_sequence:u64,operation:ID` |
| 0x1026 | SHUTDOWN_PREPARE / P | `shutdown:ID,mode:u8,membership:u64` |
| 0x1027 | SHUTDOWN_READY / P | `shutdown:ID,node:ID,control_sequence:u64,proof:Proof` |
| 0x1028 | SHUTDOWN_STOP / P | `shutdown:ID,certificate:Certificate` |
| 0x1029 | SUBSCRIPTIONS_HANDOFF / P, later | `round:RoundID,range:RangeRef,last_object_sequence:u64,descriptors:Vec(SubscriptionDescriptor),events:Vec(Blob),digest:Digest` |
| 0x102a | SUBSCRIPTIONS_READY / P, later | `round:RoundID,range:RangeRef,digest:Digest,proof:Proof` |
| 0x102b | CONTROL_TRANSFER_BEGIN / F | `operation:ID,opcode:u16,length:u64` |
| 0x102c | CONTROL_TRANSFER_END / F | `operation:ID` |
| 0x102d | MEMBERSHIP_PREPARE / P | `decision:Decision,next:Membership,forceful:Bool,accept_data_loss:Bool,external_fencing_confirmed:Bool` |
| 0x102e | MEMBERSHIP_READY / P | `decision:Decision,status:V,proof:Proof` |
| 0x102f | MEMBERSHIP_COMMIT / P | `decision:Decision,certificate:Certificate` |
| 0x1030 | MEMBERSHIP_APPLIED / P | `decision:Decision,proof:Proof` |
| 0x1031 | RAM_RESTORE / Q/F | `range:RangeRef,runtime_id:ID,target:ID,transfer:ID` => `runtime_id:ID,last_sequence:u64` |
| 0x1032 | RUNTIME_RESET_PREPARE / P | `decision:Decision,range:RangeRef,previous_runtime:ID,new_runtime:ID,empty_proofs:Certificate` |
| 0x1033 | RUNTIME_RESET_READY / P | `decision:Decision,proof:Proof` |
| 0x1034 | RUNTIME_RESET_COMMIT / P | `decision:Decision,certificate:Certificate` |
| 0x1035 | RUNTIME_RESET_APPLIED / P | `decision:Decision,proof:Proof` |
| 0x1036 | PEER_ADMIN_REQUEST / Q | `actor:ID,username:Text,operation:ID,opcode:u16,body:Blob` => complete internal RESPONSE body (`status:V,follow_headers:Blob,result`); only after NODE_HELLO, target verifies the current admin account itself |
| 0x1037 | PEER_VERIFY_ADMIN / Q | `actor:ID,username:Text` => `actor:ID,username:Text`; counterpart to the same bound peer connection, matching with the current authoritative account status, no role assertion and no membership/commit record |
| 0x1038 | PEER_DIRECTORY / F, Q for diagnostics | `cluster:ID,sender:ID,nodes:Vec(NodeAddress)`; only verified peer identity, sender ID must match the bound peer; persists/unifies contact information and distributes changes, no membership or placement authority |
| 0x1040 | GLOBAL_RESERVE / Q | `claim:GlobalClaim` => empty; permanent reservation of the global membership/admin slot |
| 0x1041 | GLOBAL_PREPARE / Q | `proposal:GlobalProposal` => `proof:Proof`; complete, hashed and flushed system object graph is a prerequisite for READY |
| 0x1042 | GLOBAL_COMMIT / Q | `schema:u16=1,decision:Decision,ready:Blob(Certificate)` => `proof:Proof`; exactly one READY for each bound participant |
| 0x1043 | GLOBAL_APPLY / Q | `schema:u16=1,decision:Decision` => `proof:Proof`; only after permanent COMMIT, publication of the system head and installation of the runtime view |
| 0x1044 | GLOBAL_RELEASE / Q | `schema:u16=1,decision:Decision,applied:Blob(Certificate)` => `proof:Proof`; exactly ALL-APPLIED, repeatable even after release |
| 0x1045 | GLOBAL_ABORT / Q | `claim:GlobalClaim` => `proof:Proof`; persistent rejection of an uncommitted round, even without prior reservation |
| 0x1046 | GLOBAL_NODE_INFO / Q | `schema:u16=1` => `schema:u16=1,node:ID,metadata_volume:ID,class:u8,current:Blob(NodeHelloAck),head:Digest,system_image:Digest` |
| 0x1047 | GLOBAL_SYSTEM_CHUNK / Q | `schema:u16=1,object:Digest,offset:u64,total:u64,data:Blob,final:Bool` => `next_offset:u64`; maximum 1 MiB of data, final content against object digest checked |
| 0x1049 | PURGE_DELETED_BUCKET / Q | `claim:Blob(GlobalClaim),bucket:ID,description_revision:u64` => empty after removal of all local object/retry entries; only already committed DELETE intents, release mutation lock between limited pages |
| 0x104a | VOLUNTARY_LEAVE / Q | `node:ID` => empty after ALL-RELEASED and permanently completed coordinator request; the bound sender must exit on its own |
| 0x104c | CLUSTER_STOP_CERT / Q | `schema:u16=1,decision:Decision,applied:Blob(Certificate)` => empty after permanent takeover of STOP; all members must be represented in the certificate, and the own APPLIED record must exactly match |
| 0x104d | BUCKET_OWNER_INVENTORY / Q | `schema:u16=1,bucket:ID,user:ID,username:Text,required_permission:u32,owner_map_digest:Digest,after:Opt(OID),limit:u32` => `records:Vec(oid:OID,length:u64),more:Bool,[next:OID]`; maximum 1000 records, current account/ACL check, only local authoritative objects, system bucket excluded |
| 0x104e | VERIFY_FRONTEND_OPERATION / Q | `operation:ID,binding_digest:Digest` => empty when a genuinely active, already authenticated frontend request is in progress; the originating node checks the context, bucket, and original permissions again |
| 0x1050 | RANGE_RESERVE / Q | `plan:RangeHandoffPlan` => empty; permanently reserve the complete previous parent range and physical target capacity |
| 0x1051 | RANGE_SNAPSHOT_BEGIN / Q | `schema:u16=1,plan:Digest,final:Bool` => empty |
| 0x1052 | RANGE_OBJECT_BEGIN / Q | `schema:u16,plan:Digest,transfer:ID,record:RangeObjectRecord,[base_digest:Digest]` => empty; Schema 1: complete logical extents, Schema 2: in-place delta of a shadow copy with `base_digest`, Schema 3 no longer used |
| 0x1053 | RANGE_OBJECT_CHUNK / Q | Schema 1: `schema:u16=1,plan:Digest,transfer:ID,offset:u64,data:Blob` => empty; maximum 1 MiB of data, sparse gaps excluded |
| 0x1054 | RANGE_OBJECT_END / Q | `schema:u16=1,plan:Digest,transfer:ID` => empty; permanently write the canonical version before the import memo |
| 0x1055 | RANGE_REQUEST_RECORDS / Q | `schema:u16=1,plan:Digest,records:Vec(RangeRequestRecord)` => empty; maximum 64 records |
| 0x1056 | RANGE_SNAPSHOT_END / Q | `schema:u16=1,plan:Digest,digest:Digest` => `digest:Digest` for bulk or `proof:Proof` for final READY status |
| 0x1057 | RANGE_COMMIT / Q | `commit:RangeHandoffCommit` => `proof:Proof`; exactly binds both READY records |
| 0x1058 | RANGE_DONE / Q | `schema:u16=1,plan:Digest` => `proof:Proof`; target only after source cleanup, source completed after target record |
| 0x1059 | RANGE_OBSERVE / Q/F | `plan:Blob(RangeHandoffPlan),commit:Blob(RangeHandoffCommit)` => empty when Q; non-involved nodes merge committed Map snippets |
| 0x105a | RANGE_ARCHIVE / Q | `offset:u64` => `next_offset:u64,done:Bool,records:Vec(Blob(plan:Blob,commit:Blob))`; maximum 24 records or 1 MiB |
| 0x105b | RANGE_OBJECT_PROBE / Q | `schema:u16=1,plan:Digest,record:RangeObjectRecord` => `present:Bool,[digest:Digest]`. When `present=false`, optionally return `base_digest:Digest,page_size:u32=4096,count:u32,hashes:Digest[]` for a suitable dense raw shadow copy up to 64 MiB. Verify the memo and actual base bytes. |
| 0x105c | RANGE_ABORT / Q | `plan:RangeHandoffPlan` => empty; permanently reject before FENCE/READY/COMMIT on both participants, even without a previous RESERVE; delayed RESERVE of the same round ID is rejected |
| 0x105d | RANGE_RAM_STATE / Q | `schema:u16=1,plan:Digest` => `schema:u16=2,holding_boot:ID,source_boot:ID,live_ready:Bool,committed:Bool,digest:Digest,ready_proof:Opt(Proof),logical_used:u64`; READY is only live in the holding RAM process |
| 0x105e | RANGE_RAM_LOST_OFFER / Q | `plan:Blob(RangeHandoffPlan),old_source_boot:ID,new_source_boot:ID` => empty; closes a non-committed RAM offer after confirmed process change and without a surviving sealed target state |
| 0x105f | RANGE_RAM_LOST_COMMIT / Q | `commit:Blob(RangeHandoffCommit),old_source_boot:ID,new_source_boot:ID` => `proof:Proof`; takes over exclusively the historical commit decision when both old RAM copies are lost and keeps the lost runtime unreadable |
| 0x1060 | QUOTA_CHECKPOINT / Q | `schema:u16=1,claim:Blob(GlobalClaim),buckets:Vec(bucket:ID,measure_usage:Bool)` => JSON `QuotaNodeSnapshot` (historical). New quota decisions follow §5.5.1. |
| 0x1061 | QUOTA_REQUEST / Q | `schema:u16=1,transfer:ID,bucket:ID,quota_epoch:ID,needed:u64` => `granted:Bool,[grant:Blob(QuotaGrant)]`; Sender reserves free credits permanently before responding |
| 0x1062 | QUOTA_GRANT / Q | `grant:QuotaGrant` => `received:Proof`; Recipient writes the credit permanently before responding; repetition remains idempotent |
| 0x1063 | QUOTA_ACK / Q | `schema:u16=1,transfer:ID,received:Proof` => empty; only the bound recipient confirms the transfer |
| 0x1064 | BUCKET_OWNER_USAGE / Q | `schema:u16,bucket:ID,user:ID,username:Text,owner_map_digest:Digest` => `used:u64`; Schema 1 for delegated current admins, Schema 2 only between current cluster members for internal capacity/reservation aggregation (`user=0,username=""`); incrementally maintained live bytes per owner; Map deviation or necessary unreachable owner provides 503 instead of partial measurement |
| 0x1065 | FORCE_ADMIN_REQUEST / Q | `schema:u16=1,user:ID,username:Text,operation:ID,body:Blob(FORCE_DISCONNECT)` => `status:u16,result:Blob`; Recipient checks current admin and coordinates only as the lowest remaining node ID |
| 0x1066 | FORCE_RANGE_ENVELOPE / Q | `schema:u16=1,claim:Blob(GlobalClaim),opcode:u16,body:Blob` => Response of the internal range command; exclusively under an exact, self-owned FORCE slot and with a bound peer, only snapshot/probe/state/commit recovery |
| 0x1067 | FORCE_RANGE_RECOVERY / Q | `schema:u16=1,claim:Blob(GlobalClaim),action:u8,payload`; `0:offset:u64` => JSON `{Next,Done,Reports}` (max. 24 participant states); `1:plan:Blob(RangeHandoffPlan)` cancels unconfirmed offer; `2:plan:Blob` terminates a committed participant claim that is incomplete due to exclusion; `3:plan:Blob` completes an existing SOURCE-COMMIT on the surviving target; `4:plan:Blob` secures a sealed target state for takeover by the FORCE system graph; Actions 1..4 => empty |
| 0x1068 | FORCE_CONTROL_STATE / Q | `schema:u16=1` => JSON `{Schema,Node,Current,Slot,Committed}`; COMMIT along with Proposal, ALL-READY and own durable COMMIT-Proof; only bound control participants |
| 0x1069 | FORCE_CONSTRUCTION / Q | `claim:Blob(GlobalClaim)` => empty after permanent construction barrier; only the initiator of the exact reserved FORCE slot |
| 0x1070 | FORCE_ADOPT_COMMIT / Q | `schema:u16,user:ID,username:Text,request:Blob(FORCE_DISCONNECT-Body),proposal:Blob(GlobalProposal),ready:Blob(Certificate),witness:Proof` => `applied:Proof`; exclusively takes over a previously binding, locally prepared parent decision |
| 0x1072 | QUOTA_PHYSICAL / Q | `JSON(GlobalClaim)` => `JSON{Node,Volumes:[{ID,Class,Free,Active,Usage:[{Bucket,Logical,Physical,Objects}]}]}`; exclusively for the own identical ALL slot, candidates for physical commitments |
| 0x1073 | QUOTA_PREVIEW / Q | `bucket:ID` => `JSON{volume_id:remaining_own_physical,...}`; only authenticated cluster members, administrative preview, no admission proof |
| 0x1074 | REPLICA_MUTATION_CHUNK / Q | `header:Blob(ReplicaMutationHeaderV1),offset:u64,data:Blob` => empty; strictly continuous, at most 1 MiB per chunk |
| 0x1075 | REPLICA_TOPOLOGY_READY / Q | `schema:u16=1,plan:Digest` => `proof:Proof`; in Plan Schema 5 additionally `logical_used:u64`; permanent readiness for Replica-Remove or Primary-Role handover without open data commit, bound to the reserved plan |
| 0x1076 | REPLICA_TOPOLOGY_CLEANUP / Q | `schema:u16=1,plan:Digest` => empty; removes only the object/retry copies that are no longer actually required on the old volume, after a mandatory Replica-Remove or Volume-Change, before Target-DONE |
| 0x1077 | REPLICA_ABORT_HISTORY / Q, Capability 16384 | `schema:u16=1,plan:Digest,count:V,(RequestRecord,binding_epoch:u64,binding_sequence:u64,set_hash:Digest,status:u16,previous_length:u64)*`; at most 64 records, only terminal terminations of the reserved range from the previous Primary to the target; permanent takeover before READY, no Payload/COMMIT takeover |
| 0x1071 | VOLUME_RECOVERY_READY / Q | `claim:Blob(ControlClaim),image:Digest` => `ready:Proof`; exclusively from the participant bound to the claim, only for the identical locally persisted READY decision |

The additional Q-routing paths describe the specific single-primary prototype.
They require `NODE_HELLO` and do not silently replace the separately planned P-variants. The plan digest is SHA-256 of its binary representation.

PG administration uses its own messages; this does not silently extend the existing object client policy:

**Transition to central PG storage policies (§5.2):** The following table with `schema=1` and the previously flat `Policy` layout document the current state. For the target model, PG descriptions and SET messages must be explicitly versioned: They transfer the complete PG storage policy, including node selection, and bind immutable PG versions. Bucket creation and PG switching must reference a specific PG ID; a previously `group=null` will be mapped to an explicit default PG during upgrade. Existing, differing bucket storage contracts are transferred to corresponding PGs and receive the following: `BUCKET_SET_POLICY` must not create any storage overrides in the target model. Effective storage values resolved from the PG on the client side are mere projections, not a second configuration source. The versioned range/map representation must unambiguously bind PG ID and effective PG version, even with partially modified buckets. Existing frames must not be silently reinterpreted or extended.

| Opcode | Message | Body / Response |
|---|---|---|
| 0x2030 | PLACEMENT_GROUP_LIST / Q | `schema:u16=1,after_group_id:Text,limit:u32` => `Text(JSON{groups,next})`, maximum 1000 groups |
| 0x2031 | PLACEMENT_GROUP_SET / Q | `schema:u16=1,group:ID,expected_revision:u64,name:Text,nodes:Blob(JSON PlacementNode[])` => Existing Admin-ACK; Revision 0 applies; Modified used mask initially receives Desired-Status (202) |
| 0x2032 | PLACEMENT_GROUP_DELETE / Q | `schema:u16=1,group:ID,expected_revision:u64` => Admin-ACK; Referenced/Recently modified groups return 409 |
| 0x2033 | BUCKET_SET_PLACEMENT_GROUP / Q | `schema:u16=1,bucket:ID,expected_policy_version:u64,group:Opt(ID)` => Admin-ACK; Change is performed via Desired-Policy |

**Implemented Central PG Path:** The PG catalog uses `schema=2`. Each
Effective/Desired version contains `version`, `node_selection`, `nodes`, optional
`failure_domains` and `storage` with class, historical codec fields, placement mode,
redundancy/ACK and read cache settings. The previous flat policy bytes
remain unchanged as derived projections; server-side bucket/range mappings
bind them to the effective PG version. System images check for compatibility.
Old flat admin requests select a central compatibility PG for their
storage contract; they do not modify a shared PG or create overrides.

| Opcode | Current additional path | Body / Response |
|---|---|---|
| 0x2031 | PLACEMENT_GROUP_SET / Q, Schema 2 | `schema:u16=2,group:ID,expected_revision:u64,name:Text,settings:Blob(JSON PlacementMask)` => Admin-ACK; the server assigns the version number of the new PG version |
| 0x2033 | BUCKET_SET_PLACEMENT_GROUP / Q, Schema 2 | `schema:u16=2,bucket:ID,expected_policy_version:u64,group:Opt(ID),limits:BucketLimitsWire` => Admin-ACK; missing PG means default PG |
| 0x2034 | BUCKET_CREATE_IN_GROUP / Q | `schema:u16=1,bucket:ID,name:Text,group:ID,limits:BucketLimitsWire[,encrypted:Bool[,packedOwnerKey:Text]]` => Admin-ACK. Creating an encrypted prefix requires a sealed key for the authenticated owner. Other creations omit the packedOwnerKey. |
| 0x2035 | BUCKET_GROUP_CAPACITY / Q | `schema:u16=1,group:ID,bucket:ID,strategy:u8,profile:u8,overhead:u32`; Schema 2 adds `accounting:u8` at the end => Preview of quota under the target PG mask; Class from the PG, Null-Bucket-ID for new creation |
| 0x2036 | VOLUME_ADD_WITH_GROUPS / Q, node-local | previous VOLUME_ADD body, followed by `schema:u16=1,groups:Vec(ID)` => Admin-ACK; persistent placement lock until inclusion in the selected lists |
| 0x2037 | VOLUME_PLACEMENT_RELEASE / Q, node-local | `volume:ID` => Admin-ACK after checking list additions; incomplete blacklist changes result in a 409 |
| 0x2038 | USER_LIST_PAGE / Q | `schema:u16=1,after_name:Text,limit:u32,query:Text,ids:Vec(ID)` => `Text(JSON{users,next,total,all_total,node,boot,captured_ns})`; for each User ID, Name, numerical role, Disabled-status, and cumulative logical `read_bytes`/`write_bytes` as decimal strings, no verifier |
| 0x2039 | BUCKET_LIST_PAGE / Q | Same request as USER_LIST_PAGE => `Text(JSON{buckets,next,total,all_total,active,locked})`; no internal retry confirmations |

`BucketLimitsWire = accounting:u8,guaranteed:u64,unlimited:Bool,absolute:u64,metadata_reserve_ppm:u32`.
PG-Listen and deletion operations maintain Schema 1; PG-list entries supplement the derived counters `bucket_count` and `pending_buckets`. When adding a volume, attached lists are added to the existing global PG commit path. The local lock survives restarts; volumes are reported as PENDING and only achieve regular placement targets after being safely released. A committed Desired-Whitelist can already use the new volume for migration, while its old version continues to exclude it; a Blacklist must already effectively exclude the volume.
The administration displays "Continue PG-list" for interrupted operations.

Existing ranges maintain their effective PG version until their data is safely transferred or reconfigured according to the target policy. Released target versions become effective per range; only after all affected bucket transitions is the PG change overall considered complete (§5.3). The system PG is maintained exclusively by membership. Local node admin wrappers cannot execute these global messages; NODE_SHUTDOWN allows only DRAIN/SHORT (0/1), not CLUSTER (2).

The specific global control path also uses the child `3=CLUSTER_SHUTDOWN`.
Its immutable system manifest binds Shutdown ID, Initiator, Membership Epoch, and Control Sequence. PREPARE holds new object mutations and flushes all local volumes to READY. This slot receives the lock during crashes; after release, the committed manifest receives it until the actual process restart. STOP is only distributed after ALL-APPLIED/ALL-RELEASE. A node without STOP remains halted; the stored certificate is delivered upon reconnect. The local STOP marker identifies the completed Shutdown ID upon the next process start. Old certificates cannot restart this new process. Membership and Placement do not change. A delivery deadline for STOP can only delay the delivery, never replace a missing READY confirmation.

```text
RangeHandoffPlan = schema:u16=2,before:Blob(MapPatch),after:Blob(MapPatch),
                   source:ID,target:ID,volume:ID,moving_start:OID,
                   moving_prefix:u16,deprecated:u8=0,physical_reserve:u64,attempt:ID
# Schema 3 adds replica_add:Bool=true. Schema 4 adds replica_remove:Bool=true.
# Both affect the entire parent range and retain its primary location.
# Schema 5 adds replica_promote:Bool=true (role change only).
# Schema 6 adds replica_relocate:Bool=true (another volume on the same node).
# Schemas 3..6 are exclusive. 5/6 require capability 16384 and protocol marker 2.
RangeHandoffCommit = schema:u16=2,plan:Digest,snapshot:Digest,
                     source_ready:Proof,target_ready:Proof,logical_used:u64
# Schema 3 adds quota_used:u64 for physical absolute credits.
RangeObjectRecord = bucket:ID,object:OID,length:u64,
                    deleted:Bool
RangeRequestRecord = request:ID,record:RangeObjectRecord,
                     fingerprint:Digest,offset:u64
ReplicaMutationHeaderV1 = JSON{Schema:1,Volume:ID,Request:RequestRecord,
                              Binding:{Epoch:u64,Sequence:u64,SetHash:Digest},
                              Opcode:u8,Offset:u64,Length:u64,
                              Expected:Base64,Options:MutationOptions}
# RequestRecord binds ID, Key{Bucket,Object}, Fingerprint and Result{Info,Offset}.
# Opcode: 1 PUT, 2 PUT_RANGE, 3 APPEND, 4 TRUNC, 5 DELETE, 6 CAS.
# States: 1 PREPARED, 2 DECIDED, 3 PUBLISHED, 4 ABORTED.
```

`attempt` is a round ID generated before the first reservation, and remains unchanged by Retries. After a confirmed rejection, the same parent can be rescheduled with a new round ID. Plan Schema 1 without `attempt` is only used for older journal entries. A target that has been rejected by FENCE cannot leave an unresolved active Source Slot. Unclaimed fragments of terminated offers are cleaned up page by page; current local owners and new active transfers have priority during this process.

The previous Claim Schema 2 included `frozen_buckets`. For older entries, the original encoding must remain verifiable. New operations do not use Bucket Fences.

Recovery also uses a control child `4` with Claim Schema `6`: Following the existing exclusion fields are `expected_membership:u64`, `already_retired:Vec(ID)` and `mode:u8`. Mode 1 prepares a fenced Node recovery (`accept_data_loss=false`); Mode 2 takes over volumes and adds `target:ID,origins:Vec(Digest),volumes:Vec(ID)` (each canonically sorted). Mode 2 has an empty exclusion list and receives the Membership Epoch; Mode 1 removes the named nodes and increments them. All surviving or current members are required. The system manifest extension `VolumeRecoveries` binds the original map patch, the HOLD/takeover range, and the complete inherited volume group to each origin. FORCE_ADOPT_COMMIT Schema 2 immediately after `schema:u16` includes a `recover_only:Bool`; Schema 1 remains unchanged. Already committed volume takeovers also count as recurring parent decisions.

The explicit FORCE path uses child `4` and claim schema `3`.
After `required`, the historical vector field (empty for new claims) is followed by:
`operation:ID,administrator:ID,username:Text,accept_data_loss:Bool,external_fencing_confirmed:Bool,nodes:Vec(ID)`.
The exclusion list is non-empty, unambiguous, and sorted by Node ID; both
permissions must be true. All remaining members must be present.
The decision digest binds these fields, including the administrative
order. A FORCE slot prevents new local object mutations and normal
range transitions. Cleanup operations verify this lock immediately before each
physical deletion under the same mutation lock.

Under ALL-Survivor reservation, interrupted transitions are reconciled:
Unconfirmed offers with a live source can be permanently rejected,
even after READY; the target is first closed. Existing COMMITs are
never reverted. If both participants survive, the existing COMMIT
is completed at the target before quota levels are captured. If a
committed target is excluded, its obsolete source copy is not a substitute for
potentially newer target writes. A surviving sealed target state of
an excluded source is privately held and only authoritative through the new
system graph. Unsealed fragments do not confer authority.

Before changes to range data, under ALL-Survivor reservation, a permanent construction barrier of 0x1069 is set on each remaining node.
A previously aborted exclusion round restores the previous control slot and
coordinator order; once construction begins, the same round is
restarted, instead of silently discarding prepared transfers.

Claim Schema `4` extends Schema 3 by adding `expected_membership:u64` at the end:
This is the original epoch observed by the administrator. If a previously committed membership COMMIT is reconstructed, the original request, including the operation ID, remains associated with it. Schema `5` then adds `already_retired:Vec(ID)` for victims whose normal cooperative exit was already decided by a known previous COMMIT. This list requires a locally existing membership proof and should not contain any arbitrary historical or already excluded IDs. Schema-3 digests remain unchanged.

0x1068 collects actual global COMMIT proofs, including the exact `ALL-READY` certificate; `READY` alone is never issued as a COMMIT. Over 0x1070, surviving participants retain the same previously committed decision before the new exclusion round. This includes administration, cluster shutdown, joining, cooperative exit, and a previous FORCE-COMMIT. A COMMIT that exists only on the bound joining candidate is also considered. An administrator access that was previously revoked by the parent COMMIT remains revoked. Overlapping applied parent decisions are archived as permanent predecessors; previous operation IDs remain answerable after further FORCE and restart. This does not replace missing proofs for excluded nodes.

The replacement of a previously `uncommitted` FORCE construction and a bound, still uncommitted joining is not yet fully implemented. These cases result in 409 errors; private, sealed data cannot be discarded for the sole purpose of continuing administration.

For this new allocation, the QUOTA_CHECKPOINT schema `2` adds the `planned_system_image:Digest` claim. The measurement uses exactly this pre-transferred candidate, without publishing it. Newly marked `LOST` ranges do not count as old copies to be deleted; taken over and sealed target objects are counted. `FORCE` creates new quota epochs from this allocation. Unconfirmed transfers of old epochs remain as historical debits; they are neither refunded nor re-applicable and do not block subsequent administration. Already repaired `LOST` ranges are not re-cleaned by delayed historical `PREPARE` operations.

The specific logical or physical quota path distributes a finite absolute quota as writing budgets to the nodes. The sum of all budgets corresponds to the bucket limit. A node confirms growth exclusively from its own budget; an already existing budget does not require an accessible central coordinator. In case of shortage, an independent worker collects free credits from other members. Small `APPEND` operations preferably receive reusable budgets of at least 64 KiB. If all queried members are reachable and sufficient credits are available, 507 is executed. An unreachable required credit source is not declared lost due to a timeout; the write access responds with 503/Retry.

A credit transfer has no automatic refund date: first, debit at the sender, then receive at the recipient, then ACK at the sender. Lost responses are corrected by re-sending the same grant. Granted credits remain bound even after a restart until billing. A change of the limit cannot re-release consumed credits. Historical RangeHandoffCommit records contain logical usage (Schema 2) and physical credits (Schema 3). During replay, responsibility and usage are taken over exactly once.

```text
QuotaGrant = schema:u16=1,transfer:ID,bucket:ID,quota_epoch:ID,
             source:ID,target:ID,bytes:u64,debit:Proof
QuotaNodeSnapshot (JSON) = {"Node":ID,"Grants":u64,"Ranges":u64,
  "Buckets":[{"Bucket":ID,"Allowance":u64,"Used":u64,"Physical":u64?},...]}
```

QUOTA_CHECKPOINT Schema 3 contains `planned_system_image:Digest` after the claim,
(Null if no recovery candidate exists), followed by
`Vec(bucket:ID,measure_usage:Bool,measure_physical:Bool)`.
`Physical` appears in the JSON response only for a requested physical measurement.
Schema 1/2 remain unchanged for existing logical quotas.
RANGE_SNAPSHOT_END Schema 2 adds `quota_used:u64` after the snapshot digest;
Schema 1 remains without this field. RANGE_STATE Schema 3 also adds `quota_used:u64`, including RAM targets sealed with recovery.
The capability `PHYSICAL_QUOTAS=2048` protects these extensions and the promises
in the system manifest: only activate after all affected nodes are supported;
an older candidate will not be bindingly recorded if quota features are already present.

Activation is maintained monoton in the system manifest as `QuotaProtocol=1`,
even after the last such bucket is removed: old physical scope records
can still appear in the recovery/archive graph. A downgrade without this
capability must not later indicate them as logical credits.

The local logical allocation is cached as a single counter per bucket and
is updated with successful storage commits. Retry results do not
re-modify it. A new placement or restart forces a fresh count.
The administrative measurement path reads these values with a bound Owner-Map Digest;
it is not a credit/recording record. Warm measurements run without object index scanning.

At the volume level, `GuaranteedAllowance` releases a limited physical budget
from the own bucket reserve. It is independent of `InFlightAllowance` and must
not consume any external bucket reserve. Consumption is calculated within the physical
commit based on net growth; a retry does not re-burden it.
The old `UseGuaranteed` allows the trusted owner to access the
entire volume reserve, making it unsuitable for shared bucket guarantees.
The persistent `QuotaReserves` and the transactional Admission callbacks from
§5.5.1 implement the distribution/recovery; a budget argument alone is
still not a record.

Physical imports can report 507 independently. Absolute credits are maintained within the respective accounting unit; the warranty promises are independent and bound to physical reservations in the system manifest (§5.5.1).

Historical snapshot records remain readable for replay. New deliveries receive usage data and logical generation. For effective and desired policy versions, §5.3 applies.

Import memos are stored in the private local index; they do not replace READY or COMMIT records. After DONE, they are removed page by page. The control log does not grow with a permanently stored JSON entry for each copied object.

Physical import reservations are reconstructed from the persisted plan and target indexes before being accessed by clients. They are separate from guaranteed bucket reservations; an import can only consume its own physical allowance. Source cleanup removes the physical copy identified by the delivery record, without inventing a logical DELETE mutation. Native RAM write requests bind the first range runtime before sending; after the complete loss of the single RAM copy, a local scope only confirms the new empty runtime. An existing replica can never be overwritten by an empty replacement.

These Q messages form the explicitly confirmed participant path for **global** membership/admin decisions. They do not replace a range scope and do not determine its subsequent race/election algorithm. They are only valid after NODE_HELLO; the bound sender must be the initiator of the referenced round. An inactive permanent controller responds with 503. An incomplete or contradictory state does not generate a success response. Catalog P messages remain the separate push variants; Q and P are not implicitly interpreted as identical field sequences.

```text
GlobalBaseMembership = membership:Membership,control_sequence:u64=0,
                       generation:u64=1,map_revision:u64=0
GlobalClaim = schema:u16=1,membership:Blob(GlobalBaseMembership),
              sequence:u64,head:Digest,generation:u64,map_revision:u64,
              system_image:Digest,round:RoundID,required:Vec(ID)
GlobalProposal = schema:u16=1,claim:Blob(GlobalClaim),kind:u16,
                 system_image:Digest,has_next_membership:Bool,
                 [next_membership:Blob(GlobalBaseMembership)]
```

`kind=1` modifies membership, `kind=2` performs global administration. `required` is strictly sorted by Node-ID, must be unique, and limited to a maximum of 10,000 entries. When membership is modified, the union of existing and new members is required; when administration is performed, the complete and unchanged membership status must be maintained. `next_membership` is only present when `kind=1`. The embedded membership uses the existing `NODE_HELLO` response codec with the three fixed additional values; the actual outgoing counters are stored separately in the claim. A system image is a standard SHA-256-addressed manifest object from the EVERYWHERE system bucket, referencing account/PG/bucket objects and map checkpoints. Its head is only published atomically after `ALL-COMMIT`; simply transmitting its children does not change authentication or placement authority. Activating the view in the daemon requires additional bootstrap, resumption, and installation of this view.

For this global participant path, `Decision.digest` is calculated as SHA-256 over `Text("STQR control decision v1"), membership:u64, sequence:u64, previous:Digest, kind:u16, payload:Blob`. The `payload` is the canonical sequence `Blob(GlobalBaseMembership), RoundID, generation:u64, map_revision:u64, system_image:Digest, required:Vec(ID), proposed_system_image:Digest, has_next_membership:Bool, [Blob(GlobalBaseMembership)]`. This ensures that the originating membership, initiator/attempt, originating checkpoint, participant set, object graph, and target membership are independent of the connection that delivers them. Empty Go slices and nil slices are equivalent to an empty Vec on the wire and must not result in different commitments after reconnection.

```text
ControlWire = membership:u64,generation:u64,round:RoundID,coordinator:ID,
              phase:u8,needrebuild:Bool,snapshot_digest:Digest,
              plan_digest:Digest,decision_sequence:u64
```

RAM_RESTORE uses COPY_RECORD/APPLY_LOG with the same transfer ID for data/tombstones/deduplication and ends with COPY_END; upon completion, the restored copy is fully validated, but new ownership can only be activated according to general rules. A runtime reset requires the loss/empty records of all previously required RAM replicas, or the explicitly granted exclusion decision; the new map revision and runtime ID are jointly published upon resumption.

ControlTransfer is restricted to node pushes. Validate the complete body before dispatching its operation exactly once. COPY_RECORD/APPLY_LOG transport **logical** records according to the following canonical schema, regardless of physical disk offsets or RAM pointers:

```text
CopyRecord = schema:u16=1,kind:u8,range_sequence:u64,object:OID,
             logical_length:u64,logical_offset:u64,extent_length:u64,
             last_part:Bool,payload:Blob,dedupe:Opt(DedupeRecord)
DedupeRecord = operation:ID,request_digest:Digest,opcode:u16,status:V,
               result:Blob,append_offset:u64
```

Kind `0 OBJECT_EXTENT,1 TOMBSTONE,2 DEDUPE_ONLY,3 ARENA_DESCRIPTOR,4 ZERO_EXTENT`. `ZERO_EXTENT` contains only the logical offset and extent\_length; the payload is empty; this prevents the transfer of a large zero area during migration. For `OBJECT_EXTENT`, the extent\_length is equal to the raw payload length. The `OBJECT_EXTENT` payload consists of logical bytes and is stored unchanged at the destination. The extent\_payload has a maximum size of 1 MiB and must be inserted at the `logical_offset`; the last part completes the fully transferred state of this snapshot transfer. `TOMBSTONE` has an empty payload; `DEDUPE_ONLY` contains a DedupeRecord without a payload. `ARENA_DESCRIPTOR` uses the `logical_offset` for the tail\_start and payload = `capacity:u64,used:u64`; the destination node allocates its own physical space. The result in the DedupeRecord is the original, successful/failed opcode-specific RESPONSE\_result from §13, not a raw in-memory buffer. `COPY_END` checks the digest of the ordered record sequence and the last complete range\_status; partial objects are not published. `APPLY_LOG` uses the same format for new extents/tombstones/dedupe, ordered by range\_sequence; a new logical length status replaces the previous extent\_view only when the last part of the same `range_sequence` is associated with it. This requires no pre-defined physical on-disk record codec. For later subscription replay, `events` are canonically encoded `OBJECT_UPDATE` bodies. Missing support is detected as a capability conflict before the plan.

### 13.7 Complete Administration

ADMIN or explicitly ADMIN\_READ for pure read operations. `C` means global CONTROL\_CHANGE; `L` is persistent locally in the invoked daemon; `G` triggers a generation change. An assumption of a long-running operation responds with 202 + AdminAck and later EVENT/Stats\_status; a 202 is not a completed Drain/Policy\_change. Q always provides rejections such as 403/507; F has no return channel contract.

| Code | Name / Mode / Effect | Body and successful response |
|---|---|---|
| 0x2000 | ADMIN_GET / Q | `section:u8` => `image:AdminImage` |
| 0x2001 | VOLUME_ADD / Q/F / L,G | `name:Text,source:u8,path:Text,class:u8,size_bytes:u64` => `ack:AdminAck` |
| 0x2002 | VOLUME_REMOVE / Q/F / L,G | `volume:ID` => `ack:AdminAck` |
| 0x2003 | BUCKET_CREATE / Q/F / C,G | `policy:Policy` => `ack:AdminAck` |
| 0x2004 | BUCKET_SET_POLICY / Q/F / C,G | `policy:Policy,expected_policy_version:u64` => `ack:AdminAck` |
| 0x2005 | BUCKET_SET_QUOTA / Q/F / C | `bucket:ID,accounting:u8,guaranteed:u64,unlimited:Bool,absolute:u64,metadata_reserve_ppm:u32,expected_policy_version:u64` => `ack:AdminAck` |
| 0x2006 | BUCKET_RENAME / Q/F / C | `bucket:ID,name:Text` => `ack:AdminAck` |
| 0x2007 | BUCKET_LOCK / Q/F / C | `bucket:ID,locked:Bool` => `ack:AdminAck` |
| 0x2008 | BUCKET_DELETE / Q/F / C,G | `bucket:ID,[delete_orphan_users:Bool]` => `ack:AdminAck` |
| 0x2009 | BUCKET_GRANT / Q/F / C | `grant:Grant` => `ack:AdminAck` |
| 0x200a | BUCKET_REVOKE / Q/F / C | `bucket:ID,user:ID` => `ack:AdminAck` |
| 0x200b | USER_CREATE / Q/F / C | Public identity and role according to §16.1. Older password fields are not permitted. |
| 0x200c | USER_UPDATE / Q/F / C | `user:User` => `ack:AdminAck` |
| 0x200d | USER_SET_PASSWORD / Q/F / C | Client-side key exchange according to §16.1. Only public key material. |
| 0x200e | USER_DELETE / Q/F / C | `user:ID,[delete_exclusive_buckets:Bool]` => `ack:AdminAck` |
| 0x200f | CLUSTER_TOKEN_ROTATE / Q/F / C | `version:u64,new_token:Blob` => `ack:AdminAck` |
| 0x2010 | NODE_DRAIN / Q/F / L,G | `node:ID` => `ack:AdminAck` |
| 0x2011 | NODE_SHUTDOWN / Q/F / L | `node:ID,mode:u8` => `ack:AdminAck` |
| 0x2012 | CLUSTER_SHUTDOWN / Q/F / C | `mode:u8=2` => `ack:AdminAck` |
| 0x2013 | FORCE_DISCONNECT / Q/F / C,G | `nodes:Vec(ID),accept_data_loss:Bool,external_fencing_confirmed:Bool,expected_membership:u64` => `ack:AdminAck` |
| 0x2014 | NODE_RECOVERY_BEGIN / Q / C,G | `nodes:Vec(ID),accept_data_loss:Bool=false,external_fencing_confirmed:Bool=true,expected_membership:u64` => `ack:AdminAck`; Obtain data ranges as HOLD (§8.2.3) |
| 0x2015 | VOLUME_RECOVERY_STAGE / Q / L | `name:Text,path:Text` => `Text(JSON{volume_id,state})`, Status 201; Pre-reserve existing storage media, never format |
| 0x2016 | VOLUME_RECOVERY_COMMIT / Q / C,G | `expected_membership:u64,volumes:Vec(ID)` => `ack:AdminAck`; Volume IDs must be non-empty, unique, and in ascending order, with a maximum of 10000; fully inherit existing groups |
| 0x2017 | VOLUME_RECOVERY_RELEASE / Q / L | `volume:ID` => `Text(JSON{released:Bool})`; Only pre-reserved, unactivated volumes can be released |
| 0x2014 | NODE_SET_TAGS / Q/F / C,G | `node:ID,tags:Vec(Tag)` => `ack:AdminAck` |
| 0x2015 | PEER_CONNECT / Q/F / L | `url:Text` => `ack:AdminAck` |
| 0x2016 | REBUILD_TRIGGER / Q/F / G | `reasons:u64` => `ack:AdminAck` |
| 0x2017 | SCRUB_START / Q/F / L | `volume:ID` => `ack:AdminAck` |
| 0x2018 | AUDIT_GET / Q | `after_sequence:u64,limit:u32` => `entries:Vec(AuditEntry)` |
| 0x2019 | ADMIN_OPERATION_STATUS / Q | `operation:ID` => `ack:AdminAck,status:V,detail:Text` |
| 0x201a | NODE_CONFIG_GET / Q / L | empty => `config_json:Text` (versioned local field view without secrets, active listener/volume path and restart_required) |
| 0x201b | NODE_CONFIG_SET / Q / L | `field_patch_json:Text` (typed JSON object of individual allowed fields) => `config_json:Text`; Validation/atomic configuration persistence; Identities/managed volume list cannot be overwritten |
| 0x201c | VOLUME_CANDIDATES / Q / L | empty => `candidates_json:Text` (JSON of Library Structs from §8.2.2) |
| 0x201d | VOLUME_RESCAN / Q/F / L,G | `volume:ID` => `ack:AdminAck`; Re-check existing backend for capacity and additionally take over usable space, no resizing of the device itself |
| 0x201f | VOLUME_GROW_INFO / Q / L | `volume:ID` => `kind:u8,current:u64,available:u64,maximum:u64`; Kind 0 file, 1 block device, 2 RAM; Sizes in bytes; File/RAM maximum current+available (rounded down to pages, int64 limit), Block device full physical size |
| 0x2020 | VOLUME_GROW / Q / L,G | `volume:ID,size_bytes:u64` => `ack:AdminAck`; File/RAM explicit, 4096-byte aligned target size, Block device size_bytes=0 takes full physical size; the concretely resolved device target size is stored in the existing operation record before layout change; never shrink, if space is missing, use 507 |
| 0x2021 | USER_LIST / Q | empty => `users:Vec(User)`; Sorted by username, exclusively public account fields, no password verifiers |
| 0x2022 | BUCKET_LIST / Q | `after_name:Text,limit:u32` (1..1000) => `page_json:Text` with `{buckets:[BucketDescription...],next:Text}`; Empty after_name starts, empty next ends the list; only admin, user shares as sub-array per bucket, no internal retry records; List view is supplemented with a live allocation `used_bytes:u64` as a quota (in case of read errors, use `usage_error:Text` instead, never a simulated zero allocation) |
| 0x2023 | BUCKET_QUOTA_CAPACITY / Q | `bucket:ID,strategy:u8,object_size_profile:u8,previous_overhead_ppm:u32` => `used:u64,available_physical:u64,reserved_other_physical:u64,maximum:u64,nodes:u32,overhead_ppm:u32,profiles:Vec(key:u8,label:Text,typical_bytes:u64,overhead_ppm:u32)`; ID null = new Bucket; Profile 255 preserves an existing rate, otherwise it is calculated from the format |
| 0x2028 | BUCKET_CLEAR / Q, Admin | `bucket:ID` => `objects:u64`; offline, single-node maintenance; persistent replay lock |
| 0x2029 | BUCKET_CLONE / Q | `source:ID,target:ID` => `objects:u64`. Permission according to §27 or Admin. Fresh, empty target, separate grants, `objects=0` for payload objects copied during clone creation (§5.9). |
| 0x202a | BUCKET_MAINTENANCE_STATUS / Q, Admin | empty => empty after reading-only capability/accessibility preflight for all members; before any bucket allocation |
| 0x202b | BUCKET_LEASE_STATUS / Q, Admin | `bucket:ID` => `Text(JSON{active,bucket,epoch,sequence,owner_node,username,resumable,releasing})`; local lease view, without private token; no system bucket |
| 0x202c | BUCKET_LEASE_REVOKE / Q, Admin | `bucket:ID,expected_epoch:u64,expected_sequence:u64` => empty only after permanent release on all involved nodes; request to the reported owner node, different lease 409, unreachable participants remain frozen |
| 0x201e | VOLUME_CAPACITY_GET / Q / L | empty => `filesystem_available:u64,ram_available:u64,ram_limit:u64`; Available value for the active volume directory, available system RAM and effective RAM limit according to optional budget |
| 0x2024 | NODE_ADMIN_REQUEST / Q/F / L | `target:ID,opcode:u16,body:Blob` => Status/Follow header/result of the internal command; operation ID remains the ID of the external request; no arbitrary URL target |
| 0x2025 | USER_S3_KEY_LIST / Q | `user_id:ID` => `access_key_ids:Vec(Text)`; only IDs, no secrets |
| 0x2026 | USER_S3_KEY_SET / Q | `user_id:ID, access_key:Text, secret_key:Text` => ACK; create/rotate, unique ID, idempotent operation ID |
| 0x2027 | USER_S3_KEY_DELETE / Q | `user_id:ID, access_key:Text` => ACK; idempotent revoke |
| 0x2041 | USER_QUOTA_GET / Q | `user:ID` => `quota:i64` (two's complement, little-endian); 0 locked, -1 unlimited, otherwise shared prefix budget in logical bytes |
| 0x2042 | USER_QUOTA_SET / Q / C | `user:ID,quota:i64[,prefixGroup:ID]` => `ack:AdminAck`; stable Request ID; activation only for compatible members |
| 0x2043 | BUCKET_TRANSFER_START / Q / L | Transfer order without user secrets according to §27. Acceptance with 202 and retrievable status. |
| 0x2044 | BUCKET_TRANSFER_STATUS / Q / L | `job:ID` => `Text(JSON TransferStatus)`; local coordinator, also from restored record |
| 0x2045 | BUCKET_TRANSFER_CANCEL / Q / L | `job:ID` => `Text(JSON TransferStatus)`; asynchronous termination, partial target remains visible |

`NODE_ADMIN_REQUEST` is exclusively for creating/deleting/rescan volumes, as well as:
- Volume candidates/capacity/growth limits, local configuration view/
field changes, operational status, and explicitly authorized local administrative commands. For browser-based frontends, native GET,
STAT, CAS, and BUCKET_OBJECT_LIST are also allowed: Bucket authorization, lease exclusion,
routing, and volume locks remain unchanged; no evaluation of FS or
block device payloads on the server. Recursive forwarding and global bucket
and user mutations are excluded. Only the target node stores its
volume configuration and local operation logs. The internal peer call
distinguishes transport success (external response) and the complete internal
admin response body; the dashboard proxy passes its status unchanged,
especially 201, 202, and error codes. The target determines its
role from its system bucket, never from a role claim sent along.

`NODE_HELLO_ACK` may contain exactly one non-empty `holding_boot:ID` as an optional transport addition, after the existing fields. Global membership/digest codecs
allow this addition to be omitted. It also binds backward-running peer requests
to the authenticated process; a simple statistic value does not replace the binding.
The capabilities `8` (global control path), `16` (range transfers), `32`
(retiring node), `64` (FORCE-Range-Recovery), and `128` (global FORCE-Control-Recovery) supplement the following bits.
Delegated FORCE administration receives its own limited dispatch worker,
so that the normal peer queue can answer required queries.

HELLO Capabilities: Bit 0 (`1`) indicates peer identity binding/telemetry;
Bit 1 (`2`) indicates targeted node administration. Bit 2 (`4`) indicates an un-registered joining node. This provides Membership Epoch/Generation/Map Revision 0 and an empty member list in HELLO and NODE_HELLO_ACK; Cluster ID and transport identity remain. NODE_HELLO can therefore carry membership=0 for pure pre-joining identity binding. This does not confirm registration or object authority. These bits do not claim
Membership registration or functioning rebuild/placement. The subsequent
Membership control must bind the peer connection to the committed control state before releasing these operations.

The first single-node dashboard uses these messages, VOLUME_ADD/REMOVE and STATS_SUBSCRIBE/SNAPSHOT/UNSUBSCRIBE over binary `stqr.v3` WebSockets. Source for VOLUME_ADD: `0 FILE,1 BLOCKDEVICE,2 RAM`. Reception, dispatch, and sending have separate, limited queues; responses are correlated, and telemetry can only replace an older snapshot as a complete new snapshot. The CLI entry collects `--config`, `--port`, `--listen`, `--connect`, `--name`, `--advertise`, `--data-dir`, `--volumes-dir`, `--ram-bytes`, `--ramcache-bytes`, `--system-volume-bytes` and `--allow-subnet`. Default port 7419, default access only to IPv4/IPv6 loopback, expandable to explicit CIDRs. Listeners/directories/RAM budget require a restart after Config change; Name/Advertise/Subnets are immediately valid. Known authenticated contacts connect automatically and exchange statistics and the persistent peer directory. A new prepared joining node remains visible as JOINING and is locked for normal authentication/object access until system copy and membership are committed. Automatic contact discovery alone is not a complete storage join; missing cluster identity/credentials do not create a new replacement cluster.

```text
AdminImage = membership:Membership,control:ControlWire,policies:Vec(Policy),
             users:Vec(User),grants:Vec(Grant),addresses:Vec(NodeAddress)
AuditEntry = sequence:u64,unix_ns:u64,actor:ID,opcode:u16,operation:ID,
             target:Text,before_digest:Digest,after_digest:Digest,status:V
```

VOLUME_ADD-Source `0 FILE,1 BLOCKDEVICE`; The UI text sizes are converted to `size_bytes` before being called.

The dashboard provides the following menu items: **Volumes, Buckets, Users, Settings**. Volumes, Buckets, and Users each display a badge showing their count. Bucket/User counters are loaded upon login and updated after local changes. The user list displays role/status and, for each row, provides options to change the password and delete the user. The delete dialog includes the default-enabled checkbox **"Delete buckets that only this user owns"**. The server determines the buckets with at least one active share for this user and no active share for another identity upon commit; implicit admin access does not count as a share, and deactivated users still count. System buckets and buckets without a matching share remain. If the checkbox is unchecked, all buckets remain. USER_DELETE extends the existing ID body with an optional boolean; if missing in older clients, no buckets are deleted. Account deletion and bucket deletion reminders are published jointly by the ALL-Admin decision, and physical cleanup follows the Solver Plan according to §2.3. The user's own account is excluded from deletion, both in the dashboard and when using USER_DELETE directly. The last list entry opens "Create User" with username and password; new accounts are assigned the USER role by default, and optionally the ADMIN role via the "Administrator" checkbox. The role column can be changed directly via dropdown; the change uses USER_UPDATE (0x200c). The logged-in user cannot delete themselves, change their role, or disable their account. The user's role dropdown is visible but disabled; the same rule applies on the server side, regardless of the number of other administrators. Role changes terminate existing sessions and connection capabilities of the affected user; the user's role cannot be changed. A dashboard login with a correct password but the USER role explicitly displays the missing admin access. The optional checkbox "Create Bucket with the same name" opens the bucket form with the name and user ID after successful USER_CREATE. The confirmation creates the bucket and grants the selected user read/write/append/delete permissions. If the share fails after successful creation, this intermediate state remains visible; a retry only repeats the missing share with the same request ID. Canceling does not delete a bucket that has already been created. The UI label for the checkbox only contains "Create Bucket with the same name".

**Large Bucket/User Lists:** The dashboard uses API pagination with an exclusive name cursor and exclusively **Endless Scroll** in the UI. Initially, 50 entries are loaded; additional pages are appended as the list approaches its end, without rebuilding existing rows. There are no page numbers or forward/back buttons. Hidden views do not preload subsequent pages. Searching is performed on the server and also finds entries that have not yet been loaded. The APIs 0x2038/0x2039 limit pages to 1–1000 entries and optional ID filters to 1000 unique IDs; an empty follow cursor ends the list. `total` counts hits, `all_total` counts all non-deleted entries, and feeds the global counters. User password verification and bucket retry logs are not delivered. User throughput is calculated from the node-/boot-bound byte counts per member; only the reading `USER_LIST_PAGE` may be delegated by `NODE_ADMIN` for this purpose. This means that normal users do not receive dashboard or administrative rights. Existing list opcodes retain their previous layout. PG overviews directly access bucket counters from the PG API; user selection fields use limited search pages and targeted ID queries. Ongoing occupancy updates only affect visible bucket rows. Creating remains accessible via a button in the header of each page. Errors during loading preserve existing rows and offer a retry with the same cursor.

The "Bucket" view displays the PG, the derived storage class, the absolute quota, shares, and status. Storage settings are modified exclusively in the central PG editor according to §5.2/§5.8; buckets reference a PG and display its derived settings. It provides the ability to create, modify policies/quotas, rename, lock/unlock, delete, and manage shares per user with individual READ/WRITE/APPEND/DELETE rights. The system bucket is read-only in administration. Quota changes use BUCKET_SET_QUOTA according to §5.5.1, and ongoing changes/deletions are updated until completion. For HDD/SSD, the PG editor offers a selectable number of copies or EVERYWHERE within the PG node selection according to §4.3.1. The number of copies remains unchanged during other policy changes; EVERYWHERE uses replicas=0. For pre-saving checks and the first write, §4.3.1 applies. RAM is limited to one copy in the editor in count mode. Guaranteed reservations and limited physical quotas are also implemented. JavaScript receives all u64 values exactly when lists and policies are modified; quotas can also be null or smaller than the minimum volume size.

Usernames: 1–128 UTF-8 bytes, no spaces or special characters or colons; the prefix `node-` is reserved for node authentication. All accounts follow §16.1. USER_CREATE takes a non-empty, sender-generated UserID and UserRole USER/ADMIN. Usernames and IDs must be unique (409). After password changes/deletion, existing sessions become invalid, and open connections are rejected on the next message/check; when changing your own password, the dashboard prompts for a new login. Local account mutations and request confirmations are stored as an atomic system object; repeated identical request IDs do not create additional accounts or password changes. Confirmations do not contain plaintext passwords; request digests are authenticated with the cluster secret. A future cluster token rotation must consider the validity of existing confirmations. Multinode account changes use the global ALL-Member-Control-Commit, and therefore also require currently offline members.

ADMIN_GET Section `0 ALL,1 MEMBERSHIP,2 POLICIES,3 USERS,4 GRANTS,5 GENERATION`; Unselected lists are empty, the Control/Membership header remains. Local volume configurations/live states are obtained via STATS_GET. Large AdminImages/audit pages are requested with a limited page size; the maximum audit limit is 1000. User/Admin passwords are accepted via the Intranet Auth channel and transformed into password verifiers for system objects; the cluster token and the automatically generated initial admin password are deliberately configured in plaintext. No password values in the audit log. Automatically generated entity IDs must remain the same during deduplication retries.

### 13.8 Dashboard JavaScript and Codec Verification

The dashboard builds the same binary buffers using `Uint8Array`/`DataView`. Each Admin, Stats, and required object message receives a named JS wrapper, e.g., `addVolume(path,class,size)`, `removeVolume(id)`, `setBucketPolicy(policy)`, `subscribeStats(filter,3000)`, `shutdownNode(id,mode)`. Wrappers return local queue success only with Q Promises and with F. `BigInt` for u64; no silent precision loss due to JS Numbers above 2^53. A central dispatcher processes RESPONSE, MAP_PATCH, STATS_SNAPSHOT, and EVENT.

A tabular, machine-readable codec schema and Golden Vectors must match the here specified OpCodes/field sequences for Go/JS/C/Rust before implementation freeze. V1 accepts **only** the listed commands; race-related reserved commands are only activated after stress tests/algorithm design; no implicit `USER_*`/`VOLUME_*` wildcard commands. Unknown REQUEST OpCodes receive a 501 error, unknown PUSHes are skipped only after a negotiated optional Capability. No Reflection Marshalling of internal Go structs as Wireformat.

### 13.9 ENet as a later alternative transport

**Designed for a Later Version:** [codecat/go-enet](https://github.com/codecat/go-enet) as an ENet/UDP adapter for native clients and node-to-node connections. HTTP, administrative API, and browser dashboard remain; ENet is additionally negotiated via capability. The library binds ENet using cgo and requires the corresponding C toolchain/ENet dependency. It is built optionally; v1 and pure WebSocket deployments therefore do not have a mandatory dependency.

The shared object/admin/cluster codec remains transport-neutral. A transport delivers complete STQR messages to the same dispatcher; in the case of ENet, a reconstructed ENet payload corresponds to an STQR message with transport wrapping, and in the case of WebSocket, a binary message corresponds to a v1 STQR message. ENet datagrams can be internally fragmented; datagram/MTU boundaries are not application message boundaries.

#### 13.9.1 Three Delivery Classes

The delivery class and **Q/F/P** are independent axes: Reliable F still waits for no application response; reliable transport reception is not a commit/durability ACK. Each Q request and its terminal RESPONSE require reliable transmission. The class is only valid for a message if its OpCode/data contract allows it.

| Class | Semantics | Typical Mapping |
|---|---|---|
| `RELIABLE_ORDERED` (0) | Reliable, ordered within an explicit logical stream; no additional ordering between independent streams | Append operations of a client/object, ordered replication logs, control decisions, subscription updates |
| `RELIABLE_UNORDERED` (1) | Reliable, no guaranteed delivery order relative to other independent messages; mapping via Request/Transfer ID | GET and responses, independent PUTs, migration chunks with offset/partIndex |
| `UNRELIABLE_LATEST` (2) | Best-effort without resending old states; only the highest valid sequence is counted per state stream | Dashboard metrics, periodic state snapshots, and later heartbeat telemetry |

- APPEND streams are differentiated by session, bucket, and object; multiple clients continue to receive the complete object order from the owner. The ENet system does not create an ordering between separate client streams. PUT/PUT_RANGE/CAS can only be sent independently if there is no desired dependency from the client on previous operations; otherwise, the same ordered stream or explicit precondition must be used.
- A peer may receive migration data out of order. Require complete data before publication. The same atomicity applies to streamed PUT operations.
- Only replaceable telemetry can use UNRELIABLE_LATEST. **STATS_FRAGMENT for coordinator formation**, REBUILD_NEEDED, membership/plan/cutover records, object mutations, and subscription deltas remain reliable. A similar stats payload does not make a binding planning record a lost metric.
- A transport timeout does not change membership or ownership. If a topology failure is detected, §4.3 applies. Requests follow §10.5.

#### 13.9.2 Mapping to ENet

ENet provides reliable, **channel-ordered** packets; separate channels sequence independently. The Go bindings explicitly state that `PacketFlagUnsequenced` is not supported with reliable packets. **RELIABLE_UNORDERED is therefore a STQR delivery class, not a claimed native ENet flag mode.** [ENet Channel Model](https://github.com/lsalzman/enet/blob/master/docs/design.dox), [go-enet packet flags](https://github.com/codecat/go-enet/blob/master/packet.go).

- RELIABLE_ORDERED uses reliably transmitted packets with a stable stream/channel mapping and explicit stream sequence. Channel reuse or reconnection should not produce an old stream sequence as a new one.
- RELIABLE_UNORDERED is initially planned using a **limited pool of independent, reliable channels**. Requests/chunks have their own IDs/offsets and can be completed independently on different channels. Head-of-line blocking can still occur within a shared channel; unlimited channel numbers or complete isolation of each request are not guaranteed. Whether a later, stricter implementation requires additional STQR ACK/retransmit logic should be decided based on load/loss tests before implementation.
- UNRELIABLE_LATEST uses a telemetry path separated from reliable bulk traffic and its own sequence per state stream. The sender does not yet aggregate unsent states; the receiver discards outdated/duplicate sequences. A new BootID/Session marks a new sequence space. A lost last state may be missing until the next message; "latest" does not guarantee delivery.
- Multi-part statistics snapshots are only **fully validated** and published. Newer snapshots may replace incomplete older ones, but never be combined into mixed states. The last complete state may remain visible as STALE. Fragmentation flags/limits must ensure that a large telemetry packet is not unintentionally converted into a reliable transmission.
- WebSocket fulfills RELIABLE_ORDERED within its connection. RELIABLE_UNORDERED maintains the asynchronous, ID-based application semantics, but TCP head-of-line blocking remains. UNRELIABLE_LATEST can be aggregated before sending and filtered upon receiving; this makes already transmitted TCP bytes reliable and non-discardable. These transport differences are revealed during the Capability handshake.

#### 13.9.3 Transport Envelope, Authentication and Reconnection

For ENet, a **separately versioned transport envelope** is provided; the v1 envelope from §13.2 is not silently extended:

```text
DeliveryEnvelope (future transport version):
  transport_version:u8
  session_id:ID
  delivery_class:u8
  logical_stream:ID
  stream_sequence:u64
  message:Blob             # Complete STQR message including request ID
```

This field sequence represents the preliminary planning, but is not yet an active v1 Wire format. Stream IDs are session-specific and independent of the limited ENet channel ID; sequences are assigned per direction/stream. The ENet session bootstrap is linked to the existing Intranet HTTP authentication, meaning the same roles and bucket permissions apply. No additional certificate/TLS model is required. Session/token binding and replay/reconnect rules for UDP must be specified before ENet is enabled.

A transport ACK confirms reception, but does not provide durable storage. After reconnect/transport change, unknown mutations continue with the same STQR operation ID; ENet sequences do not replace deduplication or the control log. Ordered streams require a defined resumption/termination barrier before a new session is enabled, to prevent old and new connections from generating conflicting sequences. Subscription handoff remains at the object/cursor level as described in §10.7.

---

## 14. Client Libraries and Frontends: Everything is an Object

### 14.1 Common Semantics

**Stable Object Identity instead of Implicit Data History:** A normal write should not create a new object ID for the same logical data block solely because of the change. Native object IDs, block device stripes, file system data blocks, and existing index/directory entries should retain their identity during overwrites, APPEND operations, and unchanged mappings. Range-PUT/CAS/TRUNC operations update the affected ranges; Range migration and replication change locations, not the object ID. Numerical object versions for CAS, ordering, deduplication, and fencing remain explicitly necessary, but do not mean the storage of old payload versions.

New IDs are allowed for genuinely new objects/blocks, new index pages during a real split, and a single overlay copy-up. After copy-up, the corresponding upper blocks remain stable. Unchanged data and index pages are not re-created or re-addressed during partial writes. When shrinking/removing, unused blocks are safely released. For clones, §5.9 applies; normal storage I/O does not create such a history.

The following filesystem intents coordinate changes across several client objects. They do not replace the volume redo journal (§9.6) or expose old versions of ordinary objects. The server treats these intents as opaque bytes. Clients preserve the ordering of dependent writes and release temporary records only when recovery no longer needs them.

**Unified Format Contract for Kernel, FUSE, and Windows:** FUSE and Windows use the same Go filesystem kernel; the kernel implements the same contract independently in C. New inodes use `STFS v7`: v5 metadata, `mutable:Bool,digest:Bytes32,hasLowerAnchor:Bool,[lowerOwner:OID,lowerDigest:Bytes32]`. The `mutable` flag indicates stable, in-place-described blocks; the `digest` secures namespace bodies, and cache keys are derived from the actual metadata bytes. None of these fields is a content counter. Known previous layouts are only read and rewritten. NBD stripes maintain their stable IDs.

Stable addresses are created through SHA-256 over the exact byte sequence `"STQR mutable filesystem block v1\0" || inode:OID || kind:u8 || level:u8 || slot:u64LE`. `kind=0` addresses own data blocks (regular files in 1-MiB units, directory/overlay bodies in 4-KiB pages), `kind=1` index pages per tree level and ordinal, `kind=2` fine-grained 4-KiB overlay copy-up blocks. Unchanged pages remain without mutation; partial writes use Range-PUT. A new inode ID upon actual file creation remains correct.

Mutable Updates use the existing recoverable inode marker `STFL v1` and `STFT v3`. After each member field `after:Blob` follows `writes:Vec(oid:OID,absent:Bool,full:Bool,remove:Bool,offset:u64,data:Blob,before:Blob)`. One block ID is allowed per member. `full` replaces the content, otherwise Range-PUT applies; `remove` contains no data. `Absent`, `Bytes`, and `Operation ID` remain identical on each repetition. The `Operation ID` is the first 16 SHA-256 bytes of `"STQR filesystem REDO request v1\0" || transaction:OID || write_ordinal:u64LE`, counted sequentially across all members. Metadata is locked before changes; after the commit decision, redo changes are permanently applied, and then the inode heads are released. Another mount can complete the operation. Readers check their inode/intent status after reading; read-only mounts can materialize a marked state from Before/After plus Redo.

Up to 64 KiB, the intent remains inline; larger temporary redo bodies use `STFJ || version:u16LE=1 || state:u8 || total_bytes:u32LE || chunk_count:u32LE || chunks:OID[]`, with a maximum of 1 MiB per chunk and a total of 128 MiB per intent. Once all markers have been released, the decision head is reduced to `STFD || version:u16LE=1 || state:u8`, and the external payload chunks are removed. Small, complete decision objects can be collected offline using fsck. They are not file versions. `TRUNC` releases removed blocks and also physically removes the truncated tail, preventing old bytes from being recovered later. All involved mount implementations must understand this format contract.

The native store only knows about buckets and 256-bit objects, along with full/ranged reads/writes, APPEND, TRUNC, and CAS. FUSE, S3, and block device libraries **encode their metadata into suitable normal objects** and use the same GET/PUT/CAS operations for data as for metadata. There are no separate MDS, name index, or manifest operations in the native storage protocol. The S3 HTTP adapter integrated into the cluster server uses the same normal object operations for its metadata.

Clients possess a segmented adaptive map and learn through 301/Map patches (§6.4). A known, arbitrary contact is sufficient; a complete map or agent installation is not required at startup. Long-lived clients can preload relevant patches. State/server name resolution is protocol-level, not a privileged metadata engine.

If the client knows the responsible range owner, it connects directly to them. An incomplete map is also sufficient if it clearly covers the requested range. The normal case requires no pre-lookup, status retrieval, or GET.

Only if the range is missing or unclear can the client contact another known node. This node provides a routing hint or tunnels the request to the owner if redirects are disabled. Once the responsibility is known, the next access is performed directly. A temporary redirect does not change the learned map (§4.3.2). Authorization and request ID remain intact.

### 14.1.1 Client Retries on Node Failure

All client libraries keep the operation open in case of connection failure, timeout, or an outage-related 503 response. They attempt to reconnect and retry with the same request ID. There is no maximum number of attempts or implicit total duration. This also applies in the case of a prolonged outage. Only the caller can terminate the waiting by canceling or setting their own deadline. Canceling does not clarify the outcome of a mutation that has already been sent.

If another valid owner is available, the client uses it directly. Otherwise, it follows the retry hints and continues to retry with bounded backoff. Independent operations continue to run. A final response ends the retries. In the case of an unclear outcome, an APPEND must never be executed again as a new mutation, even after a long interruption (§10.3).

### 14.2 Go-SDK

```go
conn, err := client.Dial(ctx, "http://192.0.2.10:7419",
    "app-user", credential, bucketID)
// Error handling omitted. bucketID is a known 128-bit ID.
defer conn.Close()
info, err := conn.Put(ctx, objectID, payload, client.PutOptions{})
app, err := conn.Append(ctx, logObjectID, logRecord,
    client.AppendOptions{RequestID: client.NewRequestID()})
// Explicitly request durability for both preceding writes.
err = conn.Sync(ctx)
```

**The URL, Username, Password, and Bucket Selector (Name or ID) are mandatory parameters of the constructor.** When authenticating, the selector is bound to the fixed Bucket ID once. The created connection can only read/write objects within this single bucket: `Get`, `GetRange`, `Put`, `PutRange`, `Append`, `Trunc`, `Delete`, `Stat`, `CAS` and their necessary `io.Reader`-/`io.Writer` variants. `Close` terminates it. `CheckFilesystem(ctx)` is the additional offline maintenance entry for a dedicated file system bucket and requires READ+DELETE; the separate connection used for this remains exclusive until `Close`. There is no global multi-bucket connection, no `Bucket(name)`-/`BucketByID` switching, no second `GetObject(bucket, ...)` API, and no admin/statistics functions on the public connection object. A different Bucket ID requires a different connection. The FUSE-/S3-/Blockdevice layer receives a pre-bound object interface and stores its own metadata in this bucket. User access credentials do not allow administration.

For unencrypted buckets the client transmits native 256-bit IDs unchanged. For encrypted buckets it transmits encrypted IDs (§16.1). The mapping of names/keys is the responsibility of the frontend, not an additional server namespace or SDK bucket resolution. Routing/partial maps, connection reuse, correlated requests, finite send/receive budgets, streaming, and request ID retry remain internal protocol tasks. A peer failure does not trigger a membership change; §10.5 limits each attempt, and §14.1.1 governs retries. After an unknown mutation result, the same request ID is reused. A redirect cannot pass access credentials to arbitrary HTTP destinations without verification.

The Go client and daemon implement HELLO, object dispatching, bucket management, streamed object operations, reconnect/retry, partial multi-node map patching, and ownership/runtime learning. Reads can be routed to a valid existing replica if the primary is unavailable; this does not grant write authority. C/kernel clients do not yet follow multi-node redirects.

### 14.3 C/Rust Binding and Blockdevice Library

- C receives a versioned handle ABI with explicit ownership/buffer rules; Rust native wrapper/async binding. Whether C uses Go-c-shared or its own codec remains an implementation decision.
- The block device library is located in the Go package `qemu-plugin-nbd` and uses the native client library. It implements `ReadAt`, `WriteAt`, `Sync`, `Trim`, growing `Resize`, named devices, and standard NBD for QEMU; a C ABI remains an extension.
- `Resize` increases the virtual byte size via a full descriptor CAS and only confirms after Sync. Generation, stripe addresses, and existing data remain unchanged; the new range remains sparse and reads as zero. Sizes are positive multiples of 512 to `2^63-1`; shrinking is not allowed. Retrying with the same size flushes again. The CLI call uses either a dedicated block lease when the exporter is stopped or the private Unix control socket of the running exporter under its existing lease. Existing NBD connections retain their negotiated size; after reconnect, the new size is provided. Automatic capacity notifications to running NBD clients and the expansion of guest partitions/file systems remain extensions.
- Device = exactly one binary metadata object plus systematically addressed **1-MiB data objects**, without a segment list. Smaller 512-byte/4-KiB blocks use GET_RANGE/PUT_RANGE; boundary crossings are split. A 1-MiB object is not a minimum I/O size.
- The metadata object is created via CAS. Distributed partial updates maintain native atomicity per object operation; multi-part writes across multiple objects are not a native multi-object transaction. `FLUSH` explicitly calls `Sync` and waits for confirmation of preceding writes; `TRIM` and resizing must correctly implement null-read behavior and physical release.

### 14.4 FUSE on multiple hosts

- The same file system should be **able to be mounted on multiple nodes/hosts simultaneously**, for example, for CDN/web server replication. There is no v1 single-writer restriction and no global single-writer lock.
- Content and file system metadata are encoded in independently addressable blocks of **up to 1 MiB per STQR object**. Larger directories/metadata structures are split into multiple blocks by the client library. The same limit applies to file content; partial accesses are ranged, and larger files are split. The last chunk can be shorter. File size, inodes, directories, names, permissions, and link counts are normal metadata objects encoded by the client.
- Parallel changes to a directory/inode object use CAS with the fully read comparison bytes and conflict retry. Direct GET-Modify-PUT without a precondition is not allowed for such metadata.
- As a temporary measure, `stqr-fuse --fsck` clears unreachable objects of a bucket that is exclusively used as a file system and exits without mounting. All mounts must be closed. `BUCKET_MAINTENANCE` requires READ+DELETE, denies further bucket sockets, and locks new connections, foreign HTTP object access, writes that generate references, and bucket configuration changes. The session must be able to read, scan, perform CAS for intent recovery (with WRITE-GRANT), and delete. Its release follows the end of requests upon disconnection; no automatic reconnection with the old marker state after connection loss. `BUCKET_SCAN` combines copies before tombstone filtering; its exclusive hash cursor also considers tombstones, which is why a page can be empty and still have a subsequent cursor. No new application schema/name index API in the storage.
- `fsck` initially processes root-accessible namespace intents and then updates the object inventory. Subsequently, it validates the entire root-accessible graph, including directories, indexes, payloads, shared segments, and sparse spans. Before deleting, it checks for missing or corrupted references. Afterwards, it deletes unreferenced objects within the consistently maintained exclusive bucket maintenance session. No conflicting mutations are allowed between inventory, mark, and sweep operations; an object version condition does not replace this lock. Interrupted sweeps can be resumed with a new full run. Native Tombstones/Dedupe Receipts remain intact; deleted payload bytes do not reduce the volume file size.
- Approach for future online release, not yet implemented: general object-specific `Open`/`Close` handles plus deferred deletion (`DeleteWhenUnused`). Other readers may use a pre-marked object; when transitioning to zero handles, null checks and deletion must be atomic against new opens. The storage does not have a file system structure. The client determines which inode/index/data objects have lost their last persistent references. Normal read does not require persistent communication writes. Crash/Disconnect semantics and replication of RAM handles must be defined before release; `fsck` remains available for cleanup after failures.
- Operations involving multiple metadata objects, such as renaming between directories, require **client-side intent/commit objects** with idempotent rollback capabilities, which are also stored using GET/PUT/CAS. CAS alone does not guarantee multi-object atomicity; the precise file system visibility/recovery semantics must be established before such operations are completed. In the Go frontend, `Rmdir` and `Rename with Replace/Directory Change` permanently establish multi-inode CAS intents: mark participants in OID order, persist a common COMMIT/ABORT decision, and replace markers with the selected inode images. Other accesses help to complete interrupted operations; readers without WRITE capabilities can read the old committed image in PENDING mode or the new image in COMMITTED mode. Remote directories maintain a persistent Removed state against Creates using old handles. Directory moves check and protect the target mount path against cycles. Live inodes remain v1, remote directories use v2; markers/intents require a common upgrade of all mounts.
- `fsync` only confirms after native persistence. `TRUNC` shortens the last chunk and removes redundant chunks based on a published metadata state. **Until SUBSCRIBE is implemented, explicit use of old/stale client and kernel caches is sufficient for testing;** therefore, the test version does not guarantee immediate visibility between mounts. With SUBSCRIBE, the client must work consistently: snapshot/update checks, cursor/connection validation, invalidation, and resync must prevent stale cache responses. The atomic storage/CAS rules already apply. POSIX locks, `mmap` write coherence, and all POSIX edge cases must be specified separately; they are not automatically guaranteed by "multi-host mounts".

#### Native Read-Only/Overlay Mounts

`stqr-fuse --readonly-bucket ID` mounts exclusively for read; `--bucket ID` mounts a standard RW file system. Using both options together, the first bucket is used as the lower and the second as the private upper. Separate `--readonly-uri`, `--readonly-username` and `--readonly-password` options allow for a remote shared base and a local upper; without overrides, the URI/credentials of the RW connection are used. Each bucket receives its own fully authenticated client connection. `readonly` also sets the kernel `ro` flag and prevents all mutations, including intent-based operations, on the client side; pure reads do not require persistent communication writes. `--allow-other` allows for additional local UIDs on the host FUSE configuration, without revoking Unix file permissions.

The upper uses its own root marker `STOR` v1 with the Lower-Bucket-ID and a segmented `STOM` manifest structure. Buckets formatted as overlays cannot be mounted without a corresponding base. The canonical manifest contains sparse Directory records (Dir-OID, Lower-Dir-OID, Opaque/metadata flags, inode attributes, sorted name entries). An OID of 0 in the name entry is a deletion marker. New/created directories are opaque and do not allow previously hidden Lower content to reappear. A Root-CAS publishes changes to multiple overlay directories atomically; normal file changes continue to use independent inode CAS. The currently used Sparse Manifest Editor supports a maximum of 64 MiB and rewrites the manifest when namespace changes occur; this is designed for small local configuration/upload overlays.

Metadata Copy-up only stores its own attributes and specific content references, not the expected lower-level content version. Partial changes consist of its own data objects and references to unchanged lower-level data/index objects, each with a bucket/object ID, offset, and length. These content objects remain unchanged under their ID; new content receives new object IDs. A materialized upper cannot repeatedly resolve unchanged ranges through a mutable lower-level inode and thus mix old and new content. Incorrect or missing references lead to an error instead of silent replacement resolution. Unchanged lower-level files without an upper copy are processed. Storage format identifiers for STFS/STIX remain; the previously existing lower-level content counters in STFS v3 and STIX v2 are outdated and must be removed with a newly specified format identifier or a verified conversion. Attribute fields such as atime/ctime are preserved. Protection and access to base objects, especially for upper buckets that are offline, require a separate reference/maintenance agreement; a deleted version check does not replace this.

`--whitelist=conf.json,fop-files/` only allows files relative to the mount root and the entire specified directory tree. Existing lower-level directories are also recognized without a trailing slash. No globs, absolute paths, or dot/parent components; new directory rules require a slash. The canonical list is persisted in the upper: omission takes over the stored list, an explicit and different list is rejected. Both Rename/Exchange and actual write/metadata/delete operations check the list. Atomic save files must also be in an allowed area. The frontend whitelist is not an isolation against direct SDK operations with RW bucket credentials and is not a process sandbox.

`--fsck` with both bucket options exclusively locks the upper, checks its visible graph and all used lower content references, removes unreachable overlay directory records, and collects unreferenced upper objects. It never deletes lower objects. The opened, pure lower connection simultaneously prevents lower cleanup during this check. Faulty/outdated base references break before the sweep. Automatic online storage release remains pending. After completing lower maintenance, upper-fsck removes redundant whiteouts, whose name is missing from the current lower directory, as well as whiteouts in opaque directories. Names already present in the lower directory remain masked; after removing a redundant whiteout, a later newly created lower name becomes visible again. During this process, there are no parallel lower writes, as the upper maintenance session does not freeze the lower. Unreachable, but not marked as deleted, upper directory records are reported as ESTALE (Eventually Stale) and are updated with their local data during lower directory changes. Complete rebase and capturing offline stored upper dependencies by lower-fsck are still open; these cases cannot be promised as automatic repair. Read-only opens allow mmap for PHP; PHP's `LOCK_EX` functions within the same mount using local kernel locks, without promising a distributed lock. `touch` can explicitly set atime/mtime; normal reads do not persist atime.

### 14.5 Directly integrated S3 HTTP endpoint

- S3 is an integrated access path for the cluster server and is integrated under `/s3/` in the existing HTTP server. There is no separate gateway process or additional listener. Applications can directly use `http://localhost:7419/s3`; Apache/nginx can publish the same path on a TLS endpoint. Proxies must pass the signed hostname, path, and query parameters unchanged. The existing list/subnet configuration also applies to S3.
- The functional library in the `client` package maps the S3 namespace to normal STQR objects. The HTTP adapter in the `server` package handles routing, SigV4, and existing bucket grants. The native volume layer does not require any special S3 operations.
- The initial, FOP-oriented scope is **PUT/GET/HEAD/DELETE, Range-GET and LIST v1/v2 including Prefix, Delimiter and Pagination**. PUT supports streams, private/public-read ACLs, Content-Type, ETag, modification time, and custom metadata. The extended scope includes Multipart (Initiate/UploadPart/ListParts/ListMultipartUploads/Complete/Abort), CopyObject/UploadPartCopy, DeleteObjects and ListBuckets/GetBucketLocation/GetBucketVersioning. Versioning, general bucket policies, non-empty tags, general lifecycle policies, SSE and SigV4A are not offered.
- Standard Object ACLs: `x-amz-acl: private|public-read` for PUT/CopyObject/Multipart-Initiation; `GET/PUT ?acl` reads/modifies ACLs as S3 XML or via Canned ACL headers. WRITE covers WRITE_ACP, READ covers READ_ACP; the bucket identifier is the canonical owner identifier. Other grants are rejected. Only `public-read` allows anonymous GET/HEAD including Range/ETag, never LIST, mutations, or ACL inspection. Failed signed requests do not fall back to anonymous access. The Public-Read flag is bit 1 in the STS3 flag field at offset 8 and is modified to the read flag bytes under the volume lock via a 4-byte Range-CAS, without changing the payload/ETag/mtime. Anonymous reads check the flag and read the associated payload under the same consistent read handle. STMU stores the initial ACL in flags at offset 6 (u16, bit 0), so that Complete/Recovery can retrieve it. Private objects retain their encoding; all readers must be updated with the new flags before use.
- Each S3 key has exactly one deterministically addressed native object: `SHA256("stqr:s3:meta:v1:" || NUL || UTF8(key))`. The binary header, variable metadata, and payload are all contained within. PUT staged and checks the content in advance and publishes everything atomically under native object serialization. S3 conditions like If-Match refer to the actual metadata/ETag bytes and must be checked atomically during publication; a native content version counter is not used. The mapping of large conditional publications is a design gap to be closed before release (§10.6). PUT and DELETE release old payload allocations in the volume transaction; there are no detached payload objects or delayed memory deallocation that is deferred to a later S3 garbage collection.
- Object format **STS3 v2/v3**, Little Endian, fixed field widths without padding: Magic at offset 0 (4 bytes), Version=2 for normal objects, respectively 3 for multipart ETags at 4 (u16), reserved=0 in v2, respectively multipart part count in v3 at 6 (u16), status flags at 8 (u32), own native OID at 12 (32 bytes), payload length at 44 (u64), mtime in Unix nanoseconds at 52 (u64), MD5 ETag at 60 (16 bytes), variable metadata length at 76 (u32). The fixed header is 80 bytes in size. This is followed by the key and sorted header/metadata pairs with text/Varint codec, followed by the payload. Header and variable metadata are a maximum of 64 KiB in size. Fixed fields can be directly addressed; note C/Rust byte order/unaligned access. Range-CAS can modify fixed fields. DELETE is a native atomic delete with memory release, no remaining delete flag with payload.
- The S3 frontend provides LIST with prefix and pagination. It maintains the name view required for this over normal objects. A regular LIST call should not require a full bucket scan. The server does not interpret any S3 headers in the KV path.
- Multipart uses **STMU v1**: a native upload object with a 32-byte binary header (Magic, Version, State:u32 at offset 8, Metadata length:u32 at 12, Updated:u64 at 16, Created:u64 at 24), up to 4 MiB of variable metadata and compactly appended parts. Replacing a part atomically releases the old content. Complete persists the selection and target publication intent, along with a stable Request-ID/Time, before writing to the target. State changes compare the actual Intent/Status bytes using CAS; Resumption uses the same Request-ID. Recovery must protect a later, foreign target content with atomic content/publication conditions, not with an object version number. If recovery cannot prove the earlier publication success due to a later, foreign target content after a lost ACK, the upload intent is marked as failed. After Complete, parts are released; a small Retry record in the upload object lasts for one hour. Abort deletes the open upload and parts. Failed validation or capacity limitations re-open the upload via a 4-byte Range CAS for Retry/Abort. A Startup/Minute worker re-checks ownership rights, terminates valid intents, discards parts from revoked owners, and removes uploads after 24 hours without committed progress or expired records. Up to 10000 parts, 5 MiB minimum except the last part, 5 GiB maximum per part. Currently, upload data is compactly rewritten and staged locally when changes occur; a more efficient Multipart data path remains an optimization, not a prerequisite for complete memory release.
- S3 access keys are persisted as a subarray within the existing user, not in a second user/credential catalog. IDs are unique within the cluster; a user has a maximum of 32 keys. Signing secrets are sealed using AES-GCM under a key derived from the cluster token and are bound to the user ID/access key ID. Admin lists and retry responses do not contain secrets. A change of the cluster token requires re-sealing or re-creation of the keys. Locking/deleting a user and revoking a bucket grant also applies to S3. GET/HEAD/LIST require READ, PUT, DELETE; internal metadata access does not extend external permissions.
- The HTTP adapter checks AWS SigV4 for header and query signatures; FOP uses path URLs and the region `eu-west-1`. The region is part of the signing scope and is not a placement switch. The endpoint is intended for TLS termination at the proxy or local HTTP access. SigV4 supports signed chunks with/without trailers, as well as STREAMING-UNSIGNED-PAYLOAD-TRAILER. Chunk/trailer signatures, decoded length, and CRC32/CRC32C/CRC64NVME/SHA1/SHA256 checksums are checked before publication. Uploads are staged into immediately unnamed local files before publication; cancellation, errors, or process termination release their storage. For GET, permission flags, metadata, and payload are included under the same volume read handle, and the range is copied to an immediately unnamed snapshot file (the direct S3 path does not have the 1-GiB staging limit of the native WebSocket GET). The volume lock is released before network backpressure. A previously separately read HEAD should not replace the shared flag/header/payload capture; ongoing downloads retain their local copy, while native deletion may already release the storage.
- Multiple server instances can manage the same namespace using native CAS, provided that the corresponding native object paths support shared placement. The HTTP integration itself does not implement any additional replication, distributed locks, or subscription coherence. LIST provides pagination based on the currently read state, and does not offer a transactional snapshot of multiple HTTP requests.

### 14.6 Required native frontends

The Linux kernel driver (`kstqr`), Linux FUSE client and Windows driver
(`stqr-windows` using WinFsp) share the STFS filesystem format. The integrated
S3 client and block device library use the same bucket API. All format logic
stays in clients. Each frontend maps its own persistence requests to explicit
STQR sync calls (§§10.8–10.10).

---

## 15. Admin Dashboard and Operational Use

### 15.1 Structure

- The dashboard is embedded within the HTTP daemon and uses the common binary WebSocket codec (§13) after basic login. No separate web adapter or dashboard daemon. The administrative API and dashboard use the same handlers.
- Login as `ADMIN` is required for making changes; only authorized accounts are allowed to view statistics.

### 15.2 Main View: Nodes and Volumes as a Tree Table

Example:

| Node / Volume | Class | Storage Used | Free | Read IOPS | Write IOPS | Read MB/s | Write MB/s | P99 Read | P99 Write | Status |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| ▾ Node-A | — | 1.2 TB | 0.8 TB | 42k | 11k | 850 | 210 | 3 ms | 9 ms | healthy |
| ↳ nvme0n1 | SSD | 700 GB | 300 GB | 37k | 10k | 720 | 190 | 2 ms | 7 ms | active |
| ↳ disk.img | HDD | 500 GB | 500 GB | 5k | 1k | 130 | 20 | 8 ms | 18 ms | active |
| ↳ RAM cache | RAMCACHE | 20 GB | 44 GB | 12k | 0 | 120 | 0 | 0.2 ms | — | active |

**Real-time Ticker:** One-time STATS_SUBSCRIBE, followed by immediate and every **3 seconds** pushed snapshots of the same collector, as for the Generation Builder (§7.1). Delta counters yield IOPS/throughput, physical utilization is not confused with logical bucket utilization. Outdated/offline data remains visible. No external time series service is required for the data path.

### 15.3 Admin Menus

- **Nodes:** Membership, Join/Leave Status, Fencing/Quorum Health, Failure Domains, Version.
- **Volumes:** Tree structure, Online/Draining/Unmounted State, Class, Mount Path, Capacity, SMART/IO Errors, Add/Remove.
- **Increase Storage Volume:** within the existing Node/Volume tree, with Node and Backend Path, Unit Input, discrete Slider, Quick Steps, Before/After Preview, and retrievable Capacity Limits. Files/RAM can grow up to the previous capacity plus available space; 4-KiB alignment is checked in the UI and API. Physical Storage Devices exclusively take on their fully externally increased capacity. An ongoing task binds Node, Volume, Target Size, and Operation ID; controls and closing are locked until a response is received. A lost response can be re-checked with the same ID. No management of virtual disks or their frontend metadata in the object server.
- **Buckets:** Create, delete, configure; display client-side format string as a separate table column, with `-` for invalid format; no interpretation or management of bucket contents; Replication Count, EC Profile, Base Storage Class, Read-Replica/RAMCACHE Budget, Quotas, Access Rights; `CURRENT` vs. `DESIRED`/`NEXT` display.
- **Bucket Statistics:** Logical/Physical Bytes, Number of Objects, Reads, Writes, Appends, Top Hot Ranges, Cache Hit Rate, Durable Copies, EC Overhead, Policy Compliance.
- **Generations:** CURRENT/NEXT, Rebuild Reasons, Selected Coordinator, Plan Costs, bytes moved/remaining, Migration Status per Range, ETA only as an estimated metric, Quorum Progress.
- **User:** Admin/User, Bucket Sharing, Credential and Token Rotation, Audit Log.
- **Alarms:** nearfull, full, lost quorum, degraded replicas, EC below threshold, stale owners, failed migrations, unsafe hardware flush, hot I/O.

### 15.4 Administrative Operation

Create a Dashboard-JS wrapper to generate binary messages according to §13.7. Use scripts with HTTP Basic plus `/api/message` or the JSON Volume Comfort API. A volume is validated, formatted, mounted, and configured in a single Add call. New nodes start without init-/join-CLI subcommands via the daemon configuration or `--connect`. There is no separate administrative CLI or local Map Agent.

---

## 16. Security and Operational Concept

### 16.1 Roles and Secrets

- `CLUSTER_TOKEN`: Grants access to the **Node role** and Node-to-Node functions, but not to normal user sessions via an alternative, unauthenticated path.
- Users and administrators must prove ownership of their private keys. Password derivation and key generation are performed exclusively on the client, within the dashboard in the browser. This applies to initial setup, bootstrapping, and password changes.
- The server must never obtain or reconstruct user passwords, private keys, or decrypted bucket keys. An old password hash is not sufficient for authentication. The administrator stores a public identity.
- The server checks the role and bucket ACL. Revoking or modifying an account, session, or ACL invalidates any cached permissions on all affected connections.
- Token rotation: new/old cluster token versions in a controlled transition phase; a compromised token is an incident that can enable Node impersonation.
- Admin actions are audited with the actor, timestamp, old/new policy, generation, and outcome.

The internal S3 frontend access uses the same native object connection and its streaming/routing functions across multiple nodes. The reserved Basic-Auth profile `node-frontend-` encodes the Base64url of `schema:u16=1,issuer:ID,cluster:ID,bucket:ID,user:ID,original_permission:u32,account_revision:Digest,operation:ID`; this authenticates only the node service. The account revision is SHA-256 of the complete canonical account JSON structure. Before a WebSocket upgrade, the target verifies the current membership, the exact bucket header, account/ACL, and the active task at the issuer via `VERIFY_FRONTEND_OPERATION`. A cluster token, along with known account IDs, alone does not create a user session. This profile applies only to `GET /api/ws`, never to dashboards, cookies, or administrative HTTP calls. The connection remains object and bucket-bound; internal metadata reads/CAS retain the originally authenticated HTTP permission. Tasks and connections end with the HTTP context; at most 256 such active tasks are registered per node. Account/ACL revocation and membership exclusion invalidate existing connections. Before voluntary membership exit, the issuer only terminates its running frontend tasks.

#### Encrypted buckets

**Encryption is transparent to formats.** For an encrypted bucket the client library is the only layer that converts between plaintext and ciphertext.

| Layer | What it sees and does |
|---|---|
| Format | Uses the same GET, PUT, range, CAS and subscription operations as for an unencrypted bucket. It sees plaintext object IDs and values, including its own metadata. Offsets, lengths and comparisons refer to plaintext. |
| Client library | Encrypts the object ID and value before sending them. Uses the encrypted ID for routing. Translates ranges and conditions, decrypts results and notifications, and returns the original IDs and plaintext bytes. If it cannot obtain the key, it fails the operation. It must never fall back to plaintext storage. |
| Server | Receives encrypted IDs and encrypted values as ordinary key-value pairs. It applies the same access checks, atomic operations, placement, replication, clone and recovery rules to those bytes. It never interprets or decrypts them. |

**Key distribution.** An access grant assigns permissions to a user on a bucket. The client generates the bucket’s AES key. To give another user access, an authorized client encrypts that AES key with the recipient’s public key. This encrypted copy is the *wrapped key*. Only clients may generate, wrap, unwrap, replace or exchange bucket keys.

The server enforces grants, stores the encryption flag and holds a wrapped key for each authorized recipient. It delivers that package to the recipient’s client, which unwraps it locally with the recipient’s private key. Changing a credential requires the client to rewrap the affected keys. The server cannot create a usable key package from an administrative permission alone.

The dashboard performs these operations in the browser. The integrated S3 endpoint must refuse access to encrypted buckets because it runs inside the server process.

### 16.2 Isolation

- Bucket-specific namespaces, quotas, backpressure, and I/O scheduling prevent a customer from indefinitely blocking the entire cluster.
- Optional client-side AEAD encryption; if enabled, key management is separate from the volume data format.
- The admin can manage bucket policies without modifying the direct client I/O paths.
- Central storage settings are managed in the PG editor; bucket views show the derived values, PG mapping, and the conversion progress. Any change must affect all referencing buckets.

### 16.3 Hardware/Data Errors

- Checksums for metadata and journal. Silent corruption of external data can remain undetected without additional integrity information.
- Use replicas/EC fragments for repair; do not repair from unvalidated read caches.
- Volume format and recovery tools are available independently of the distribution.
- "Disk full", "Journal full", "GC stall", and "failed flush" must provide explicit error messages and should not be interpreted as "SUCCESS".

---

## 17. Go Project Structure and Development Rules

Current Implementation Task: Volume Library plus Single-Node Daemon, integrated Admin Dashboard and Tests; no separate Admin CLI. The overall architecture includes a `stqr` daemon binary in the root and **a maximum of three library packages**: `volume`, `server`, `client`. The FUSE client is a separate binary `stqr-fuse` under `cmd/stqr-fuse`; it receives URI, username, password, bucket ID, and mount point as parameters and uses the client library. The Linux adapter uses `go-fuse` for the FUSE kernel interface. No `pkg/` or `internal/`-hierarchy with one package per individual component, no separate Admin CLI/Agent/Dashboard binary.

```text
stqr/
  go.mod
  main.go
  cmd/stqr-fuse/
  kernel/                  # Linux kernel driver (kstqr)
  windows/                 # Windows driver (stqr-windows, WinFsp)
  volume/
    volume.go
    format.go
    index.go
    arena.go
    gc.go
    *_test.go
  client/
    client.go
    protocol.go
    transport.go
    stats.go
    map.go
    blockdevice.go
    filesystem.go
    s3.go
    *_test.go
  server/
    server.go
    transport.go
    config.go
    cluster.go
    planner.go
    migration.go
    replica.go
    objects.go
    stats.go
    dashboard.go
    dashboard/
    *_test.go
  bindings/
  testdata/
  docs/
```

Import Graph: Root -> server/client; server -> client/volume; client and volume -> standard library or external libraries. `client` is independent of `server/volume`. `volume` does not recognize HTTP/cluster data types; the `server` adapts to local storage requests. Public Wire types needed together are in the `client`, without involving server logic there. Tests are performed within the respective package or server integration tests, without import cycles.

The FUSE/S3/block device files are functional libraries within the `client` package. Optional, heavy platform adapters can be activated via build tags; new module/package boundaries are only introduced when there is a demonstrable need and within the three library packages. The Dashboard JS uses the same documented codec, without Go imports.

`context.Context` limits individual calls, not automatically membership lifetime. Buffer/queue/staging budgets are finite. Persistent and Wire structures are versioned, deterministically serialized, and independent of the Go memory layout. Structured logs do not contain secrets.

---

## 18. Tests and Formal Invariants

### 18.1 Essential Invariants

1. Every valid object address belongs to **exactly one** logical range per bucket in every committed map.
2. Ranges are complete, contiguous, monotonically sorted by `start`, and begin at `0`.
3. There is at most one write authority per key, even in the presence of parallel import, failure, and retry.
4. Volume metadata must be consistent after every recovery, even without Sync. Only an explicit successful Sync guarantees recovery of the caller’s preceding disk writes. Later unsynced writes may survive or disappear. RAM remains volatile.
5. Two parallel appends to an object are visible in a **single, unique order**; no interleaving.
6. A repeated mutating request with the same request ID has **at most one logical effect**.
7. Outdated object content or deletion state cannot become authoritative again after cutover/failover. The relevant factors are ownership/fencing records and the ordered transfer of mutations, not the highest object version number.
8. READ_CACHE is never considered a durable copy.
9. No unauthorized bucket or node operation is accepted.
10. A confirmed plan/ownership switch can be unambiguously reconstructed after coordinator crash and quorum recovery.

### 18.1.1 Acceptance of the Guiding Principles

| Attempt | Expectation |
|---|---|
| A node remains offline, a transfer is pending, and another key is available | The independent key remains usable. Affected requests provide a valid result, redirect, or 503 within the budget. No false 404. |
| After APPEND, the response is lost and the required owner is unavailable for an extended period | Each server attempt ends promptly. The client retries indefinitely with the same request ID. Upon returning, it receives the original offset. Only one APPEND is visible. |
| If a persistent failure occurs, cancel the call or allow the deadline to expire | The client stops retrying for this call. Other operations remain unaffected. |
| Configure three copies on two suitable nodes | The dashboard and direct API reject the configuration. The previous configuration remains effective. |
| Create an empty bucket on three suitable nodes | The first PUT targets all required copies immediately, without a backfill pass. |
| Delay one replica and then stop the owner | Return as soon as the requested guarantee is proven. Never serve a stale copy. Confirm persistence only after explicit sync. |
| Write A, sync successfully, then write B and crash | Recover A. B may survive or be absent. Neither write may be torn. Repeat with an overwrite, DELETE and APPEND. |
| Run a burst of writes without sync, then inject a flush failure during sync | No per-write flush is required. The sync reports failure. A disconnect or retry cannot manufacture success. |
| Repeat DELETE and APPEND with lost ACK during import | No resurrected key, no duplicate APPEND. GET requires a maximum of three requests for a stable pair and reachable owners. |
| Perform the same change via dashboard and API | The same solver decision for identical inputs. No local target selection. An empty difference does not result in a copy request. |
| Instrument idle, start, bucket opening, and warm-up | No periodic inventories, no full scans on start, no unnecessary owner roundtrips or precautionary GETs. |
| Saturate HDD or network separately | A proven bottleneck triggers the rebuild process. Pure time-based operations do not start the solver. |
| Clone large and small buckets, then separate A → B → C | No key iteration during cloning. Shared maps, local COW access, and correct views even after restart. |
| Write, read and conditionally edit an encrypted object through an unchanged format | The format sees plaintext. The server handles encrypted IDs and values through its ordinary operations. A grant carries only a wrapped AES key. |

### 18.2 Unit Tests

| Module | Cases |
|---|---|
| Hash | Golden Vectors over Go/C/Rust, Empty-/Binary Keys, Bucket Separation, Direct 256-Bit IDs |
| Ranges | Start 0, MaxHash, Off-by-One, Splitting of Minimal Ranges, Merge, Sorting, Gaps/Overlaps |
| Maps | Encode/Decode, Checksum, RAM Buffer/Segment Lifetime, Corrupted Maps, Concurrent Refresh |
| Planner | Byte-/IO Balancing, Majority Rule in Merge, Hysteresis, Hot Range, Failure Domains |
| Volume | File vs. Block Device Mock, Header Corruption, Alignment, Sync, Hotplug State |
| Object | Complete/Range Put/Get, Delete, Trunc, APPEND Creation, Concurrent Partial Writes, Checksum, Tombstones, Large Objects from Many Records and Massive Small Objects |
| Quota | Guaranteed-/Absolute Limits, 507 on Unfulfillable Increase, Protection of Foreign Reserves, Parallel Growth, Retry/Refund, Class-/Replication Needs |
| Append | Parallel Appends, Offset/Sequence, Request-ID Retry, Zero-Length, MaxSize, Retry after Timeout |
| Replica | Proof of Response Time according to §10.5, Failure, Replay and Exclusion of Outdated Readers |
| Auth | Node Token Verification, HTTP Basic/Session Auth, Replay, RBAC, Bucket Access, Admin Only |
| Protocol | Status Varints including 301/401/507, Variable Sequence Headers, Partial Frames, Multiple Frames, Fuzzing, Backpressure, Stream Abort, Redirect Targets and GOAWAY during Drain |
| Frontends | S3 Key Handling/Listing/Range CAS, FUSE 1-MiB Limits/fsync/truncate, Block Device Library with Sub-MiB Accesses over Object Ranges, NBD FLUSH/TRIM, Go SDK Retries |

### 18.3 Property-Based/Fuzz Tests

- Random buckets and object hashes, random split/merge sequences; always exactly one range lookup.
- Random `PUT/PUT_RANGE/APPEND/TRUNC/DELETE/GET/GET_RANGE` operations with reference model, including concurrent changes to the same object.
- Random map changes while clients send requests to older generations.
- Protocol fuzzing for all frame/handshake parsers and persistent record decoders.
- Interleaving of replication ACKs, request retries, and fencing.

### 18.4 Crash and Fault Injection

With artificially small volumes (e.g., **4, 8, 16, 32 and 64 MiB**) and deterministic random seeds:

- Inject a crash before and after each persistence boundary in §9.6, during a torn journal or commit record, during home-page writeback, during checkpoint publication and again during replay. Test a range overwrite crossing a block boundary, a B+ tree split, an append sharing a block with synced bytes, and deletion followed by reuse.
- Validate tree reachability, separator ordering, extent ownership, free-space accounting and APPEND retry results after every restart, including runs with no explicit Sync. Recover a complete state consistent with the last acknowledged Sync and any later surviving mutations. Never expose a partial split or a partly overwritten key.
- Stall home-page writeback after the redo commit is durable. A covered Sync must be able to complete once its other required guarantees hold. Crash before writeback resumes and verify that replay recovers the confirmed state.
- Node crash in the middle of `APPEND`, during copying, during catchup, and immediately before/after cutover.
- Kill and restart source/destination/coordinator separately.
- Packet loss, delayed/duplicated/reordered requests (simulated at the application protocol level), TCP disconnects, half-open connections, network partitions.
- Volume full, nearly full, sudden unmount, I/O errors, bit flips, corrupted superblock, checkpoint rollback.
- Token rotation and permission revocation during active sessions.
- Simultaneous bucket policy changes, join, leave, and hotspot rebuild reasons.

**Acceptance criterion.** Preserve every successful sync through recovery on HDD and SSD. Permit complete unsynced writes to survive or disappear. Never duplicate an append or create competing primary owners. Report any failure to meet a requested guarantee.

### 18.5 Last and Stress Tests (Small Volumes)

- Objects of 2 B, 2 KiB, 4 KiB, 16 KiB, 64 KiB, 200 KiB, 250 KiB, 256 KiB, 1 MiB, as well as larger native objects across multiple records/segments, mixed; high object count on small test volumes due to short churn cycles.
- Many small, parallel appends to the **same** log, as well as many independent logs; verified sequential byte prefix.
- 1→2→3→N nodes, each with MiB volumes; distribution/replication under load.
- 95–99% fill level, GC and rebalancing, new empty target volumes, critical backfill situation.
- Slow placement: nearly empty/sufficiently free volumes, new empty nodes and expanded PG masks do not cause cosmetic payload migration; check relative free space threshold, hysteresis, occupied relief effect, and actual capacity expansion. Existing valid replicas and owners will be retained if a role/policy change is sufficient.
- Stable frontend IDs: the same already allocated logical data blocks and unchanged index pages retain their IDs when repeatedly overwritten/APPENDed. Check truncate/re-grow, competing clients, rename, overlay copy-up, as well as crash/retry; temporary logs separate from permanent payloads. Track per test volume read/write bytes, network bytes, remaining old payloads, and map changes; simply having the same allocation does not prove I/O minimization.
- Hot-range through 90% reads on a key; split isolation and cache replication; separate high write/append load.
- Thousands of small buckets, many empty ranges, aggressive merge sequences.
- Thousands of customer buckets with shared PGs: a central change to storage class/replication affects all associated buckets, obtains individual quotas and ACLs, and does not create bucket overrides. Check mixed effective PG versions during a migration, including offline areas, reconnect, newly created buckets, and PG changes; the shared cache budget must not be multiplied per bucket.
- Map with simulated hundreds of thousands of ranges (without large data volumes) for memory/lookup benchmarking.
- Benchmark metrics: IOPS, throughput, P50/P95/P99, CPU/operation, system calls, copy bytes, flush/commit latency, write amplification, map size, recovery time.

### 18.5.1 Additional Protocol/Operational Acceptance

- Race-based operations: initially, implement a measurement/stress test harness with simultaneous triggers, delayed/crossed fragments, and reconnects; measure conflicts, convergence time, and overhead. Subsequently, design the race algorithm and verify its uniqueness/crash safety, without assuming a grant/ABORT algorithm in advance.
- There is no reason to introduce a new generation without a clear justification; bundle multiple reasons for rebuild, and initiate the next run directly after Finalize when the reasons are executable; use rebuild with 0 payload bytes for purely logical splits/merges.
- Continue to use independent placement groups (PGs) and secure access for longer partitions. Maintain open control decisions and reasons for restarts. Never exclude participants due to timeouts.
- Use shared stats-codec golden vectors for Go/JS, 3-second push without polling, multi-part snapshots, BootID switching, and replica accounting without logical double-counting.
- Empty/UNKNOWN client map, random initial contact, 301 with patch/push, boundary ranges/split/merge/old patches, and segmented updates without false range extension.
- Key verification/cookie/origin check, HTTP and WebSocket with identical admin handlers, Q exactly one terminal response, F without success RESPONSE and with the negotiated error path, limited queues and stream termination without partial commit.
- HDD fallback only on free SSD space without external guarantee reserves; SSD to HDD => 507; Index/Arena/COW overhead can trigger 507 even with logical quotas.
- Automatic empty-config/standalone start, --connect remains usable in case of unavailability; an add call only formats the specified new target; a damaged existing volume is not deleted during restart.
- DRAIN/SHORT/CLUSTER shutdown, ongoing flushes and lost STOP pushes; Forceful disconnect only after confirmed external fencing, LOST instead of false NOT_FOUND.
- 10-byte sync appends in pre-reserved arenas, actual physical bytes and write amplification; a crash on the same physical tail block must not destroy previously synced bytes.
- RAM: PUT/APPEND/CAS, 507 instead of Eviction, local copy after restart is empty and restored from live replicas before activation, Total loss resets runtime, old runtime retries => 410, DRAIN receives state, SHORT with replica restore and complete cluster restart with empty RAM data; CACHE activation v1 => 501.
- Replica reads in SHORT and Primary failure, with current, outdated and prepared replicas, must be checked separately (§10.5).
- GET, STAT, mutation responses and preconditions expose no content version. Disjoint range comparisons remain independent. Apply the same in-place rules to local writes, replica application and recovery (§9.6).
- Trace physical addresses for repeated PUT_RANGE and range CAS on a large allocated object. Existing extents stay in place. A failed CAS changes nothing. Repeat with inline values, shared physical blocks, sparse holes and a nearly full volume with only the recovery reserve available.
- Force leaf, parent and root splits. Verify that surviving pages retain their addresses, only structural growth consumes new pages, and unaffected branches are untouched. Measure journal bytes, home writes, allocation counts, barriers and Sync latency separately for repeated edits to one page and edits to distinct pages.
- Sparse: PUT_RANGE creates missing objects/null gaps, TRUNC increases without physical null filling; large ZERO extents at small volumes, partial overwriting, crash replay and migration.
- EVERYWHERE/System: Join/Leave/SHORT, complete system object copy per member, automatic config credentials/system volume, hash storage of other accounts and authentication from reachable system replicas. Inappropriate physical space on join => 507.
- S3/FUSE: LIST/Prefix/Pagination and Range-GET in the first S3 scope; Multipart with recovery/cleanup; testing phase may have stale caches, introduction of SUBSCRIBE is required afterwards for consistent cache/update processing.
- Later ENet: Packet loss/duplication/reordering, isolated ordered streams, independent request IDs, delayed final bytes, Latest snapshot discarding without mixing, channel exhaustion, reconnect with the same operation IDs and no automatic membership exclusion due to transport timeout.
- Later: Snapshot+SUBSCRIBE without registration gap, cursor-based replay, Range-updates/TRUNC/DELETE and takeover of active subscriptions during cutover/drain.

### 18.6 Long-Term and Verification Tests

- Continuous chaos testing over many generations with seed reproduction.
- Migration of large number of ranges during intermittent write load peaks.
- Rolling upgrade/format version mismatch.
- Mandatory Git checkpoints: Before any change to persistent formats (especially system structures, volumes, file systems, and block devices), the previous compatible state MUST be tagged as a release or checkpoint, and the tag MUST be published. Existing tags remain unchanged.
- The format CI MUST check out every Git tag, build the server and frontends, generate persistent test data including FS, block devices, and S3, and then terminate the old process. Subsequently, only the tested new version runs on the same files and checks all generated data for correctness and consistency based on independently captured content and metadata. Another restart checks the persistence of the read or migrated state. Missing producers, empty test sets, and skipped tags MUST NOT result in a successful check; older tags may require explicit adapters.
- Regular operational, recovery, and cluster tests are also run. The CI cluster uses multiple processes or server instances on localhost with separate ports. Active jobs and the format checker are described in `docs/ci.md`.
- Scrub and rebuild after targeted data errors.
- The history checker verifies the mutation order for each key and atomic reads. After confirmation, a later read should not provide an outdated value during replica switching.

---

## 19. Implementation Phases and Acceptance Criteria

### Phase 0 – Specification Freeze

- Complete wire format, on-disk versioning, API, and durability contract.
- Plan measurement harness for coordinator races; final race algorithm only after stress tests. Independently, specify administrative membership changes, ownership fencing, and APPEND retry window.
- Golden test vectors for hash, binary protocol, and map.

### Phase 1 – Local STQR Node

- One node; regular file volumes and RAM buckets; superblocks, segment records, index/checkpoint/replay; `PUT/GET/PUT_RANGE/GET_RANGE/DELETE/APPEND/TRUNC/CAS` including HTTP/WebSocket transport and streaming, request ID and group commit, and guaranteed/absolute quota.
- Bucket administration, basic/session/user RBAC with automatic configuration and EVERYWHERE system objects, integrated dashboard/API, shared stats collector and Go SDK; sparse extents and adaptive single-node map.
- Crash at each simulated I/O step. Recover all successfully synced disk state. RAM starts empty locally and restores from surviving replicas before serving. Loss of all processes clears volatile data. No arbitrary eviction occurs during normal operation.

### Phase 2 – Range Engine and Hotplug

- Hash ranges, split/merge, replicated map without automatic migration; coherent server map, segmented adaptive client map; volumes live add/drain; real-time statistics.
- **Acceptance:** Splits/merges without moving bytes; correct direct client lookup; 95–99% scenarios in a small test setup.

### Phase 3 – Multi-Node Cluster and Generations

- Cluster join via `CLUSTER_TOKEN` + seed URI, consensus metadata, coordinator per scope, key handover according to §4.3, stale map retry.
- **Acceptance:** Safe move during parallel appends/CAS and crashes; stress test measurement of competing candidates before designing the race algorithm, coordinator reconnect instead of re-election, need-rebuild follow-up and drain only in the created plan.

### Phase 4 – Durable Replication and Balancing

- Replication and EVERYWHERE, failure domains, valid replica reads and recovery for disk and RAM via the same solver.
- Acceptance according to §18.1.1 including delayed replicas and parallel migration.

### Phase 5 – Frontends, Dashboard, Performance

- C/Rust SDK, FUSE with 1-MiB chunks, block device library with 1-MiB objects and smaller ranged transfers, integrated S3 HTTP endpoint, admin dashboard with real-time node/volume table and bucket management; NBD on the same library as needed, later QEMU integration prepared.
- **Acceptance:** Multi-mount FUSE with CAS conflicts and initially allowed test caches; S3 including LIST/Range-GET and block device semantics, end-to-end tests with common object operations.

### Phase 6 – Extensions

- Optional ENet transport with three delivery classes (§13.9), SUBSCRIBE/UNSUBSCRIBE with migration handover, optional CACHE strategy, dynamic RAM read caches, cache coherence, erasure coding, segment-based EC, quorum-ACK variants, SSD/NVMe-specific fast paths.

---

## 20. Remaining Details and Future Features

The following detailed questions do not change the invariants of the core concept.

### 20.1 Persistence, Recovery, and Coordinator Races

- First, reproducible stress tests/measurements of competing coordinator offers and statistics submissions; **only then** finalize the race algorithm and preliminary selection/conflict messages. No exclusive GRANT/ABORT solution is specified. Then, verify uniqueness, binding, crash/reconnect behavior, and membership transitions.
- Measure redo encoding, journal capacity, checkpoint cadence, page sizes, append arena growth and memory use. The in-place update and recovery rules in §9.6 are settled.
- For the commitments in §10.5, provide proof of a safe response in the case of delayed copies and after an owner failure.
- Deduplication retention, explicit client release, and behavior after expiration, DELETE/recreation/TRUNC. Request IDs and their purpose are explained in §10.3. RAM maintains deduplication in live replicas; after the loss of all copies, the runtime reset contract applies.

### 20.2 API Edge Cases and Resources

- GET_RANGE exactly at/behind EOF: empty success or 416? Zero-length and integer overflows; TRUNC if no object exists. PUT_RANGE recreation, null filling, and TRUNC enlargement are decided.
- Further measurements of queue/staging/in-flight budgets and quota sizes. Logical/physical absolute credits, persistent volume guarantees, and conservative object size profiles are implemented, including disk replication (§5.5.1); Host/rack/zone failure domains and further load shedding remain open.
- Exact hash domain/key length encoding and Golden Vectors Go/JS/C/Rust. Native 256-bit IDs are defined as unique.

### 20.3 Protocol and Operation

- Machine-based codec schema/golden vectors for specific messages; race-related entries are only finalized after the measurement phase. The physical on-disk codec remains independent of the logical CopyRecord transport.
- Concrete system bucket object keys/schemas for public keys and ACLs, system volume starting size, credential rotation, and browser session recovery; no certificate/CA setup.
- Rolling upgrades, capability negotiation, and format migration, especially for client-side layout changes; enable features only when all affected peers are supported.

### 20.4 Frontends and future features

- Multi-Mount FUSE: CAS/Intent protocols for rename/link/unlink across multiple metadata objects and recovery. Old test caches are allowed until SUBSCRIBE; when introduced, cache/kernel visibility must be consistently implemented.
- S3: binary object formats with metadata/payload envelope and client-side naming for LIST and Prefix/Pagination. LIST and Range-GET are part of the initial integrated scope; multipart including recovery/cleanup, copy, bulk deletion, and bucket discovery are implemented. Block device: NBD frontend with Flush/FUA and standard QEMU integration is implemented; Trim, growing resize, and distributed exclusion through ALL-Member Bucket Leases are implemented; automatic live capacity notifications remain an expansion.
- SUBSCRIBE/UNSUBSCRIBE: Journal retention, resync for slow readers, relay/reconnect handoff, and end through privilege revocation. Snapshot/registration barrier and handover during migration are already defined.
- CACHE strategy: eviction/miss behavior and class selection; until then, reserved and activation with 501 must be rejected. RAM replication and replica restore are part of v1.
- ENet: Channel pool, optional cgo builds, HTTP authentication for session binding, transport version, and ordered-stream reconnect barriers; RELIABLE_UNORDERED is not a native ENet mode (§13.9). No TLS/certificate dependency.
- EC and mutable Read Cache coherence: Stripe/segment layout, append pre-processing, and fragment recovery. Additional READ_CACHES remain separate from normal valid RAM/disk replicas.

### 20.5 Contractual issues to be clarified

1. How can the unique binding according to §4.1 be verified in an asymmetric scenario and safely continued upon reconnection?
2. **Deduplication Release:** Should clients explicitly release completed operations, or does a documented retention period apply? How is a retry handled after the expiration of the period, without silently retrying?
3. **Remaining Object Edge Cases:** GET_RANGE at/behind EOF and TRUNC of a missing object; the existing range/null/expansion rules remain unchanged.

---

## 21. Unique Selling Points and Product Positioning

STQR is a **Single-Node-First, Range-Partitioned Distributed Object Store** for binary objects of varying sizes with direct client routing. It is not intended to be a database or a complete POSIX file system kernel. The following unique selling points are **desired combinations of features**, not claims that each individual component would be new or unsurpassed on its own.

### 21.1 Differentiating Features

1. **From Local Volume to Cluster without API Changes:** A single node with a regular volume file is fully functional. Additional, equally capable nodes join via cluster tokens and peer address; placement and redundancy can then be expanded generationally. Availability in case of failures continues to depend on the actual number of replicas and quorum.
2. **Explicit, Extremely Compact Hash Range Map:** The 256-bit hash is used only for stable logical addressing. The actual position is determined by changeable, sorted range starts and locations. New hardware does not automatically force a CRUSH-like remapping of all affected ranges.
3. **Split/Merge Independent of Copying:** A range can initially be logically halved or merged with a compatible adjacent range; only then does an independent placement decision cause data movement. This allows controlled, prioritized, and as late as possible rebalancing.
4. **A Placement Abstraction for Multiple Targets:** Actual bytes, read/write/append IOPS, utilization, volume class, redundancy, and hotspot isolation are all fed into the same planner interface. A separate request router can additionally distribute reads to valid replicas/caches.
5. **Centralized Storage Contracts for Many Buckets:** PGs define HDD/SSD/RAM-based basic storage, replication/EC strategies, cache settings, and placement for all associated buckets. Quotas and user access remain individual per bucket. Storage changes are implemented through **NEXT Placement Generations**; `desired` and `effective` remain distinguishable for each affected range.
6. **Small objects.** A compact per-volume index and in-place updates avoid creating a separate file for each object. Measure the actual I/O and metadata costs for 2–250 KiB values.
7. **Atomic append for journals and logs.** Per-key ordering, stable offsets and retry protection let the caller group appends under an explicit sync without a distributed multi-object transaction.
8. **Directly Usable General Clients:** A native binary protocol and Go/C/Rust SDKs serve any application. FUSE and NBD/Blockdevice are standalone frontends; S3 is directly integrated into the HTTP server of the nodes.
9. **A Transport Protocol with Role-Based Capabilities:** The same compact protocol is used by clients, nodes, and administrators; the initial authentication and assigned role each limit the allowed operations.

### 21.2 What is Not a Unique Selling Point

Range-splitting, explicit placement tables, distribution based on metrics, replica caching, or append-oriented object stores already exist in other projects. ScyllaDB tablets, FoundationDB data distribution, Ceph PG Upmap, and SeaweedFS volumes are important references. **STQR differentiates itself through its tailored overall profile**, not through a claim of inventing these individual techniques. Any alleged superiority over these systems must be proven through rigorous testing.

---

## 22. Strengths and Expected Operational Qualities

| Strength | Root Cause in Design | Measurable De-provisioning Criteria |
|---|---|---|
| Low Entry Barrier | Single Node, File Volume, Identical APIs | Functional Startup and Crash Recovery without Three Servers |
| Precise Capacity Balancing | Size Statistics per Partable Range | Maximum Volume/Node Fill Level, Migration Bytes, Remaining Headroom |
| Planned Migration | CURRENT/NEXT, Per-Key Handoff | P99 Latency During Rebuild, Throughput, Interruption Time |
| Small Client Metadata | Sorted Range Starts, Segmented Adaptive Client Maps and Map Pushes | Map Size per PB / per Bucket and Lookup P99 |
| No Central Data Forwarding | Client Routes Directly Based on the Map | Additional Hops and Bytes per `GET`/`PUT` |
| Flexible Storage and Cost Levels | Central PG Policies and HDD/SSD/RAMCACHE Classes | Fulfillment of Tier/Quota Requirements, Cost/GB, Cache Hit Rate |
| Efficiently Manage Very Small Objects | Segment-Based Format and Local Hash Index | CPU/op, Write Amplification, Physical Bytes/Usable Bytes |
| Reliable logs | Atomic, retry-safe APPEND and explicit Sync | Confirm no duplicate appends, overlapping offsets or loss of the synced prefix after recovery. |
| Expandable Access Paths | Native SDKs, Integrated S3 and Other Frontends | End-to-End Interoperability over Go/C/Rust, S3, FUSE, NBD |

**Assessment:** These strengths represent design goals and are, to some extent, structurally plausible. Their quantitative impact needs to be compared with alternatives under identical hardware, durability policies, replication levels, object size distributions, and workloads.

---

## 23. Weaknesses, Limitations, Risks, and Comparison with Alternatives

STQR reduces some specific target conflicts of other systems, **but it does not eliminate the fundamental costs of distributed storage**. In an early project stage, factors such as operational maturity, test coverage, and the ecosystem are likely to be significantly weaker than those of Ceph.

### 23.1 Specific Trade-offs

| Aspekt | Potential STQR Advantage | Remaining Weakness/Risk | Countermeasure |
|---|---|---|---|
| Compared to Ceph | Smaller, size-aware migration units; Single-Node-First | Ceph has mature recovery, scrubbing, security, and operational tools, as well as RBD/CephFS integration | Differentiated benchmarks, recovery tests, and custom frontend integration |
| Compared to ScyllaDB/FoundationDB | No underlying database stack required for pure object payloads | Their distributed coordination, split/merge, and crash testing have been extensively tested | Study protocols and test strategies, do not blindly implement |
| Compared to SeaweedFS | Explicit adaptive hash ranges and shared placement policies | SeaweedFS has mature Blob/Volume engines and frontends | Measure metadata and small object overhead |
| Compared to local file system | Cluster-wide placement and redundancy | Network, authentication, indexing, replication, consensus, and compaction create additional costs | Native single-node fast paths, group commit, profiling |
| Global Range Map | Direct routing without a central lookup | Many buckets, hot-range splits, and replica locations can inflate maps | Compression, partial maps, versioning, map size limits |
| Lazy Migration | Lower peak loads | Source/target states, deletes, tombstones, and failed moves are complex | Unique write authority, fencing, persistent cutover |
| Replication | High availability with sufficient failure domains | Additional write bytes, network traffic, and ACK latency | Clearly separated durability policies, placement after failure domain |
| Erasure Coding | Better capacity efficiency with suitable workloads | Small objects, updates/appends, and recovery can be expensive | Initially, replication, then evaluate EC later based on segment/stripe |
| RAM Read Replicas | Relieve read-intensive hotspots | Consistency for mutable objects; no durability through RAMCACHE | Subscriptions with cursor/connection validation, invalidation/leases, immutable cache first |
| Custom Volume Engine | Potentially smaller overhead per object | GC, fragmentation, silent corruption, index recovery, and wear are new challenges | Checksums, scrubbing, fault injection, format versioning |
| Shared HTTP/WebSocket Protocol | Fewer parallel protocol stacks | Authentication errors can affect both the control and data planes | Role binding, intranet access, rate limits, separate permissions, and testing |
| Go Implementation | High development and maintainability | Garbage collection, buffer copies, and `mmap`/zero-copy integration can affect P99 | Pooling, streaming, CPU/heap profiling, isolated fast paths |

### 23.2 Physical and Consistency-Related Limits

- **99% Full:** Small ranges enable more precise moves, but do not guarantee either space on the target or sufficient space for further writes, replica creation, or host failure. Safety reserves and `full`/`nearfull` rules remain necessary.
- **Two Generations are Not a Transaction:** For guaranteed, linearizable object operations, fencing, persistent ownership decisions, change management, idempotency, and crash recovery are still required.
- **Partitions:** A single node does not protect against host loss. If authority or persistence proof is missing, the service remains accessible and responds according to §10.5. The decision dependent on this remains open.
- **Hot Objects:** Splitting isolates a hot object, but does not distribute its writes. Read-cache scaling only works with a correct subscription/invalidation strategy.
- **S3/POSIX/Block:** `LIST` requires a name view in the S3 client; FUSE requires file system metadata and semantics; NBD requires flush/discard/partial writes. These gateways are not just a protocol wrapper.
- **Crash durability.** Only a successful explicit sync guarantees the covered disk state. Drives must honor flush and FUA. Concurrent syncs may share a barrier.
- **Visibility.** Publish complete changes under a short local lock. Run disk barriers outside that lock. Later writes may proceed within bounded buffers. Reclaim obsolete data only after every dependency has been released.

### 23.3 Comparison – Without Proven Superiority

| Criterion | STQR Target | Ceph | ScyllaDB / FoundationDB | SeaweedFS |
|---|---|---|---|---|
| Primary Purpose | Slim Object Store | General Distributed Storage | Distributed Databases | File/Blob/Object Storage |
| Starting with a Node | Core Design | Technically feasible, HA typically ≥3 hosts | Possible depending on mode, different production topology | Possible |
| Explicit Adaptive Ranges | Yes | PGs plus Upmap, alternative granularity approach | Yes, Tablet/Key Ranges | Volumes instead of Hash Ranges |
| Placement based on real Bytes | Planned | Partially via external/supplementary mechanisms | Available | Volume-based mechanisms |
| Client-side direct routing | Planned | Yes, native Ceph clients | Partially / depending on request path | Yes, depending on API path |
| Small Objects | Example workload 2–250 KiB, no size limit | General Object Store | Database-oriented | Blob-oriented engine |
| Native VM/Filesystem Integration | FUSE and NBD Frontend; exclusive NBD exports with ALL-Member Leases | Mature: RBD/CephFS | Not primary purpose | Various frontends |
| Production-ready | To be developed first | High | High | Established |

This table evaluates **alignment and architecture**, not current benchmark winners or guaranteed features of an unreleased version.

---

## 24. Purposes and Suitability

### 24.1 Primary Target Groups

1. **Databases and Search Systems with Outsourced Payloads:** Small to medium-sized, immutable or overwriteable binary values; the application manages its own domain-specific metadata and transactions.
2. **Transaction logs, journals and events.** APPEND returns a stable position and supports safe retries. Applications call `Sync` at their chosen durability boundaries. STQR does not manage consumer offsets or provide a stream processing engine.
3. **Object Storage for Application Systems and SaaS:** Tenant- or bucket-level separation, individual storage classes, quotas, permissions, and S3 access via the integrated HTTP endpoint.
4. **Scalable Storage for Small Deployments:** Starting with a single server or local file; later cluster membership, additional volumes, and generational rebalancing without API changes.
5. **Read-Intensive Workloads:** Frequently accessed binary objects, pre-calculated values, artifacts, or media segments; Hot-Range isolation and additional valid read caches are particularly useful.

### 24.2 Other Intended Use Cases

| Use Case | Frontend | Suitability / Condition |
|---|---|---|
| Online Games, Ephemeral Shared State | Native RAM Buckets | Replication protects against single-process restarts; loss of all RAM processes clears the data |
| Application Caches with Runtime Binding | Native RAM Buckets, later CACHE | RAM does not displace; CACHE can be evicted at any time |
| Backup Artifacts and Small Blob Archives | Native SDK / S3 | Good for many medium-sized objects; EC for cold data only after implementation and benchmarks |
| CI Artifacts and Build Caches | Native SDK / S3 | Good candidates for immutable objects and Read-Cache distribution |
| File Access to Object Storage | FUSE | Initially limited POSIX semantics; no guarantee of unallocated POSIX across multiple hosts |
| VM Images and General Block Devices | Blockdevice Library, NBD, later direct QEMU driver | Only with correct chunk atomicity, Flush/FUA, Trim, Snapshots as needed |
| HPC/Analytics Payloads | Native SDK | Suitable when access patterns are object-oriented and not primarily POSIX-based |
| Cold, Capacity-Oriented Storage | HDD / later EC | Potential for efficiency, but recovery time and space reserve must be carefully planned |
| Read Acceleration as a Paid Service Tier | RAMCACHE Read Replicas | Only with coherent read semantics; RAMCACHE is never considered a durable replica |

### 24.3 Initially Inappropriate or Lower-Priority Use Cases

- Complete replacement for CephFS with distributed POSIX locking and equivalent semantics from version 1.
- Applications that require successful writes even without demonstrable write authority.
- Write-intensive hotspots on a single mutable object that should be able to parallelize without application-side sharding.
- Systems that expect general ACID transactions across multiple objects.
- Unlimited S3 feature set or immediate full POSIX compatibility.
- Use under critical production load before verified crash, recovery, security, and upgrade readiness.

### 24.4 Benchmarks to Confirm Product Value

STQR should be tested reproducibly against Ceph and a suitable local or volume-based object store baseline. The tests must cover at least 2/4/16/64/200/250-KiB and 1-MiB objects, as well as larger native objects, Read/Write/Append/CAS, synchronized persistent ACKs, 1×/2×/3× replication, high physical fill levels, node failure with limited response time and reconnect, administrative disconnect, rebalancing, and hotspot reads. RAM should be measured separately with its volatile replica/restore contract. The following metrics should be logged: IOPS, throughput, P50/P95/P99, CPU/op, RAM/object, physical bytes/utilized bytes, recovery time, and bytes per migration decision. **Only based on these values can quantitative performance or cost claims be made.**

---

## 25. Guide to Architectural Contracts

| Question | Relevant Section |
|---|---|
| Which layer is responsible? | §2 |
| Who determines the allocation and when is a new plan created? | §§4.1–4.3, 5.3 and 7 |
| How are quotas and COW views maintained correctly? | §§5.5 and 5.9 |
| When does the caller receive a response? | §§10.3, 10.5 and 10.8 |
| What must a change demonstrate? | §18.1.1 |

## 26. Supplementary Usage and Formatting Agreements

The bucket quota selection uses the same hierarchically-graded, bidirectional size controls as volumes, and a "Maximum" button. The basis is the freely usable space of the appropriate data volumes, based on the available node capacity images, minus any unused guarantees from other buckets; the administrator's storage remains excluded. For an absolute quota of an existing bucket, its already used logical size is added. The conversion to predictable logical bytes takes into account the selected profile "Typical Object Size", including "1M (Blockdevices)". A percentage field is not displayed. The current collector provides the individual local node; Peer aggregation later uses the same capacity images without invented remote values.

### Networkboot and QEMU Frontend

`networkboot/` contains the separate boot gateway; `qemu-plugin-nbd/` contains the block device library, the NBD exporter, and the Linux NBD connector. QEMU uses standard NBD without recompilation. A bucket can contain an arbitrary number of named devices: exactly one binary metadata object per device (stable device ID, size, name, manufacturer/model/serial number) and systematically addressed 1-MiB stripes, without a segment list. Smaller I/Os use GET_RANGE/PUT_RANGE directly without a full read-modify-write; missing stripes provide zeros. No additional client data cache. The format and address calculation are in `qemu-plugin-nbd/README.md`. Exclusive NBD exports, GC, and Clear use persistent ALL-Member leases. Clone follows §5.9 and does not require a lease or interruption of ongoing access. The administrator's volume journals store Membership Epoch, Sequence Highwater Mark, and a fresh server token for each grant. Non-resumable leases are released after the loss of the owner socket or owner restart. Resumable leases remain locked for authenticated resumption; a simple network interruption or inactivity does not unlock them. After verifying the old exporter, an administrator can release the precisely named lease with BUCKET_LEASE_REVOKE from its owner node. Routed object I/Os remain direct.

The native boot path loads the kernel and initramfs via HTTP and mounts the STFS rootfs using kstqr with a private STOR/STOM upper for each boot session. The published rootfs, its boot artifacts, and the manifest are all located together in the image bucket named by the administrator (e.g., `ubuntu`); the manifest refers to this bucket itself. Only for the initial setup, a separate block device bucket `[name]-bd` is used; after successful import, explicit synchronization, and publication, only this temporary installation bucket is deleted. Failed installations retain their identity for subsequent use. There is no additional permanent `bootroot-…`-bucket.

The Edit Helper mounts `[name]` directly as a writable native file system; no installation block device is required. `edit-image neu --copy-from=ubuntu` creates a new target bucket using the transitive server-side copy-before-write mechanism and associates its boot manifest with the new bucket ID. PXE uses `[name]` as the lower and `[name]-uuid` as the private upper.

Persistent private session markers enable the automatic cleanup of orphaned uppers and temporary users after a gateway restart; before deleting a upper, a cluster-wide exclusive maintenance permission must be demonstrated, proving that no active storage connection exists. A gateway loss alone is not a proof of inactivity. Edit sessions only remove their temporary user, never the image; as long as other clients still have this image open, this user will remain until a later successful inactivity proof. PAM activates separate personal `username_home`-buckets. Details, metadata agreement, and current limits are available in `networkboot/README.md`.

### Implementation of the Unversioned Object Contract

All nodes and clients use only `stqr.v3` with HELLO version 3. Older WebSocket sub-protocols are rejected. The message envelope retains its own format identifier.

### Comparing Byte Predicates: Up to 1 MiB under the Same Volume Handle as the Subsequent Mutation or Read

`Precondition.compare` protects approximately a small S3 metadata header during a large PUT operation, without having to compare the entire payload. `ReadCondition` checks the metadata header and length before transmission while holding a read lock; it does not require historical content. The byte predicates and length conditions are part of the retry fingerprint.

New Go/Kernel file system entries use STFS v7 and STFT v3 according to the common format contract above. STIX v3 represents lower data objects with a boolean. An overlay lower must remain readable; a writable source requires its own COW bucket. New copy-ups check a lower data fingerprint and report ESTALE if the contract is violated. Previous lower inode references are purely for decoder compatibility and must be converted before writing; the kernel requires a verified conversion or creation for such overlays.

### Compatibility with Existing Volume Formats

The implementation writes native volumes in format 7 and accepts the known formats 2 to 7. When opening, an older volume is converted transactionally and in place to format 7; an interrupted upgrade is continued on the next opening. Small values are immediately stored in the compact object record, simple external values use a shortened descriptor. Persistent APPEND-retry proofs are stored in a separate tree; PUT, PUT_RANGE, CAS, TRUNC, and DELETE do not create such proofs. Outdated content counters are ignored during reads. Unknown formats are rejected without reformatting; downgrades are not allowed.

### Client Format Limits and Background Work

FUSE, kstqr, and WinFsp interpret the common file system format exclusively on the client. QEMU/NBD interprets its device metadata and systematically named 1-MiB stripes also on the client. The server provides buckets and opaque objects with GET, PUT, PUT_RANGE, APPEND, TRUNC, DELETE, and byte-level CAS under the respective object stripe; PUT, PUT_RANGE and CAS update allocated bytes in place under §9.6. They expose no object version numbers. The integrated S3 frontend uses the same object methods.
General exclusive object leases are independent of the data format. For TRIM, only the NBD client chooses DELETE or, for WRITE-only, empties the stripe payload.

Priority 1 applies to directly accessible user reads/writes, including their required replica I/Os and synchronous copy-before-write COW buckets. The WebSocket receives requests independently of execution; object requests are executed in parallel, resource-limited goroutines. Object/volume locks ensure their atomicity. Upload headers and data frames maintain their order. Missing peers do not occupy local I/O slots (§10.5).
Priority 2 applies to mandatory migration of the current rebuild map.
Priority 3 applies to ongoing background tasks such as node/volume draining, physical bucket cleanup, and other long-running processes. Already committed ownership/replica obligations are also safely completed even in an originally optional task; a pause must not lose write authority. An atomic memory step is completed; before the next limited step, the priority is re-checked. RPCs waiting on remote peers do not hold a local I/O priority.
The maintenance goroutine cooperatively yields after limited actions using `runtime.Gosched()` and slows down during client I/O while still making progress under sustained load. If the mandatory diff queue is empty and fully confirmed, the node can report its readiness for generation completion.

The owner can preempt a previously assigned movement for a requested key. If the movement is already running, its priority is raised. The client does not make placement decisions. Processing remains limited by §10.5.

The confirmed deletion notification immediately makes the bucket inaccessible and is passed on to subsequent generations. Physical cleanup is not a completion criterion of the announcing generation. Each node continues to work in small idle portions, bypassing occupied locks and reporting its local completion. Only then can a short subsequent control decision finalize the remaining administrative remnants.

Once all the required components of the round have been fulfilled and confirmed by the participants, optional long-running processes are stopped at safe, limited step boundaries. Their task and progress are persistently transferred to the subsequent round; their overall completion is not a completion criterion of the current generation. In particular, a node drain does not mean that all data must be evacuated in a single round. The final membership removal still requires the secure transfer of all necessary data.

**Implementation Gap:** The audit [Rebuild and I/O priority audit](docs/rebuild-priority-audit.md) documents the missing, consistent I/O authorization, the separate drain class, and the shared interruption/resumption phase for optional operations. The existing, page-by-page bucket cleanup already fulfills the decoupling from the generation completion; this does not yet result in the complete fulfillment of this contract.

Currently, the storage dashboard displays the opaque format identifier and does not offer format-specific management. For a later version, optional client-side format hooks with preview, management, and copy-and-paste commands are provided (see "Later Extension: Format Hooks in the Dashboard"). The storage data path remains format-independent.

### Usable Deletion Operations in the Dashboard

Confirming a user or bucket deletion immediately closes the dialog.
The affected line displays **"Deletion pending"** until the replicated
metadata change has been confirmed. Further deletions can be confirmed;
the browser sends them via a shared serial deletion queue, regardless of
list queries and navigation. The WebSocket dispatcher allows global
administrative changes to run within its existing limited worker budget,
so that they do not block the processing of subsequent independent requests.
The global controller continues to serialize metadata commits. Errors
remain visible per line, repetitions retain the same operation ID and
the same options. An outstanding operation is not displayed as successful.

When deleting a bucket, the option **"Delete user if this is their last bucket"** is
enabled by default. Candidates are non-admins with effective access
control (ACL). Another active or locked bucket with effective access
control protects the account; buckets that have already been marked for
deletion do not. Administrators and accounts outside the affected ACL
remain. The bucket deletion pre-notification and the removal of orphaned
accounts are published atomically by the same ALL-Admin decision.
Physical cleanup remains deferred. If the option is disabled or the
optional boolean (for older clients) is missing, no accounts are deleted.
The operation uses manually assigned Opcode semantics version 3; version
2 remains readable on the receiving end.

### Bucket Connections by Name and Copiable Identifiers

When an authenticated HTTP/WebSocket upgrade is used, `X-STQR-Bucket` accepts both
bucket names and the previously used 32-digit hexadecimal ID. Valid hexadecimal IDs have
priority; `name:NAME` forces a literal name resolution. Successful
bucket connections receive the canonical hexadecimal ID in the corresponding response header.
ACL, format, system bucket, and lease checks remain unchanged. The node
fixes the resolved ID before format binding. Afterwards,
only this ID and the placement map are used, even during reconnect
and owner changes; renaming or reusing a name cannot redirect
existing connections to a different bucket.

Go and native client libraries provide an additional constructor with
name/ID selector, while ID-based calls remain compatible. FUSE, kernel mount
(including lower buckets and block devices), Windows, and NBD tools can
use names. FUSE documents GNU long options with `--` and provides
`--password-file=PATH` as an alternative to the password argument or standard input.
Bucket IDs can be marked and explicitly copied in the dashboard; copying
must also work in normal intranet HTTP without the clipboard API.

### Future Extension: Format Hooks in the Dashboard

A planned optional registry of dashboard hooks per opaque format identifier is being considered.
This could supplement each bucket with a format-specific menu, for example,
to manage block devices, view filesystem files, or list S3 contents.
Additionally, copy-and-paste commands for mounting and starting
a VM with a BD as a disk would be offered. These adapters use
the respective client formats and authorized normal object operations;
the volume format, placement, and storage server continue not to interpret
their internal structures. Unknown formats retain the general
bucket view. These hooks and format menus are only planned here and are
not yet part of this usability PR.

## 27. User Quotas, Object Transfer, and Format Tools

Users are allowed to create new buckets under their own canonical prefix `username-…` without requiring an administrator role. The number of buckets is not limited. An administratively set shared byte limit applies to these buckets, which are assigned to the creator on the server: `0` indicates that no new prefix buckets are allowed, while `-1` means unlimited. Normal ACL (Access Control List) permissions to other buckets remain unaffected. The mapping to the user ID is retained during creation and cannot be lost by renaming or old metadata encoders. The budget is calculated logically; replicas do not consume it multiple times, and COW (Copy-on-Write) inherited content counts towards the respective logical bucket view. Physical space limitations still result in 507.

Normal users can also use the existing `BUCKET_CLONE` command:
The source must be readable for them, the fresh, empty target must belong to their immutable creator ID, and it must still have their current name prefix. They need write access to the target and a user quota that is not zero. The inherited logical bytes count together with the remaining prefix buckets; if the limit is exceeded, the COW links are rejected before publication. Source ACLs are not copied, and source write permissions are not extended. Checks are also performed on the receiving coordinator and again before publication. An existing copy remains after later revocation of the source read permissions. Bucket-bound object connections are limited to object operations.

The dashboard provides the quota setting with the same exponential sizing as for volumes/buckets: a two-way slider and K/M/G/T/P input, lower limit of 0, available physical space as the upper limit, as well as a separate checkbox for unlimited. User rights and budget cannot be checked solely in the interface.

The dashboard initiates an object transfer using the client library.
The client authenticates with the source and destination and directly addresses the respective
owners. User secrets do not leave the client. If necessary,
the destination system uses §2.3. An explicit administrative inventory reads the involved
volumes in parallel and page by page; it is not a periodic
rebalancing or statistics scan. COW inheritance, tombstones, and replicas must
be merged into a complete logical view without duplicate objects. The coordination does not perform format interpretation and does not need to
forward all node data to a central server.

The first transfer version requires an unmounted source and an empty,
unmounted destination; existing exclusive object leases protect the process.
Read-only sources allow only a read-only lease.
Object IDs and content remain intact. Only assumed write operations are counted until completion. Only after the explicit final
syncs of all involved destination connections and confirmed lease releases can
success be reported; no explicit sync per object. Errors or interruptions can leave an incomplete
destination bucket and should not be mistaken for success. Secret access data remains with the client; permanent, secret-free
transaction receipts prevent uncontrolled repetitions after a restart.
The binary messages and boundaries are described in `docs/bucket-transfer.md`.

Format conversions remain the responsibility of the client. The FUSE tool provides, in addition to
mounting, Tar import/export for file systems and Raw import/export for
block devices. Incremental Tar import compares type, size, and timestamps,
retains newer target files, and does not delete any names that are missing from the archive.
It is a fast metadata comparison, not a content hash comparison.
Existing inode/payload IDs remain stable during updates.
Sync is only requested on explicit request, bundled at the end.

FUSE, the Windows client, and the kernel file system automatically initialize a writable bucket when its root object is actually missing. An existing, empty, or corrupted root, as well as access/network errors, prevent reformatting. Concurrent initializations use CAS-if-absent; the losing side re-reads the published root. Read-only access is never initialized. A destructive `--init` is not part of this contract.

### Flat Log File System `fs-log` (Ticket #220)

Linux FUSE and the kernel driver support the explicitly chosen format `fs-log`; `fs` remains the default. There are only files, one object per file, without a root object, additional metadata, or headers. File names consist of at most 32 bytes; the object ID contains the name, padded with null bytes on the right. The encoding remains unchanged during bucket renaming and COW. File modes and owners are not stored.

Append-only allows directory listings, object lengths, and opening, even with O_RDWR; unauthorized read access is rejected. O_TRUNC is only allowed on an empty file and must be atomically checked against concurrent APPEND operations. Write access is only allowed at the end and is mapped to APPEND, with positioned writes having an expected length equal to the offset. O_APPEND uses the atomic object end. GET and overwrite operations are protected by the generic server-side bucket permissions. Sync occurs only on explicit request. The server does not have any file system structure. Details and Linux calls are available in `docs/fs-log.md`.
