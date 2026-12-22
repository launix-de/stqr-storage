# Placement: greedy initialization and bounded continuous improvements

## Scope of the first step

PR #20 uses the cached, constrained greedy target planner, existing durable
handoffs, disk replica recovery, capacity-weighted primary rotation and bounded
parallel client requests. The source is the pre-A* implementation that passed
all twelve CI jobs at `334f8ed`, rebased onto master `4308433`, plus independent
retained-copy accounting, streaming-retry and QEMU-fixture fixes.

The unbounded exact A* assignment search is excluded. Greedy retains valid
copies and enforces the supplied eligibility, distinct-node, capacity and quota
constraints, but does not promise minimum movement or finding every feasible
assignment. Unassigned work remains pending, not proved impossible.

The [priority audit](rebuild-priority-audit.md) describes the remaining durable
PG-wide NEXT-map, queue-completion and replica split/merge work. Other existing
limits, including RAM replication and forced recovery during interrupted replica
topology handoffs, are not solved by splitting this PR.

The full project/specification review of the earlier, larger PR is preserved at
[the reviewed commit](https://github.com/launix-de/stqr-storage/blob/e93e6bdf38f5b8b552b08910ca6a31396a79f0ec/docs/project-review-2026-11-25.md).
Its A* implementation findings concern that archived version, not this base.

## Current placement decisions

An observed policy, topology, capacity or sustained load change wakes the
placement group. A pending transfer can resume independently. The coordinator
uses current measurements, constraints and the incumbent map. Wake reasons
do not select an algorithm. Storage owners return retained bytes, recent load
and one extra bit of read and write counts for congested prefixes.

Greedy placement enforces eligibility, distinct nodes, reservations and quota.
The optimizer uses a stable seed from the map and at most
`min(65536, 256 + 32 * number_of_options)` trials. Foreground IO and wall
time do not choose how many trials run. The controller applies dwell and
rest rules to the resulting optional proposal.

For each proposed copy, estimate seconds as bytes divided by the slowest
applicable source read, destination write, source send and destination receive
rate. Local moves omit the network. Peak observed rates are per boot. Until a
direction has seen at least 64 KiB/s the estimate uses 16 MiB/s. These are
estimates from aggregate counters. A shared link, foreground contention or
skewed key sizes can make actual completion slower.

The coordinator packs whole assignments into ten estimated seconds per group
generation, summing durations conservatively. Mandatory repairs come first.
Within each class it prefers higher benefit per second, then canonical range
order. Benefit includes bytes brought into compliance, useful pressure relief
and estimated savings over a 30-second horizon. A job that only exceeds the
remaining budget waits. A job exceeding ten seconds alone needs a split.
A split generation publishes only new boundaries with the same authority on
both sides of each cut, including all COW partners. The ordinary local authority
checkpoint persists the metadata. No handoff runs. A later pass evaluates the
new measurements again.

A read copy pays for both disks, network transfer and additional occupancy.
A known co-located client contributes avoided traffic plus a 4 KiB equivalent
per avoided request. This is a latency proxy. Unknown client addresses receive
no proximity credit. A concentrated hotspot can justify a split even when a
full copy would lose money. The estimate projects at most eight bisections,
discounts further concentration by 20 percent per step and charges 64 KiB per
cut. Each publication advances only one bit. Uniform bucket reads do not
justify a whole-bucket read copy.

The default equal-weight byte-equivalent criteria are:

- **Move:** newly copied payload and retry/abort metadata relative to CURRENT,
  crediting bytes already at a destination.
- **Future:** squared physical utilization plus four times predicted shortfall
  above 85% capacity over a 30-second horizon. Measured per-range growth follows
  its data; bulk migration growth is not extrapolated as application growth.
- **Traffic:** additional inter-node copy bytes, measured read/write pressure
  over the same horizon, and capacity-weighted primary concentration. These
  are forecasts/preferences, not promises about future client behavior or a
  measured topology/latency model. The internal weights are separate modules;
  no new user-facing policy/configuration schema is introduced.

All other PGs' occupancy and observed I/O remain fixed background. Retirement
of old copies is never credited as already free admission space. A normal
single-owner bucket that spans several local volumes can retain that exact
unpinned map as its seed. Its optional alternatives account for each retained
cohort part; a split does not become a mandatory move or consolidation.

The immutable map indexes bucket spans and primary counts, so PG workers do not
repeatedly scan unrelated ranges. Scoring reads maintained, immutable RAM
accounting images and per-range traffic counters only. No object, receipt or
replica census is allowed on a periodic tick, cache expiry, missing measurement,
invalid placement or policy change. There is no timed metadata-refresh window.
Unknown accounting stays unknown. Known bucket/volume physical totals include
metadata and receipts and change as storage operations commit. Whole-bucket
estimates retain these totals directly; after splitting, byte estimates are
apportioned by hash width normalized to the ranges held on each source volume.
Such child estimates are explicitly provisional: skew and layout changes
are not inferred from hash width. They never grant space or quota authority.
Only a selected concrete map difference enters exact inventory/reservation;
execution rechecks real capacity and quota before activation. Cost estimation,
greedy initialization and final map materialization are measured separately.

Actual range read/write bytes are collected for successful frontend operations,
including ranged/streamed reads and APPEND. They use the existing RangeStats wire
fields for concrete locations; unpinned cohorts retain their range counters
locally and their existing bucket/volume statistics on the wire. A Volume=0
RangeStats row is never emitted because existing decoders reject it.
Idle telemetry rows stop being pushed after 30 seconds; their cumulative
counters remain. At most 4,096 range rows are sampled per snapshot to preserve
existing wire limits; local optimization retains all active counters.
Removed/split ranges and retired source measurements are pruned.
Volume background rates are derived from successive same-boot snapshots, not
from lifetime totals or replayed snapshots. Clients still interpret FS/BD/S3
formats; the optimizer sees opaque objects and ranges.

## Contracts retained for further work

1. Construct range boundaries/layout requirements without assigning targets.
2. Build a valid initial assignment. With unchanged requirements, start from
   exactly the old assignment. Changed class/replica requirements cause only
   necessary initial changes. Unfulfilled requirements must stay visibly pending;
   retaining an under-replicated old map does not fulfill the desired policy.
3. Improve complete valid assignments within a deterministic trial budget
   and a separate memory budget. Search edges are transformations: role changes,
   replica moves or multi-placement exchanges. Keep the best valid incumbent.
4. Score transfer costs minus expected lifetime benefit, with modular soft
   criteria for storage and read/write load balance. Define a planning horizon
   and comparable units. Hard protection/admission constraints are never traded
   against a score. Count benefits relative to a fixed baseline to avoid
   repeatedly crediting a cycle. Negative edges mean the existing classical A*
   assumptions and lower bound cannot simply be reused.
5. At expiry, return the best valid assignment. Execute only the resulting
   CURRENT-to-target diff. Hypothetical search transformations cause no I/O;
   actual temporary copies still need capacity and an executable safe ordering.

Safe pruning, forced-decision propagation and equivalent-option reduction can
save work without promising polynomial exact optimization of NP-hard packing.
The general replica split/merge planner, full durable PG-wide NEXT map, RAM
replica restore, physical host/rack/zone enforcement and latency/topology-aware
traffic prediction remain separate requirements. This patch retains their
existing support boundaries; it does not declare the entire spec implemented.

Validation includes deadline/cancellation controls, independently checked random
constraint graphs, exact large-integer limits, a paired 100→3 transfer-cost
fixture, capacity-vs-copy and network-vs-local choices, unpinned cohort retention,
and a real daemon improvement without a config change that preserves another PG
and the original retry receipt. `BenchmarkPlacementImprove` reports greedy plus
optimization wall time and allocations, with the optimization time separately.
