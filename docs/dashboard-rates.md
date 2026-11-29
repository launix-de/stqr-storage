# Dashboard interval measurements

Every dashboard throughput value shows the same pair, in this order:

**current value per second**

ø weekly mean per second (normal weight, on the line below)

The current value is the last completed amount divided by its actual interval in
seconds. Explanatory measurement terminology appears only in tooltips.

This covers the storage overview, node rows, volume rows, bucket overview,
bucket rows, user overview and user rows. Static inventory (capacity, occupancy,
account counts) and explicitly labelled lifetime totals keep their existing
units. Storage-access bytes include mmap/RAM views and metadata; they do not
measure physical disk traffic or network traffic.

## Shared accumulator

`internal/decay.Accumulator` is unit-neutral. It retains a `float64` average,
an `int64` last completed amount, its measurement interval, an atomic `int64`
current amount and the timestamp of the last switch. `Add` uses CAS; concurrent
`Tick` atomically exchanges the current amount so each addition belongs to one
interval. Overflow saturates and is explicitly invalid, rather than wrapping.
`Snapshot`, `LastPerSecond` and `AveragePerSecond` never change the measurement.

`Tick` computes the rate using the actual interval, then updates the mean with
`alpha = -expm1(-ln(2) * elapsed / halfLife)`. The default half-life and every
dashboard mean are exactly seven days. The first tick starts measurement; the
mean starts at zero and every completed interval, including the first, uses this
formula. Idle intervals contribute zero and decay it normally. Duplicate/backwards ticks do not consume pending additions.

## Sampling and consumers

Existing byte-exact lifetime counters remain the producers. One integer-delta
adapter feeds the common accumulator; there is no new per-operation sampling,
clock lookup, floating-point update or object history. The existing statistics
publisher samples at most once per three seconds, reusing the snapshot it already
collects. Account aggregates are visited only for an accepted measurement frame,
not for every notification, dashboard reader, subscription or placement rebuild.
RAM usage scales with volumes, buckets, accounts and maintained range aggregates.
Account aggregates retain only their two logical traffic dimensions.

Peer snapshots feed the same accumulator implementation, bound to source node,
boot and ordered observations. Placement reads completed volume measurements
instead of keeping its own deltas or means in rebuild catalogs. Maintained range
counters are sampled by the publisher; planner reads cannot advance their clock.
The existing `placement_stats_half_life` setting controls both range means and
volume placement forecasts. Volume records use an additional physical read/write
pair of the same accumulator, sampled from the same accepted source frames with
this node's configured half-life. Dashboard means remain exactly seven days;
changing placement configuration never changes their meaning. Peer counters use
the receiving planner's local configuration, matching the original behavior.
Placement eligibility, reservations, hard constraints and movement rules are
unchanged. [Stable rebuild balancing](rebalance-stability.md) describes optional
movement hysteresis and the shared growth/movement-duration forecasts. Capacity
and range planners retain no separate delta counters or smoothing histories.

The optional admin opcode `0x2040` returns cached rate frames as a native Text
JSON body (request schema 1, up to 1000 user IDs). It is explicitly advertised for
peer delegation and unavailable to bucket/client connections. Empty user lists
return node/volume/bucket frames; user queries return the requested user frames
and node totals without repeating volume/bucket maps. Missing, reset, stale or
cross-boot measurements remain unknown. Dashboard aggregation sums both members
of each pair and retains unknown cluster members instead of silently omitting
their contribution. Browser reconnects and pagination do not restart a mean;
the browser does not calculate its own deltas, windows or smoothing.
