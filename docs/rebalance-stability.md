# Stable rebuild balancing

Optional rebalancing is admitted inside the existing placement rebuild phase.
Initial placement, replica/class/policy repair, explicit drain, accepted durable
handoffs and actual capacity pressure continue through the existing solver,
reservation and transfer paths. They never wait for the optional-balance gate.
When required repair is present, advisory ranking freezes untouched healthy
ranges and cannot enlarge the baseline solver's exact copy/network budgets;
optional optimization resumes after required repair has completed.

## Schmitt trigger and rest

An optional candidate must improve the existing byte-equivalent objective after
copy and network costs have already been charged. Entry requires a net gain of
at least 20% of additional copied bytes; continuation requires 5%. Metadata-only
optimization changes use a 64 KiB admission scale. Existing-replica primary
authority repair remains a separate metadata-only step: it reduces an exact
primary-count gap greater than one without copying payload or inferring rates
from missing telemetry. The beneficial signal
must persist for nine seconds before entry. Small gains, interrupted signals,
reversed directions and invalid scores cannot arm the gate. Equivalent target
volumes can vary without starving progress on large pools. A membership change
starts a new observation period. Missing source frames reset optional admission; unavailable measurements
never become idle destinations. Rest, unknown telemetry and proposal cadence
are checked before constructing an optional measurement/solver graph. Scoring
runs at most once per three-second measurement interval per placement group.

There is at most one newly admitted optional transfer per source node, shared
across all of its placement groups. After a completed movement the node rests
from optional work for at least 30 seconds, four times the actual movement
duration, or the common measured movement horizon, whichever is larger. The
advisory horizon is bounded to a day. A required movement cannot release another
worker's optional lease or shorten an already established rest period. A failed
optional attempt also rests; already accepted durable work resumes immediately.

After each optional transfer, discard the cached optional target batch and
rebuild from current statistics after rest. This prevents one old optimum from
moving many ranges while client traffic or capacity has changed. A rejected
candidate restores the complete valid solver assignment, including coupled
capacity/quota decisions, rather than mixing rows from two different solutions.
These admission states are compact RAM records per node/group, not telemetry
histories and not part of the storage format or ownership authority.

## Capacity forecasts from shared accumulators

The existing statistics publisher samples volume allocated bytes from its normal
snapshot and bucket/volume physical allocation from the maintained immutable
quota image. Integer differences enter the common unit-neutral accumulator;
negative allocation changes contribute measured zero growth. Only accepted
publisher frames advance these observations. The existing placement half-life
configuration applies, with one week as the default. No object, request or replica
index is scanned to obtain a forecast.

Growth is bound to source node and boot and expires with stale telemetry.
Deleted aggregate keys are pruned. Range growth is apportioned from the collected
bucket/volume aggregates using the existing ownership weights; a planner no
longer keeps a cost/time cache or derives growth from its own invocation rate.
Each volume capacity goal retains only a boot binding and its watermarked target.
A forecast can enlarge an already triggered reserve; it cannot start balancing
on a healthy volume. New boots do not inherit old reserve goals.

Completed movements add elapsed nanoseconds and an event count to two common
accumulators. The ratio of their equally weighted rates gives mean duration per
move. This replaces the worker's private moving average; idle decay affects both
measurements equally. The current amount never leaks into the completed-frame
forecast.

The scoring projection conserves known resident work when node and range frames
start at different times or compressed backend I/O is smaller than logical
payload. Resident load is removed from CURRENT before projecting the solver
assignment.
Only residual background is clamped to zero, so a required seed relocation does
not leave phantom traffic or growth at its retired source. Growth already
contained in volume totals is not added twice. These are bounded
projections of collected measurements, not independent sampling windows.

## Validation

Deterministic tests cover spikes, low/high hysteresis bands, direction reversal,
clock rollback, node-wide concurrency/rest, integer precision, shrink/idle decay,
source boot/freshness, pruning, movement-duration ratios and conservation of
range growth and traffic in the objective.

The real daemon test requires one useful optional relocation with unchanged
policy and valid retry receipts, then watches three more measurement intervals
for unchanged placement and no repeated range payload copying. The two-replica
storage-class transition also runs with optional work marked busy and the rest
deadline set, proving that mandatory repair uses its existing path.
