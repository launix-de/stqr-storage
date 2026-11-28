# Maintained range accounting

Exact occupancy and quota facts are maintained alongside native record changes, bounded by placement prefixes rather than object count. Ownership changes require complete exact prefix coverage before publication; missing coverage is unknown and must retry, never silently become zero.

Planning reads the nearest stored known prefix through at most 257 direct key lookups. Ancestor-density estimates are advisory only. Exact quota admission and authority transitions continue to use the complete proof APIs. Actual selected transfers may enumerate their records and seed exact child counters from that already necessary inventory.

Demand and growth statistics retain the master implementation, including the statistics-placement changes merged in #140. This change does not enable the rejected #170 reader-location hint protocol, reader-colocation optimizer, shared telemetry rewrite or its optional-transfer scheduling. It has no dependency on that branch.

Policy, pressure, periodic planning and draining consume the same maintained occupancy source. Physical usage includes metadata and receipts; forecast estimates never create quota credit. No ordinary request or planner timer may turn a missing counter into a full object or receipt-index census. Normal writes do not introduce implicit Sync.
