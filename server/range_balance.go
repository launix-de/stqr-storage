// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"math"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Lazy placement is driven by remaining usable capacity, never by the fraction
// of the hash space a node owns. The distinct start/target watermarks avoid
// repeatedly shuffling small amounts of data to chase an exact distribution.
func lazyFreeWatermarks(capacity, free uint64, poolCapacity, poolFree uint64) (uint64, uint64) {
	if capacity == 0 || poolCapacity == 0 {
		return 0, 0
	}
	mean := float64(poolFree) / float64(poolCapacity)
	// The absolute floor protects tiny data volumes; cap it at 10% for
	// deliberately smaller test/embedded volumes and at half the pool mean.
	start := min(max(capacity/50, uint64(3<<20)), capacity/10, uint64(float64(capacity)*.5*mean))
	target := uint64(float64(capacity) * math.Min(.50, .9*mean))
	if free >= start {
		return 0, 0
	}
	return start, target
}

// Scheduling hints only: restarts may forget headroom targets, never ownership.
// Once below the start watermark, continue until the goal is reached, even
// after crossing the start watermark again. Ordinary writes do not start it.
// A goal belongs to the policy pool whose remaining capacity justified it.
// Another PG/mask/class query must not clear that latch. This identity excludes
// changing samples, forecasts and object IDs; only current policy pools persist.
type capacityPolicyPool struct {
	group, strategy string
	version         uint64
}

func capacityPoolForPolicy(policy BucketPolicy) capacityPolicyPool {
	return capacityPolicyPool{policy.PlacementGroup, policy.StorageStrategy, policy.PlacementMaskVersion}
}

type capacityGoalKey struct {
	pool   capacityPolicyPool
	volume volume.ID
}

func capacityGoalScope(policies []BucketPolicy) capacityPolicyPool {
	if len(policies) == 0 {
		return capacityPolicyPool{}
	}
	return capacityPoolForPolicy(policies[0])
}

type capacityGoal struct {
	target uint64
	boot   client.ID
}

// Forecast input is sampled by the shared statistics publisher. This object
// retains only the Schmitt trigger's goal, not counters, clocks or smoothing.
func (g *capacityGoal) observe(v rangeDestination, poolCapacity, poolFree, forecast uint64) uint64 {
	if g.boot != v.boot {
		g.target = 0
		g.boot = v.boot
	}
	_, target := lazyFreeWatermarks(v.capacity, v.free, poolCapacity, poolFree)
	if g.target == 0 && target == 0 {
		return 0
	}
	if g.target != 0 && v.free >= g.target {
		g.target = 0
		if target == 0 {
			return 0
		}
	}
	if poolCapacity == 0 || v.capacity == 0 {
		return 0
	}
	// Forecast a 30-second burst, but never reserve most of an otherwise tight
	// pool. Existing guarantees/in-flight reservations are excluded from free.
	ceiling := uint64(float64(v.capacity) * math.Min(.75, .9*float64(poolFree)/float64(poolCapacity)))
	g.target = min(ceiling, max(g.target, target, forecast))
	if g.target <= v.free {
		g.target = 0
		return 0
	}
	return g.target - v.free
}

func (r *rangeManager) capacityNeed(v rangeDestination, destinations []rangeDestination, policies ...BucketPolicy) uint64 {
	var total, free uint64
	for _, d := range destinations {
		if d.volume.Class == v.volume.Class {
			total = addCapacity(total, d.capacity)
			free = addCapacity(free, min(d.free, d.capacity))
		}
	}
	forecast := r.capacityForecast(v, time.Now())
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.capacityGoals == nil {
		r.capacityGoals = make(map[capacityGoalKey]*capacityGoal)
	}
	key := capacityGoalKey{capacityGoalScope(policies), volume.ID(v.volume.ID)}
	g := r.capacityGoals[key]
	if g == nil {
		g = &capacityGoal{}
		r.capacityGoals[key] = g
	}
	return g.observe(v, total, free, forecast)
}

// Evaluate a whole candidate pool once, rather than summing the same pool for
// every range/replica. The resulting thresholds are advisory placement input.
func (r *rangeManager) capacityNeeds(destinations []rangeDestination, policies ...BucketPolicy) map[client.ID]uint64 {
	type totals struct{ capacity, free uint64 }
	pools := make(map[uint8]totals)
	for _, d := range destinations {
		p := pools[d.volume.Class]
		p.capacity = addCapacity(p.capacity, d.capacity)
		p.free = addCapacity(p.free, min(d.free, d.capacity))
		pools[d.volume.Class] = p
	}
	now := time.Now()
	forecasts := make(map[client.ID]uint64, len(destinations))
	for _, d := range destinations {
		forecasts[d.volume.ID] = r.capacityForecast(d, now)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.capacityGoals == nil {
		r.capacityGoals = make(map[capacityGoalKey]*capacityGoal)
	}
	needs := make(map[client.ID]uint64, len(destinations))
	for _, d := range destinations {
		key := capacityGoalKey{capacityGoalScope(policies), volume.ID(d.volume.ID)}
		g := r.capacityGoals[key]
		if g == nil {
			g = &capacityGoal{}
			r.capacityGoals[key] = g
		}
		pool := pools[d.volume.Class]
		needs[d.volume.ID] = g.observe(d, pool.capacity, pool.free, forecasts[d.volume.ID])
	}
	return needs
}

func (r *rangeManager) capacityForecast(v rangeDestination, now time.Time) uint64 {
	growth := r.server.statistics.volumeGrowthForecast(v.node, v.boot, v.volume.ID, now)
	horizon := r.server.statistics.moveHorizon().Seconds()
	forecast := math.Max(0, growth*horizon)
	if forecast >= float64(v.capacity) {
		return v.capacity
	}
	return uint64(forecast)
}

// Caller holds r.mu. Retain current/desired policy pools only, independently of
// their samples; departed groups, retired masks and removed volumes leave no
// history. Offline inventory may forget advisory goals, never ownership.
func (r *rangeManager) pruneCapacityGoalsLocked(pools map[capacityPolicyPool]bool, volumes map[volume.ID]bool) {
	for key := range r.capacityGoals {
		if !pools[key.pool] || !volumes[key.volume] {
			delete(r.capacityGoals, key)
		}
	}
}
