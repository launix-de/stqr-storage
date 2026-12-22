// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"math"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

const (
	placementBalanceDwell = 3 * dashboardRateInterval
	placementBalanceHigh  = .20
	placementBalanceLow   = .05
)

type placementBalanceDirection struct{ fromNode, fromVolume, toNode, toVolume client.ID }

// This is admission state, not another statistics history. Measurement amounts,
// intervals and means belong exclusively to the publisher's accumulators.
type placementBalanceGate struct {
	direction           placementBalanceDirection
	since, lastProposal time.Time
	active              bool
	membership          uint64
}

func (g *placementBalanceGate) observe(now time.Time, direction placementBalanceDirection, gain, movement float64) bool {
	// The solver already charges copied and network bytes. Demand a margin
	// AFTER those costs: enter above 20%, remain active above 5%. Metadata-only
	// role changes still have a bounded nonzero admission scale.
	ratio := gain / math.Max(64<<10, movement)
	if !g.since.IsZero() && now.Before(g.since) {
		g.active = false
		g.since = now
		return false
	}
	if math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio < placementBalanceLow || direction == (placementBalanceDirection{}) {
		g.active = false
		g.since = time.Time{}
		return false
	}
	// Equivalent destinations or independent useful changes in one PG must
	// not restart dwell forever on large pools. An actual reverse direction
	// invalidates it; a stationary beneficial signal may choose another disk.
	if g.direction.fromNode == direction.toNode && g.direction.fromVolume == direction.toVolume && g.direction.toNode == direction.fromNode && g.direction.toVolume == direction.fromVolume {
		g.active = false
		g.since = time.Time{}
	}
	g.direction = direction
	if g.active {
		return true
	}
	if ratio < placementBalanceHigh {
		g.since = time.Time{}
		return false
	}
	if g.since.IsZero() {
		g.since = now
		return false
	}
	if now.Sub(g.since) < placementBalanceDwell {
		return false
	}
	g.active = true
	return true
}

func (r *rangeManager) balanceGateLocked(group string) *placementBalanceGate {
	if r.balanceGroups == nil {
		r.balanceGroups = make(map[string]*placementBalanceGate)
	}
	g := r.balanceGroups[group]
	if g == nil {
		g = &placementBalanceGate{}
		r.balanceGroups[group] = g
	}
	return g
}
func (r *rangeManager) proposeOptionalBalance(group string, now time.Time, memberships ...uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.balanceActive != 0 || now.Before(r.balanceRestUntil) {
		return false
	}
	g := r.balanceGateLocked(group)
	if len(memberships) > 0 && g.membership != memberships[0] {
		*g = placementBalanceGate{membership: memberships[0]}
	}
	if !g.lastProposal.IsZero() && now.Sub(g.lastProposal) < dashboardRateInterval {
		return false
	}
	g.lastProposal = now
	return true
}

// A missing interval is not evidence of continuously sustained benefit.
func (r *rangeManager) resetOptionalObservation(group string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if g := r.balanceGroups[group]; g != nil {
		g.since = time.Time{}
		g.active = false
		g.direction = placementBalanceDirection{}
	}
}

func (r *rangeManager) acceptOptionalBalance(group string, now time.Time, direction placementBalanceDirection, result placementImproveResult, weights *placementScore) bool {
	gain := placementScoreCost(result.Before, weights) - placementScoreCost(result.After, weights)
	movement := math.Max(0, result.After.Move-result.Before.Move)
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.balanceGateLocked(group).observe(now, direction, gain, movement)
}
func (r *rangeManager) beginBalanceStep(now time.Time, optional bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	// Mandatory work in disjoint groups can overlap. An optional move
	// must wait for all running transfers and their published rest periods.
	if optional && (r.balanceActive != 0 || now.Before(r.balanceRestUntil)) {
		return false
	}
	r.balanceActive++
	return true
}
func (r *rangeManager) finishBalanceStep(now time.Time, elapsed time.Duration, resting bool) {
	rest := max(r.server.statistics.moveHorizon(), 4*min(elapsed, 6*time.Hour))
	r.mu.Lock()
	defer r.mu.Unlock()
	r.balanceActive--
	if !resting {
		return
	}
	until := now.Add(rest)
	if until.After(r.balanceRestUntil) {
		r.balanceRestUntil = until
	}
}

func copyPlacementAssignments(rows [][]int) [][]int {
	count := 0
	for _, row := range rows {
		count += len(row)
	}
	values := make([]int, count)
	out := make([][]int, len(rows))
	for i, row := range rows {
		out[i] = values[:len(row):len(row)]
		copy(out[i], row)
		values = values[len(row):]
	}
	return out
}

func placementBalanceChange(before, after [][]int, options []placementOption, destinations []rangeDestination) placementBalanceDirection {
	for i, row := range before {
		for slot, id := range row {
			if i >= len(after) || slot >= len(after[i]) || id == after[i][slot] {
				continue
			}
			a, b := destinations[options[id].Volume], destinations[options[after[i][slot]].Volume]
			return placementBalanceDirection{a.node, a.volume.ID, b.node, b.volume.ID}
		}
	}
	return placementBalanceDirection{}
}

// Admission is deliberately outside planTargets. Replaying a snapshot must
// produce the same proposal, even while a prior move is resting.
func (r *rangeManager) admitPlacement(group string, now time.Time, plan *placementTargetMap) bool {
	if !plan.optional {
		r.resetOptionalObservation(group)
		return true
	}
	return r.proposeOptionalBalance(group, now, plan.membership) && r.acceptOptionalBalance(group, now, plan.direction, plan.improvement, nil)
}
