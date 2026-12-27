// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"math"
	"slices"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

const placementImproveBudget = 65536

// Costs are byte-equivalents over one horizon. They are preferences only: no
// coefficient can buy permission to violate eligibility, copies or admission.
type placementScore struct{ Move, Future, Traffic float64 }

func (s placementScore) total() float64 { return s.Move + s.Future + s.Traffic }

type placementWorkload struct {
	Near                          client.ID
	LocalRate                     float64
	Members                       int
	Physical, Read, Write, Growth float64 // physical bytes; bytes/second
	Primary                       client.ID
	Replicated                    bool // whether CURRENT already has a replica set
}
type placementImproveInput struct {
	// Media maps logical volumes to representative indices for traffic only.
	Media                                             []int
	Bandwidth                                         []float64
	Work                                              []placementWorkload
	BackgroundRead, BackgroundWrite, BackgroundGrowth []float64
	Network                                           []uint64 // copied bytes crossing a node boundary, per option
	Horizon                                           float64
	PrimaryLoads                                      map[client.ID]float64
	Weights                                           *placementScore
	Cohorts                                           map[int][]placementCohort
	Unbound                                           []bool
	// Mandatory ranking can freeze healthy ranges and retain exact copy budgets.
	Movable                   []bool
	LimitMoves                bool
	CopyBudget, NetworkBudget placementAmount
}
type placementCohort struct {
	volume int
	bytes  uint64
}
type placementImproveResult struct {
	gains              []float64
	Before, After      placementScore
	Attempts, Accepted uint64
	Elapsed            time.Duration
	Stopped            bool
}
type placementAllocation struct {
	volume int
	bucket client.ID
}

type placementEdit struct{ rangeID, slot, option int }
type placementImproveState struct {
	d                         []placementDemand
	v                         []placementResource
	o                         []placementOption
	gains                     []float64
	x                         *placementSolution
	in                        placementImproveInput
	allocated                 map[placementAllocation]placementAmount
	shared                    []placementAmount
	used, read, write, growth []float64
	quota                     map[client.ID]placementAmount
	budgets                   map[client.ID]uint64
	loadScale                 float64
	roles, nodeCapacity       map[client.ID]float64
	score                     placementScore
	copied, network           placementAmount
	touched                   []int
	stamps                    []uint32
	stamp                     uint32
}

// A single valid incumbent, not an exponentially growing frontier. Every trial
// changes at most two locations/roles and touches only their resource counters.
// Hypothetical moves cause no I/O. Admission does not credit retired copies:
// copy-before-retire must fit even if the final assignment would free space.
func improvePlacement(ctx context.Context, d []placementDemand, v []placementResource, o []placementOption, budgets map[client.ID]uint64, x *placementSolution, in placementImproveInput, budget int, seed uint64) placementImproveResult {
	started := time.Now()
	// Bound work in trials, never in wall time. Load on the coordinator
	// cannot change which prefix of the deterministic search gets published.
	limit := uint64(max(0, min(budget, placementImproveBudget, len(o)*32+256)))
	result := placementImproveResult{}
	stop := func() bool { return ctx.Err() != nil || limit == 0 }
	finish := func() placementImproveResult {
		result.Elapsed = time.Since(started)
		result.Stopped = stop() || result.Attempts >= limit
		return result
	}
	if stop() || len(d) == 0 || len(in.Work) != len(d) || len(x.Pending) != 0 || len(x.Assignments) != len(d) {
		return finish()
	}
	if in.Horizon <= 0 {
		in.Horizon = 30
	}
	if len(in.Network) != len(o) {
		return finish()
	}
	// Bound auxiliary workspace independently of the input graph. There is no
	// population/frontier retaining a growing history of rejected states.
	if uint64(len(d))*128+uint64(len(o))*96+uint64(len(v))*256+uint64(len(in.PrimaryLoads))*64 > 64<<20 {
		return finish()
	}
	result.gains = make([]float64, len(d))
	s := placementImproveState{gains: result.gains, d: d, v: v, o: o, x: x, in: in, budgets: budgets, allocated: make(map[placementAllocation]placementAmount), quota: make(map[client.ID]placementAmount), shared: make([]placementAmount, len(v)), used: make([]float64, len(v)), read: make([]float64, len(v)), write: make([]float64, len(v)), growth: make([]float64, len(v))}
	s.roles, s.nodeCapacity = make(map[client.ID]float64), make(map[client.ID]float64)
	s.stamps = make([]uint32, len(v))
	for option, cohort := range in.Cohorts {
		if stop() || option < 0 || option >= len(o) || o[option].Volume < 0 || o[option].Volume >= len(v) {
			return finish()
		}
		for _, load := range cohort {
			if stop() || load.volume < 0 || load.volume >= len(v) || v[load.volume].Node != v[o[option].Volume].Node {
				return finish()
			}
		}
	}
	index := 0
	for node, load := range in.PrimaryLoads {
		if index&63 == 0 && stop() {
			return finish()
		}
		index++
		s.roles[node] = load
	}
	byRange := make([][]int, len(d))
	for i, option := range o {
		if i&63 == 0 && stop() {
			return finish()
		}
		if option.Range < 0 || option.Range >= len(d) || option.Volume < 0 || option.Volume >= len(v) {
			return finish()
		}
		byRange[option.Range] = append(byRange[option.Range], i)
	}
	var movable []int
	for r := range d {
		if in.Movable != nil && (r >= len(in.Movable) || !in.Movable[r]) {
			continue
		}
		if r&63 == 0 && stop() {
			return finish()
		}
		if len(byRange[r]) > d[r].Copies || d[r].Copies > 1 {
			movable = append(movable, r)
		}
	}
	if len(movable) == 0 {
		return finish()
	}
	for i, resource := range v {
		if i&63 == 0 && stop() {
			return finish()
		}
		s.used[i] = float64(subtractCapacity(resource.Capacity, resource.Free))
		s.nodeCapacity[resource.Node] += float64(resource.Capacity)
		if i < len(in.BackgroundRead) {
			s.read[i] = in.BackgroundRead[i] * in.Horizon
		}
		if i < len(in.BackgroundWrite) {
			s.write[i] = in.BackgroundWrite[i] * in.Horizon
		}
		if i < len(in.BackgroundGrowth) {
			s.growth[i] = in.BackgroundGrowth[i] * in.Horizon
		}
	}
	for i, option := range o {
		if i&63 == 0 && stop() {
			return finish()
		}
		s.used[option.Volume] -= float64(option.Held)
		if option.Held > 0 {
			w := in.Work[option.Range]
			fraction := 1.0
			if option.Range < len(in.Unbound) && in.Unbound[option.Range] {
				fraction = float64(option.Held) / math.Max(1, w.Physical)
			}
			s.write[option.Volume] -= fraction * w.Write * in.Horizon
			// Background growth already includes the retained range. Move its
			// contribution with the range; never charge it twice at the source.
			if option.Volume < len(in.BackgroundGrowth) {
				s.growth[option.Volume] -= fraction * w.Growth * in.Horizon
			}
			if v[option.Volume].Node == w.Primary {
				s.read[option.Volume] -= fraction * w.Read * in.Horizon
			}
		}
	}
	// Measurements describe CURRENT, whereas the hard solver's seed may
	// already move a range. Remove CURRENT's resident work and clamp only the
	// residual background before adding that seed. A floor based on CURRENT
	// after adding the seed would leave phantom load at retired locations.
	for i := range v {
		s.read[i] = math.Max(0, s.read[i])
		s.write[i] = math.Max(0, s.write[i])
		s.growth[i] = math.Max(0, s.growth[i])
	}
	if in.Media != nil {
		if len(in.Media) != len(v) {
			return finish()
		}
		for i, m := range in.Media {
			if m < 0 || m > i || in.Media[m] != m || v[i].Node != v[m].Node {
				return finish()
			}
			if i != m {
				s.read[m] += s.read[i]
				s.write[m] += s.write[i]
				s.read[i], s.write[i] = 0, 0
			}
		}
	}
	// This initialization is advisory and bounded too. No assignment is changed
	// until every initial hard constraint has been checked.
	for r, ids := range x.Assignments {
		if r&63 == 0 && stop() {
			return finish()
		}
		if r >= len(d) || len(ids) != d[r].Copies {
			return finish()
		}
		seen := make(map[client.ID]bool, len(ids))
		if in.PrimaryLoads != nil && in.Work[r].Replicated {
			s.roles[in.Work[r].Primary] -= 1 << 20
		}
		for slot, id := range ids {
			if slot&63 == 0 && stop() {
				return finish()
			}
			if id < 0 || id >= len(o) || o[id].Range != r || seen[v[o[id].Volume].Node] {
				return finish()
			}
			seen[v[o[id].Volume].Node] = true
			s.adjust(r, slot, id, 1)
		}
	}
	for i := range v {
		if i&63 == 0 && stop() {
			return finish()
		}
		if !s.validVolume(i) {
			return finish()
		}
		part := s.volumeScore(i)
		s.score.Future += part.Future
		// The scale is invariant under moves/role swaps; include fixed work.
		s.loadScale += math.Max(0, s.read[i]) + math.Max(0, s.write[i])
	}
	index = 0
	for bucket, n := range s.quota {
		if index&63 == 0 && stop() {
			return finish()
		}
		index++
		if limit, limited := budgets[bucket]; limited && n.over(limit) {
			return finish()
		}
	}
	for i := range v {
		if i&63 == 0 && stop() {
			return finish()
		}
		s.score.Traffic += s.trafficScore(i)
	}
	index = 0
	nodes := make([]client.ID, 0, len(s.roles))
	for node := range s.roles {
		nodes = append(nodes, node)
	}
	slices.SortFunc(nodes, func(a, b client.ID) int { return bytes.Compare(a[:], b[:]) })
	for _, node := range nodes {
		if index&63 == 0 && stop() {
			return finish()
		}
		index++
		s.score.Traffic += s.roleScore(node)
	}
	result.Before, result.After = s.score, s.score
	// Try role swaps in Greedy order before sampling payload changes.
	// This keeps equal-cost primary choices deterministic. Every swap goes
	// through the same admission checks, score and trial budget as a copy.
	if in.PrimaryLoads != nil {
		for _, r := range movable {
			ids := x.Assignments[r]
			for j := 1; j < len(ids); j++ {
				if stop() || result.Attempts >= limit {
					return finish()
				}
				result.Attempts++
				if s.trial([]placementEdit{{r, 0, ids[j]}, {r, j, ids[0]}}, stop) {
					result.Accepted++
					result.After = s.score
				}
			}
		}
	}
	// The seed depends only on the placement inputs. Pseudorandom
	// trials avoid rescoring all R ranges after every accepted transformation.
	if seed == 0 {
		seed = 1
	}
	next := func(n int) int {
		seed ^= seed << 13
		seed ^= seed >> 7
		seed ^= seed << 17
		return int(seed % uint64(n))
	}
	for result.Attempts < limit && !stop() {
		r := movable[next(len(movable))]
		ids := x.Assignments[r]
		if len(ids) == 0 || len(byRange[r]) == 0 {
			result.Attempts++
			continue
		}
		slot := next(len(ids))
		candidate := byRange[r][next(len(byRange[r]))]
		var edits [2]placementEdit
		edits[0] = placementEdit{r, slot, candidate}
		editCount := 1
		if result.Attempts%4 == 0 && len(ids) > 1 {
			other := next(len(ids))
			edits[0], edits[1] = placementEdit{r, slot, ids[other]}, placementEdit{r, other, ids[slot]}
			editCount = 2
		} else if result.Attempts%4 == 1 && len(movable) > 1 {
			other := movable[next(len(movable))]
			if other != r && len(x.Assignments[other]) > 0 && len(byRange[other]) > 0 {
				edits[1] = placementEdit{other, next(len(x.Assignments[other])), byRange[other][next(len(byRange[other]))]}
				editCount = 2
			}
		}
		result.Attempts++
		if s.trial(edits[:editCount], stop) {
			result.Accepted++
			result.After = s.score
		}
	}
	return finish()
}

func (s *placementImproveState) adjust(r, slot, id int, sign float64) {
	o := s.o[id]
	bucket := s.d[r].Bucket
	k := placementAllocation{o.Volume, bucket}
	old := s.allocated[k]
	reserve := s.v[o.Volume].Reserved[bucket]
	allocate, charge := placementAmount{lo: o.Allocate}, placementAmount{lo: o.Quota}
	if sign > 0 {
		s.copied = s.copied.add(placementAmount{lo: o.Move})
		s.network = s.network.add(placementAmount{lo: s.in.Network[id]})
		s.allocated[k] = old.add(allocate)
		s.quota[bucket] = s.quota[bucket].add(charge)
	} else {
		s.copied = s.copied.sub(placementAmount{lo: o.Move})
		s.network = s.network.sub(placementAmount{lo: s.in.Network[id]})
		s.allocated[k] = old.sub(allocate)
		s.quota[bucket] = s.quota[bucket].sub(charge)
	}
	s.shared[o.Volume] = s.shared[o.Volume].sub(old.unreserved(reserve)).add(s.allocated[k].unreserved(reserve))
	w := s.in.Work[r]
	apply := func(v int, size, fraction float64) {
		s.used[v] += sign * size
		s.write[s.medium(v)] += sign * w.Write * s.in.Horizon * fraction
		s.growth[v] += sign * w.Growth * s.in.Horizon * fraction
		if slot == 0 {
			s.read[s.medium(v)] += sign * w.Read * s.in.Horizon * fraction
		}
	}
	if cohort, ok := s.in.Cohorts[id]; ok {
		for _, load := range cohort {
			apply(load.volume, float64(load.bytes), float64(load.bytes)/math.Max(1, w.Physical))
		}
	} else {
		apply(o.Volume, w.Physical, 1)
	}
	if slot == 0 && s.d[r].Copies > 1 {
		s.roles[s.v[o.Volume].Node] += sign * float64(max(1, w.Members)) * (1 << 20)
	}
	if slot == 0 && w.Near != (client.ID{}) && w.Near != s.v[o.Volume].Node {
		s.score.Traffic += sign * w.LocalRate * s.in.Horizon
	}
	s.score.Move += sign * float64(o.Move)
	s.score.Traffic += sign * float64(s.in.Network[id])
}
func (s *placementImproveState) validVolume(id int) bool {
	return !s.shared[id].over(s.v[id].Free)
}
func (s *placementImproveState) volumeScore(id int) placementScore {
	capacity := float64(max(uint64(1), s.v[id].Capacity))
	used := math.Max(0, s.used[id])
	// Squared utilization rewards balanced headroom; forecast deficit estimates
	// bytes that would otherwise have to move again during the horizon.
	return placementScore{Future: used*used/capacity + 4*math.Max(0, used+math.Max(0, s.growth[id])-.85*capacity)}
}
func (s *placementImproveState) medium(id int) int {
	if s.in.Media == nil {
		return id
	}
	return s.in.Media[id]
}
func (s *placementImproveState) trafficScore(id int) float64 {
	read, write := math.Max(0, s.read[id]), math.Max(0, s.write[id])
	weight := 1.0
	if len(s.in.Bandwidth) > id && s.in.Bandwidth[id] > 0 {
		weight = s.in.Bandwidth[id]
	}
	return (read*read + write*write) / (math.Max(1, s.loadScale) * weight)
}
func (s *placementImproveState) roleScore(node client.ID) float64 {
	if s.nodeCapacity[node] == 0 {
		return 0
	} // fixed nodes outside this PG's option graph
	return s.roles[node] * s.roles[node] / math.Max(1, s.nodeCapacity[node])
}
func (s *placementImproveState) trial(edits []placementEdit, stop func() bool) bool {
	if len(edits) == 2 && edits[0].rangeID == edits[1].rangeID && edits[0].slot == edits[1].slot {
		return false
	}
	var old [2]int
	var nodes [4]client.ID
	nodeCount := 0
	s.stamp++
	s.touched = s.touched[:0]
	addVolume := func(id int) {
		if s.stamps[id] == s.stamp {
			return
		}
		s.stamps[id] = s.stamp
		s.touched = append(s.touched, id)
		if m := s.medium(id); s.stamps[m] != s.stamp {
			s.stamps[m] = s.stamp
			s.touched = append(s.touched, m)
		}
	}
	addNode := func(id client.ID) {
		for i := 0; i < nodeCount; i++ {
			if nodes[i] == id {
				return
			}
		}
		nodes[nodeCount] = id
		nodeCount++
	}
	for i, e := range edits {
		old[i] = s.x.Assignments[e.rangeID][e.slot]
		if len(s.in.Cohorts[old[i]]) > 64 || len(s.in.Cohorts[e.option]) > 64 {
			return false
		}
		addVolume(s.o[old[i]].Volume)
		addVolume(s.o[e.option].Volume)
		for _, load := range s.in.Cohorts[old[i]] {
			addVolume(load.volume)
		}
		for _, load := range s.in.Cohorts[e.option] {
			addVolume(load.volume)
		}
		addNode(s.v[s.o[old[i]].Volume].Node)
		addNode(s.v[s.o[e.option].Volume].Node)
	}
	// Keep an individual atomic trial small even for an unpinned bucket spread
	// over hundreds of disks. Other bounded neighbours can still be explored.
	if len(s.touched) > 64 || stop() {
		return false
	}
	before := s.score
	for _, v := range s.touched {
		s.score.Future -= s.volumeScore(v).Future
		s.score.Traffic -= s.trafficScore(v)
	}
	for _, node := range nodes[:nodeCount] {
		s.score.Traffic -= s.roleScore(node)
	}
	for i, e := range edits {
		s.adjust(e.rangeID, e.slot, old[i], -1)
		s.adjust(e.rangeID, e.slot, e.option, 1)
		s.x.Assignments[e.rangeID][e.slot] = e.option
	}
	valid := !s.in.LimitMoves || (s.copied.hi < s.in.CopyBudget.hi || s.copied.hi == s.in.CopyBudget.hi && s.copied.lo <= s.in.CopyBudget.lo) &&
		(s.network.hi < s.in.NetworkBudget.hi || s.network.hi == s.in.NetworkBudget.hi && s.network.lo <= s.in.NetworkBudget.lo)
	for _, e := range edits {
		placed := s.v[s.o[s.x.Assignments[e.rangeID][e.slot]].Volume].Node
		for index, id := range s.x.Assignments[e.rangeID] {
			if index&63 == 0 && stop() {
				valid = false
				break
			}
			node := s.v[s.o[id].Volume].Node
			if index != e.slot && node == placed {
				valid = false
			}
		}
		bucket := s.d[e.rangeID].Bucket
		if limit, limited := s.budgets[bucket]; limited && s.quota[bucket].over(limit) {
			valid = false
		}
	}
	for _, v := range s.touched {
		if !s.validVolume(v) {
			valid = false
		}
		s.score.Future += s.volumeScore(v).Future
		s.score.Traffic += s.trafficScore(v)
	}
	for _, node := range nodes[:nodeCount] {
		s.score.Traffic += s.roleScore(node)
	}
	if valid && !stop() && s.cost(s.score) < s.cost(before)-math.Max(1e-6, math.Abs(s.cost(before))*1e-12) {
		// Attribute a joint trial once, dividing its net improvement over its edits.
		for _, edit := range edits {
			s.gains[edit.rangeID] += (s.cost(before) - s.cost(s.score)) / float64(len(edits))
		}
		return true
	}
	for i := len(edits) - 1; i >= 0; i-- {
		e := edits[i]
		s.adjust(e.rangeID, e.slot, e.option, -1)
		s.adjust(e.rangeID, e.slot, old[i], 1)
		s.x.Assignments[e.rangeID][e.slot] = old[i]
	}
	s.score = before
	return false
}

func (s *placementImproveState) cost(score placementScore) float64 {
	return placementScoreCost(score, s.in.Weights)
}
func placementScoreCost(score placementScore, w *placementScore) float64 {
	if w == nil {
		return score.total()
	}
	return w.Move*score.Move + w.Future*score.Future + w.Traffic*score.Traffic
}
