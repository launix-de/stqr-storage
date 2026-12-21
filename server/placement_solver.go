// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"math"
	"math/bits"
	"slices"
	"sort"

	"github.com/launix-de/stqr-storage/client"
)

// Phase one supplies range requirements, not destinations. Eligibility is
// compiled once from the PG's class/mask/domain constraints. The executor must
// never select a destination outside these explicit options.
type placementDemand struct {
	Bucket client.ID
	Copies int
	Bytes  uint64
}
type placementResource struct {
	Node           client.ID
	Capacity, Free uint64
	Reserved       map[client.ID]uint64 // protected, unused backing of each bucket
}
type placementOption struct {
	PrimaryLoad     float64 // current primary count per byte of eligible node capacity
	Range, Volume   int
	Shortfall, Held uint64 // free-space goal and reclaimable bytes on this volume
	Local           bool   // locality among equally feasible empty placements
	Allocate, Move  uint64 // staying costs zero payload movement
	Quota           uint64 // final additional bucket charge; replacement staging is not growth
	Existing        bool   // prefer retaining a copy when payload movement ties
	Current         bool   // preserve the exact existing map, including unpinned cohorts
}
type placementSolution struct {
	Assignments                [][]int // option indices, one distinct node per required copy
	Order, Pending             []int
	Invalidations, Comparisons uint64
}
type placementWatch struct {
	bucket   client.ID
	options  []int // immutable ascending allocation thresholds
	cursor   int
	reserved uint64
}
type placementVolumeState struct {
	free    uint64
	watches []placementWatch
	queue   *placementQueue
}

// The iterative solver never rescans all ranges after assigning a location.
// A volume has a heap of bucket-specific invalidation thresholds. Only crossed
// thresholds notify the indexed range heap. Each option is invalidated at most
// once. With R demands and E explicit eligible options, memory is O(R+E+V), and
// scheduling is O((R+E) log(R+E)); there is no R-by-R rescoring loop.
func solvePlacement(demands []placementDemand, resources []placementResource, options []placementOption, budgets map[client.ID]uint64) placementSolution {
	result := placementSolution{Assignments: make([][]int, len(demands))}
	byRange := make([][]int, len(demands))
	nodes := make([]map[client.ID]int, len(demands))
	available := make([]int, len(demands))
	alive := make([]bool, len(options))
	done := make([]bool, len(demands))
	volumes := make([]placementVolumeState, len(resources))
	relief := make([]uint64, len(resources))
	groupIDs := make([]map[client.ID]int, len(resources))
	quotaOptions := make(map[client.ID][]int)
	quotaCursor := make(map[client.ID]int)
	quota := make(map[client.ID]uint64)
	for bucket, budget := range budgets {
		quota[bucket] = budget
	}
	budgetOf := func(bucket client.ID) uint64 {
		if n, ok := quota[bucket]; ok {
			return n
		}
		return math.MaxUint64
	}
	for i, v := range resources {
		volumes[i].free = v.Free
		groupIDs[i] = make(map[client.ID]int)
	}
	for i, o := range options {
		if o.Range < 0 || o.Range >= len(demands) || o.Volume < 0 || o.Volume >= len(resources) {
			continue
		}
		d := demands[o.Range]
		relief[o.Volume] = max(relief[o.Volume], o.Shortfall)
		v := resources[o.Volume]
		if o.Allocate > addCapacity(v.Free, v.Reserved[d.Bucket]) || o.Quota > budgetOf(d.Bucket) {
			continue
		}
		alive[i] = true
		byRange[o.Range] = append(byRange[o.Range], i)
		if nodes[o.Range] == nil {
			nodes[o.Range] = make(map[client.ID]int)
		}
		if nodes[o.Range][v.Node] == 0 {
			available[o.Range]++
		}
		nodes[o.Range][v.Node]++
		group, ok := groupIDs[o.Volume][d.Bucket]
		if !ok {
			group = len(volumes[o.Volume].watches)
			groupIDs[o.Volume][d.Bucket] = group
			volumes[o.Volume].watches = append(volumes[o.Volume].watches, placementWatch{bucket: d.Bucket, reserved: v.Reserved[d.Bucket]})
		}
		volumes[o.Volume].watches[group].options = append(volumes[o.Volume].watches[group].options, i)
		if _, limited := budgets[d.Bucket]; limited {
			quotaOptions[d.Bucket] = append(quotaOptions[d.Bucket], i)
		}
	}
	sortOptions := func(ids []int) {
		sort.Slice(ids, func(i, j int) bool { return options[ids[i]].Allocate < options[ids[j]].Allocate })
	}
	for bucket, ids := range quotaOptions {
		sort.Slice(ids, func(i, j int) bool { return options[ids[i]].Quota < options[ids[j]].Quota })
		quotaCursor[bucket] = len(ids) - 1
	}
	ranges := newPlacementQueue(len(demands), func(a, b int) bool {
		result.Comparisons++
		x, y := available[a]-demands[a].Copies, available[b]-demands[b].Copies
		if x != y {
			return x < y
		}
		if demands[a].Bytes != demands[b].Bytes {
			return demands[a].Bytes > demands[b].Bytes
		}
		return a < b
	})
	invalidate := func(id int) {
		if !alive[id] {
			return
		}
		alive[id] = false
		result.Invalidations++
		o := options[id]
		if done[o.Range] {
			return
		}
		node := resources[o.Volume].Node
		nodes[o.Range][node]--
		if nodes[o.Range][node] == 0 {
			available[o.Range]--
			ranges.fix(o.Range)
		}
	}
	trigger := func(v, g int) uint64 {
		w := &volumes[v].watches[g]
		if w.cursor < 0 {
			return 0
		}
		return subtractCapacity(options[w.options[w.cursor]].Allocate, w.reserved)
	}
	for v := range volumes {
		for g := range volumes[v].watches {
			w := &volumes[v].watches[g]
			sortOptions(w.options)
			w.cursor = len(w.options) - 1
		}
		volumes[v].queue = newPlacementQueue(len(volumes[v].watches), func(a, b int) bool { return trigger(v, a) > trigger(v, b) })
	}
	consume := func(id int) {
		o := options[id]
		bucket := demands[o.Range].Bucket
		v := &volumes[o.Volume]
		g := groupIDs[o.Volume][bucket]
		w := &v.watches[g]
		backing := min(w.reserved, o.Allocate)
		w.reserved -= backing
		v.free -= o.Allocate - backing
		v.queue.fix(g)
		for len(v.queue.items) > 0 {
			g := v.queue.items[0]
			w := &v.watches[g]
			if trigger(o.Volume, g) <= v.free {
				break
			}
			limit := addCapacity(v.free, w.reserved)
			for w.cursor >= 0 && options[w.options[w.cursor]].Allocate > limit {
				invalidate(w.options[w.cursor])
				w.cursor--
			}
			v.queue.fix(g)
		}
		if remaining, limited := quota[bucket]; limited {
			remaining -= o.Quota
			quota[bucket] = remaining
			ids := quotaOptions[bucket]
			cursor := quotaCursor[bucket]
			for cursor >= 0 && options[ids[cursor]].Quota > remaining {
				invalidate(ids[cursor])
				cursor--
			}
			quotaCursor[bucket] = cursor
		}
	}
	for len(ranges.items) > 0 {
		id := ranges.pop()
		done[id] = true
		demand := demands[id]
		plannedCopies := demand.Copies
		if plannedCopies < 1 || available[id] < plannedCopies {
			result.Pending = append(result.Pending, id)
			continue
		}
		var choices []int
		minimum := make(map[client.ID]uint64)
		for _, edge := range byRange[id] {
			if alive[edge] {
				choices = append(choices, edge)
				o := options[edge]
				node := resources[o.Volume].Node
				if n, ok := minimum[node]; !ok || o.Quota < n {
					minimum[node] = o.Quota
				}
			}
		}
		type nodeCost struct {
			node client.ID
			cost uint64
		}
		costs := make([]nodeCost, 0, len(minimum))
		var total uint64
		overflow := false
		for node, cost := range minimum {
			if cost > math.MaxUint64-total {
				overflow = true
			}
			total += cost
			costs = append(costs, nodeCost{node, cost})
		}
		if overflow {
			result.Pending = append(result.Pending, id)
			continue
		}
		sort.Slice(costs, func(i, j int) bool {
			if costs[i].cost != costs[j].cost {
				return costs[i].cost < costs[j].cost
			}
			return bytes.Compare(costs[i].node[:], costs[j].node[:]) < 0
		})
		ranks := make(map[client.ID]int, len(costs))
		f := placementCosts{make([]int, len(costs)+1), make([]uint64, len(costs)+1)}
		for rank, cost := range costs {
			ranks[cost.node] = rank
			f.change(rank, 1, cost.cost)
		}
		least, ok := f.cheapest(plannedCopies)
		if !ok || least > budgetOf(demand.Bucket) {
			result.Pending = append(result.Pending, id)
			continue
		}
		reclaim := slices.ContainsFunc(choices, func(edge int) bool {
			o := options[edge]
			return o.Held > 0 && relief[o.Volume] > 0
		})
		sort.Slice(choices, func(i, j int) bool {
			a, b := options[choices[i]], options[choices[j]]
			// A pressure target is a preference, never an exclusion. The
			// largest equally constrained ranges are considered first.
			if reclaim && (relief[a.Volume] > 0) != (relief[b.Volume] > 0) {
				return relief[a.Volume] == 0
			}
			if a.Move != b.Move {
				return a.Move < b.Move
			}
			if a.Current != b.Current {
				return a.Current
			}
			if a.Existing != b.Existing {
				return a.Existing
			}
			if a.Allocate != b.Allocate {
				return a.Allocate < b.Allocate
			}
			if relief[a.Volume] != relief[b.Volume] {
				return relief[a.Volume] < relief[b.Volume]
			}
			if a.PrimaryLoad != b.PrimaryLoad {
				return a.PrimaryLoad < b.PrimaryLoad
			}
			if a.Local != b.Local {
				return a.Local
			}
			x, y := resources[a.Volume], resources[b.Volume]
			// Among equally cheap choices prefer relative usable headroom.
			xFree, yFree := volumes[a.Volume].free, volumes[b.Volume].free
			xScore, yScore := float64(xFree)/float64(max(uint64(1), x.Capacity)), float64(yFree)/float64(max(uint64(1), y.Capacity))
			if xScore != yScore {
				return xScore > yScore
			}
			if x.Node != y.Node {
				return bytes.Compare(x.Node[:], y.Node[:]) < 0
			}
			return a.Volume < b.Volume
		})
		used := make(map[client.ID]bool, demand.Copies)
		var selected []int
		remaining := budgetOf(demand.Bucket)
		for _, edge := range choices {
			o := options[edge]
			node := resources[o.Volume].Node
			if used[node] || o.Quota > remaining {
				continue
			}
			rank := ranks[node]
			f.change(rank, -1, minimum[node])
			needed, ok := f.cheapest(plannedCopies - len(selected) - 1)
			if !ok || needed > remaining-o.Quota {
				f.change(rank, 1, minimum[node])
				continue
			}
			selected = append(selected, edge)
			used[node] = true
			remaining -= o.Quota
			if len(selected) == plannedCopies {
				break
			}
		}
		if len(selected) != plannedCopies {
			result.Pending = append(result.Pending, id)
			continue
		}
		// Do not lend future free space to staging. Reduce only the
		// outstanding relief, so smaller incumbents can stay in place.
		for _, edge := range byRange[id] {
			o := options[edge]
			if o.Held > 0 && relief[o.Volume] > 0 && !slices.Contains(selected, edge) {
				relief[o.Volume] = subtractCapacity(relief[o.Volume], o.Held)
			}
		}
		result.Assignments[id] = selected
		result.Order = append(result.Order, id)
		for _, edge := range selected {
			consume(edge)
		}
	}
	return result
}

// placementCopyCapacity is the pool capacity for equal-sized copies on distinct
// nodes. Multiple local volumes are already summed into each node. The smallest
// node can constrain a replicated pool; total/copies alone would overstate it.
func placementCopyCapacity(nodeFree []uint64, copies int) uint64 {
	if copies < 1 || len(nodeFree) < copies {
		return 0
	}
	free := append([]uint64(nil), nodeFree...)
	sort.Slice(free, func(i, j int) bool { return free[i] < free[j] })
	var sum placementAmount
	for _, n := range free {
		sum = sum.add(placementAmount{lo: n})
	}
	limit := uint64(math.MaxUint64)
	for removed := 0; removed < copies; removed++ {
		divisor := uint64(copies - removed)
		value := uint64(math.MaxUint64)
		if sum.hi < divisor {
			value, _ = bits.Div64(sum.hi, sum.lo, divisor)
		}
		limit = min(limit, value)
		sum = sum.sub(placementAmount{lo: free[len(free)-1-removed]})
	}
	return limit
}

// Exact counters retain overflow while considering an invalid candidate. Soft
// scores may use floats; hard byte limits must work above 2^53 and at MaxUint64.
type placementAmount struct{ hi, lo uint64 }

func (a placementAmount) add(b placementAmount) placementAmount {
	lo, c := bits.Add64(a.lo, b.lo, 0)
	hi, _ := bits.Add64(a.hi, b.hi, c)
	return placementAmount{hi, lo}
}
func (a placementAmount) sub(b placementAmount) placementAmount {
	lo, c := bits.Sub64(a.lo, b.lo, 0)
	hi, _ := bits.Sub64(a.hi, b.hi, c)
	return placementAmount{hi, lo}
}
func (a placementAmount) over(n uint64) bool { return a.hi != 0 || a.lo > n }
func (a placementAmount) unreserved(n uint64) placementAmount {
	if !a.over(n) {
		return placementAmount{}
	}
	return a.sub(placementAmount{lo: n})
}

func addCapacity(a, b uint64) uint64 {
	if b > math.MaxUint64-a {
		return math.MaxUint64
	}
	return a + b
}
func subtractCapacity(a, b uint64) uint64 {
	if b >= a {
		return 0
	}
	return a - b
}

// Allocate divisible guarantees across eligible volumes. Existing usage
// already backs part of each guarantee and is immovable. Only unspent space
// may be reassigned along an alternating path through overlapping masks.
func allocateBacking(edges []quotaPhysicalReservation, needs, free map[client.ID]uint64) bool {
	byBucket, byDisk := map[client.ID][]int{}, map[client.ID][]int{}
	for i, e := range edges {
		byBucket[e.Bucket] = append(byBucket[e.Bucket], i)
		byDisk[e.Volume] = append(byDisk[e.Volume], i)
	}
	assigned := make([]uint64, len(edges))
	seen := map[client.ID]bool{}
	var place func(client.ID, uint64) uint64
	place = func(b client.ID, want uint64) uint64 {
		for _, i := range byBucket[b] {
			disk := edges[i].Volume
			if seen[disk] {
				continue
			}
			seen[disk] = true
			n := min(want, free[disk])
			if n > 0 {
				free[disk] -= n
				assigned[i] += n
				return n
			}
			for _, j := range byDisk[disk] {
				if assigned[j] == 0 || edges[j].Bucket == b {
					continue
				}
				if n = place(edges[j].Bucket, min(want, assigned[j])); n != 0 {
					assigned[j] -= n
					assigned[i] += n
					return n
				}
			}
		}
		return 0
	}
	for _, e := range edges {
		for needs[e.Bucket] > 0 {
			clear(seen)
			n := place(e.Bucket, needs[e.Bucket])
			if n == 0 {
				return false
			}
			needs[e.Bucket] -= n
		}
	}
	for _, n := range needs {
		if n != 0 {
			return false
		}
	}
	for i, n := range assigned {
		edges[i].Backing += n
	}
	return true
}

// No allocation is allowed during recovery. Missing replicas are separate
// demands in the next ordinary generation, never counted as surviving data.
func solveRecoveryRow(bucket client.ID, row client.RangeEntry, state uint8, candidates []client.Location, copies int, load map[client.ID]uint64) (client.RangeEntry, error) {
	if row.OwnerEpoch == ^uint64(0) || len(row.Locations) == 0 {
		return row, errControlConflict
	}
	resources := make([]placementResource, len(candidates))
	options := make([]placementOption, len(candidates))
	for i, loc := range candidates {
		resources[i] = placementResource{Node: loc.Node}
		options[i] = placementOption{Volume: i, Current: loc == row.Locations[0], PrimaryLoad: float64(load[loc.Node])}
	}
	solution := solvePlacement([]placementDemand{{Bucket: bucket, Copies: copies}}, resources, options, nil)
	if len(solution.Assignments[0]) != copies {
		return row, fail(409, "no eligible recovery placement")
	}
	row.State = state
	row.Runtime = client.ID{}
	row.OwnerEpoch++
	row.Locations = nil
	for i, index := range solution.Assignments[0] {
		loc := candidates[options[index].Volume]
		loc.Role = uint8(min(i, 1))
		row.Locations = append(row.Locations, loc)
	}
	return row, nil
}
