// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"encoding/binary"
	"hash/fnv"
	"slices"
	"sort"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Shapes contain requirements and bounds only. Current ownership is a separate
// input to phase two, never a destination chosen while enumerating the map.
type placementShape struct {
	bucket client.ID
	start  client.ObjectID
	bits   uint16
	copies int
}
type placementTarget struct {
	runtime     client.ID
	shape       placementShape
	description BucketDescription
	locations   []client.Location
}
type placementTargetMap struct {
	coordinator client.ID
	membership  uint64
	targets     []placementTarget
	pending     int
	improvement placementImproveResult
	deferred    bool
}

// Metadata identity, never a planner query clock, determines trial order.
func placementTargetSeed(group string, membership uint64, shapes []placementShape, current []client.RangeEntry, descriptions map[client.ID]BucketDescription) uint64 {
	h := fnv.New64a()
	h.Write([]byte(group))
	var word [8]byte
	add := func(n uint64) { binary.LittleEndian.PutUint64(word[:], n); h.Write(word[:]) }
	add(membership)
	for i, shape := range shapes {
		h.Write(shape.bucket[:])
		h.Write(shape.start[:])
		add(uint64(shape.bits))
		add(uint64(shape.copies))
		entry := current[i]
		add(entry.OwnerEpoch)
		add(entry.PolicyVersion)
		add(descriptions[shape.bucket].Revision)
		for _, loc := range entry.Locations {
			h.Write(loc.Node[:])
			h.Write(loc.Volume[:])
			add(uint64(loc.Class))
			add(uint64(loc.Role))
		}
	}
	return h.Sum64()
}

func (r *rangeManager) placementRequired(d BucketDescription, entry client.RangeEntry, copies int, eligible map[client.ID]bool, pressured map[client.ID]uint64) bool {
	goal := quotaPolicy(d)
	valid := entry.PolicyVersion == goal.Version && len(entry.Locations) == copies && r.server.replicaSetSatisfies(goal, entry.Locations)
	for _, loc := range entry.Locations {
		if !eligible[loc.Volume] || pressured[loc.Volume] > 0 {
			return true
		}
	}
	return !valid
}

// TODO(placement): planCOWComponents must normalize range boundaries across the
// entire connected component before scoring. Sum workload across members, charge
// each physical allocation once and retain each logical quota domain. Enforce
// the intersection of storage rules even when old owners or guarantees differ.
// Share both maps by reference. Incompatible policies require a planned detach.
//
// TODO(placement): Use the same capacity budget for plannedQuotaAllocations,
// physical guarantees, staging space and moves. Count outstanding grants until
// settled. Maintain logical, physical and per-range totals with KV transactions
// and checkpoints. Never derive usage by walking keys or freezing a bucket.
// An infeasible target stays pending. Keep the last valid guarantee, and reject
// first writes until a concrete placement satisfies every hard minimum.
// plannedCreateVolume must use that pin, including for standalone buckets.
//
// TODO(placement): After hard constraints, minimize movement, relieve pressure
// and use decayed load, client latency and network measurements to rank owners.
// Only add optional read copies on sustained contention. Use hysteresis for
// creation and retirement. Never publish a partial solution as a valid NEXT.

func (r *rangeManager) planTargets(image *placementImage, group string, descriptions []BucketDescription, now time.Time, remote map[rangeMetricKey]placementMeasurement, hints []rangePressure, policies *placementGroupImage, fresh ...bool) *placementTargetMap {
	s := r.server
	view := s.currentSystem.Load()
	if image == nil || view == nil {
		return nil
	}
	shapes, current, byBucket, widths := r.placementShapes(group, descriptions, image, hints, policies)
	if byBucket == nil {
		return nil
	}
	result := &placementTargetMap{membership: view.manifest.Membership.Epoch}
	if len(shapes) == 0 {
		return result
	}
	type volumeKey struct{ node, volume client.ID }
	resourceIDs := make(map[volumeKey]int)
	var resources []placementResource
	var destinations []rangeDestination
	eligible := make(map[client.ID][]int)
	eligibleVolumes := make(map[client.ID]map[client.ID]bool)
	pressured := make(map[client.ID]uint64)
	// Reuse equal policy pools across thousands of buckets. Quota backing is
	// bucket-specific and is filled independently below.
	type poolKey = capacityPolicyPool
	pools := make(map[poolKey][]int)
	poolVolumes := make(map[poolKey]map[client.ID]bool)
	buckets := make([]client.ID, 0, len(byBucket))
	for bucket := range byBucket {
		buckets = append(buckets, bucket)
	}
	sort.Slice(buckets, func(a, b int) bool { return bytes.Compare(buckets[a][:], buckets[b][:]) < 0 })
	for _, bucket := range buckets {
		d := byBucket[bucket]
		goal := quotaPolicy(d)
		key := poolKey{goal.PlacementGroup, goal.StorageStrategy, goal.PlacementMaskVersion}
		if ids, ok := pools[key]; ok {
			eligible[bucket] = ids
			eligibleVolumes[bucket] = poolVolumes[key]
			continue
		}
		d.Policy = goal
		available, _ := r.eligibleDestinations(d, policies, fresh...)
		for id, needed := range r.capacityNeeds(available, goal) {
			if needed > 0 {
				pressured[id] = max(pressured[id], needed)
			}
		}
		var ids []int
		pins := make(map[client.ID]bool, len(available))
		for _, destination := range available {
			key := volumeKey{destination.node, destination.volume.ID}
			id, exists := resourceIDs[key]
			if !exists {
				id = len(resources)
				resourceIDs[key] = id
				resources = append(resources, placementResource{Node: destination.node, Capacity: destination.capacity, Free: destination.volume.AdmissionFreePhysical, Reserved: make(map[client.ID]uint64)})
				destinations = append(destinations, destination)
			}
			ids = append(ids, id)
			pins[destination.volume.ID] = true
		}
		pools[key], eligible[bucket] = ids, ids
		poolVolumes[key], eligibleVolumes[bucket] = pins, pins
	}
	// Storage-access bytes include RAM, coordination and migration, not a
	// measured hardware bottleneck. Healthy maps are incumbents, not permission
	// to copy data. Keep the cheap mandatory/capacity checks live on every wake.
	needs := map[rangeMetricKey]rangePressure{}
	for _, h := range hints {
		for i, x := range shapes {
			if x.bucket == client.ID(h.bucket) && current[i].OwnerEpoch == h.epoch && (rangePlan{Moving: current[i]}).contains(h.object) {
				k := rangeMetricKey{x.bucket, x.start, x.bits}
				if old, ok := needs[k]; !ok || h.needed > old.needed {
					needs[k] = h
				}
				break
			}
		}
	}
	var trigger *loadTrigger
	if load, ok := r.loads.Load(group); ok && len(fresh) == 0 {
		trigger = load.(*loadTrigger)
	}
	// One read-heavy range per sustained queue event. Optional copies never
	// displace mandatory work, and must pass the same budget and node checks.
	hottest := -1
	var excess float64
	if len(hints) == 0 && len(pressured) == 0 {
		for start, width, index := 0, 0, 0; start < len(shapes); start, index = start+width, index+1 {
			width = widths[index]
			var reads, writes float64
			hot, cool, extra, valid := false, false, true, true
			for i := start; i < start+width; i++ {
				x, row := shapes[i], current[i]
				d := byBucket[x.bucket]
				goal := quotaPolicy(d)
				if row.PolicyVersion != goal.Version || d.DesiredPolicy != nil || row.Runtime != (client.ID{}) || goal.PlacementMode == "everywhere" || len(row.Locations) < x.copies || len(row.Locations) > x.copies+1 {
					valid = false
					break
				}
				extra = extra && hasReadCopy(row.Locations) && len(row.Locations) == x.copies+1
				if trigger == nil {
					continue
				}
				if trigger.bucket == x.bucket {
					cool = trigger.reasons == loadQuiet
					hot = !cool
				}
				key := rangeMetricKey{x.bucket, x.start, x.bits}
				read, write := r.rangeWorkload(key)
				if m, ok := remote[key]; ok {
					read, write = m.read, m.write
				}
				reads += read
				writes += write
			}
			if !valid {
				continue
			}
			if extra && !cool {
				for i := start; i < start+width; i++ {
					shapes[i].copies++
				}
			} else if !extra && hot && reads-writes > excess {
				hottest, excess = start, reads-writes
			}
		}
	}
	resets := map[rangeMetricKey]client.ID{}
	required := make([]bool, len(shapes))
	for i, shape := range shapes {
		_, blocked := needs[rangeMetricKey{shape.bucket, shape.start, shape.bits}]
		key := rangeMetricKey{shape.bucket, shape.start, shape.bits}
		reset := remote[key].reset
		if reset == (client.ID{}) {
			reset = r.lostRAM(shape, current[i])
		}
		if reset != (client.ID{}) {
			resets[key] = reset
		}
		required[i] = byBucket[shape.bucket].CloneDetach || reset != (client.ID{}) || blocked || r.placementRequired(byBucket[shape.bucket], current[i], shape.copies, eligibleVolumes[shape.bucket], pressured)
	}
	if hottest >= 0 && !slices.Contains(required, true) {
		offset := 0
		for _, width := range widths {
			if offset == hottest {
				for j := offset; j < offset+width; j++ {
					shapes[j].copies++
					required[j] = true
				}
				break
			}
			offset += width
		}
	}
	mixed := placementTargetSeed(group, result.membership, shapes, current, byBucket)
	families := planCOWComponents(shapes, current, required, widths)
	shapes, current, required = shapes[:len(families)], current[:len(families)], required[:len(families)]
	anyRequired := slices.Contains(required, true)
	optionalReady := false
	if !anyRequired {
		// Rest, missing telemetry and the proposal cadence gate before building
		// the measurement/solver graph, not merely before its final optimizer.
		_, _, _, known := r.placementBackgroundForecastKnown(destinations)
		if !known {
			r.resetOptionalObservation(group)
			return result
		}
		optionalReady = r.proposeOptionalBalance(group, now, view.manifest.Membership.Epoch)
		if !optionalReady {
			return result
		}
	}
	// A node's total bucket usage is an upper bound on usage on any one of
	// its volumes. Subtracting that bound is conservative for remote backing;
	// it never lends another bucket's guarantee to this one.
	type usageKey struct{ node, bucket client.ID }
	usage := make(map[usageKey]uint64)
	catalog, releaseCatalog := r.pinPGCatalog()
	defer releaseCatalog()
	if catalog != nil && len(fresh) == 0 {
		for _, snapshot := range catalog.snapshots {
			for _, b := range snapshot.Buckets {
				usage[usageKey{snapshot.Node, b.ID}] = b.AttributedPhysical
			}
		}
	} else {
		local := s.CollectStats(client.StatsFilter{})
		for _, b := range local.Buckets {
			usage[usageKey{local.Node, b.ID}] = b.AttributedPhysical
		}
		s.peerStatsMu.RLock()
		for _, peer := range s.peerStats {
			if peer.online && peer.snapshot != nil {
				for _, b := range peer.snapshot.Buckets {
					usage[usageKey{peer.snapshot.Node, b.ID}] = b.AttributedPhysical
				}
			}
		}
		s.peerStatsMu.RUnlock()
	}
	for _, reserve := range view.manifest.QuotaReserves {
		id, ok := resourceIDs[volumeKey{reserve.Node, reserve.Volume}]
		used, known := usage[usageKey{reserve.Node, reserve.Bucket}]
		if !ok || !known {
			continue
		}
		remaining := subtractCapacity(reserve.Backing, used)
		if reserve.Node == r.node {
			if snapshot := s.quotaUsage.Load(); snapshot != nil {
				remaining = subtractCapacity(reserve.Backing, storagePhysical(snapshot.all[volume.ID(reserve.Volume)], volume.ID(reserve.Bucket)))
			}
		}
		resources[id].Reserved[reserve.Bucket] = min(remaining, destinations[id].volume.GuaranteedRemainingPhysical)
	}
	budgets := make(map[client.ID]uint64)
	totalUsage := make(map[client.ID]uint64)
	for key, n := range usage {
		totalUsage[key.bucket] = addCapacity(totalUsage[key.bucket], n)
	}
	for bucket, d := range byBucket {
		goal := quotaPolicy(d)
		if goal.Limits.Accounting != "physical" || goal.Limits.Unlimited {
			continue
		}
		budgets[bucket] = subtractCapacity(goal.Limits.Absolute, totalUsage[bucket])
	}
	demands := make([]placementDemand, len(shapes))
	var options []placementOption
	input := placementImproveInput{Work: make([]placementWorkload, len(shapes)), Horizon: 30, Cohorts: make(map[int][]placementCohort), Unbound: make([]bool, len(shapes))}
	input.PrimaryLoads = make(map[client.ID]float64)
	for node, count := range image.primaries {
		input.PrimaryLoads[node] = float64(count) * (1 << 20)
	}
	for i, shape := range shapes {
		d, entry := byBucket[shape.bucket], current[i]
		var source client.ID
		if len(entry.Locations) > 0 {
			source = entry.Locations[0].Node
		}
		goal := quotaPolicy(d)
		demands[i] = placementDemand{Bucket: shape.bucket, Copies: shape.copies}
		valid := entry.PolicyVersion == goal.Version && len(entry.Locations) == shape.copies && s.replicaSetSatisfies(goal, entry.Locations)
		unbound := len(entry.Locations) == 1 && entry.Locations[0].Volume == (client.ID{})
		input.Unbound[i] = unbound
		for _, loc := range entry.Locations {
			if pressured[loc.Volume] > 0 || loc.Volume != (client.ID{}) && !eligibleVolumes[shape.bucket][loc.Volume] {
				valid = false
			}
		}
		// The mandatory preflight also covers pressured physical members of
		// an unbound cohort, which has no concrete Volume field in the map.
		if required[i] {
			valid = false
		}
		// All scoring is based on maintained RAM accounting. Invalid placements
		// and desired policies do not turn an optimization tick into inventory.
		var cost uint64
		var soleSource volume.ID
		var retained map[volume.ID]uint64
		measurement, measured := r.familyMeasurement(families[i], image, &input.Work[i], remote)
		if measured {
			cost, retained = measurement.cost, measurement.retained
		} else if !valid {
			continue
		}
		if !valid && unbound && len(retained) == 1 {
			for id := range retained {
				soleSource = id
			}
		}
		demands[i].Bytes = cost
		var movement uint64
		for _, n := range retained {
			movement = addCapacity(movement, n)
		}
		read, write := input.Work[i].Read, input.Work[i].Write
		if len(entry.Locations) > 1 {
			// Remove the other family members from CURRENT before charging their
			// shared NEXT primary. The optimizer subtracts the first member itself.
			for _, other := range families[i][1:] {
				row, ok := image.lookup(other.bucket, other.start)
				if !ok || len(row.Locations) == 0 {
					continue
				}
				input.PrimaryLoads[row.Locations[0].Node] -= 1 << 20
			}
		}
		input.Work[i] = placementWorkload{Members: len(families[i]), Physical: float64(movement), Read: read, Write: write, Growth: measurement.growth, Primary: source, Replicated: len(entry.Locations) > 1}
		var headroom uint64
		blocked := map[client.ID]bool{}
		for _, member := range families[i] {
			if h, ok := needs[rangeMetricKey{member.bucket, member.start, member.bits}]; ok {
				blocked[client.ID(h.failed)] = true
				headroom = max(headroom, h.needed)
			}
		}
		capacity := map[client.ID]uint64{}
		first := len(options)
		for _, id := range eligible[shape.bucket] {
			destination := destinations[id]
			if len(entry.Locations) == 0 && destination.free == 0 {
				continue
			}
			if slices.ContainsFunc(families[i], func(member placementShape) bool { return !eligibleVolumes[member.bucket][destination.volume.ID] }) {
				continue
			}
			stays := false
			if soleSource != (volume.ID{}) && destination.node == source && destination.volume.ID == client.ID(soleSource) {
				stays = true
			}
			for _, loc := range entry.Locations {
				if loc.Node == destination.node && loc.Volume == destination.volume.ID {
					stays = true
					break
				}
			}
			if blocked[destination.volume.ID] || stays && pressured[destination.volume.ID] > 0 {
				continue
			}
			if valid && !measured && !stays {
				continue
			}
			// The shared index reserve is admission headroom, not copied bytes.
			allocate, move := cost, movement
			existing := stays
			if unbound && destination.node == source {
				if saved, present := retained[volume.ID(destination.volume.ID)]; present {
					existing = true
					move = subtractCapacity(movement, saved)
					allocate = subtractCapacity(cost, saved)
					if move == 0 {
						allocate = 0
					}
				}
			}
			if stays {
				allocate, move = 0, 0
			}
			allocate = addCapacity(allocate, headroom)
			charge := uint64(0)
			if shape.copies > len(entry.Locations) {
				charge = allocate
				if unbound && destination.node == source {
					charge = 0
				}
			}
			capacity[destination.node] = addCapacity(capacity[destination.node], destination.capacity)
			options = append(options, placementOption{Range: i, Volume: id, Shortfall: pressured[destination.volume.ID], Allocate: allocate, Move: move, Quota: charge, Existing: existing, Current: stays && (shape.copies >= len(entry.Locations) || source == destination.node)})
			held := uint64(0)
			if existing {
				held = movement
				if destination.node == source && unbound {
					if n, ok := retained[volume.ID(destination.volume.ID)]; ok {
						held = n
					}
				}
			}
			input.Held = append(input.Held, held)
			network := uint64(0)
			if destination.node != source {
				network = move
			}
			input.Network = append(input.Network, network)
		}
		for j := first; j < len(options); j++ {
			node := resources[options[j].Volume].Node
			options[j].PrimaryLoad = float64(image.primaries[node]) / float64(max(1, capacity[node]))
		}
	}
	solution := solvePlacement(demands, resources, options, budgets)
	// Slot zero is the primary in the transformation graph. Preserve current
	// authority in the seed whenever that copy still satisfies the new policy.
	for i, ids := range solution.Assignments {
		for slot, id := range ids {
			if len(current[i].Locations) > 0 && resources[options[id].Volume].Node == current[i].Locations[0].Node {
				ids[0], ids[slot] = ids[slot], ids[0]
				break
			}
		}
	}
	var known bool
	input.BackgroundRead, input.BackgroundWrite, input.BackgroundGrowth, known = r.placementBackgroundForecastKnown(destinations)
	if !known || anyRequired {
		r.resetOptionalObservation(group)
	}
	// Required work may be ranked only within the solver's exact copy budget.
	// Optional optimization waits until mandatory repair has completed.
	if anyRequired {
		input.Movable = make([]bool, len(shapes))
		input.LimitMoves = true
		for i, ids := range solution.Assignments {
			target := placementTarget{}
			for _, option := range ids {
				destination := destinations[options[option].Volume]
				target.locations = append(target.locations, client.Location{Node: destination.node, Volume: destination.volume.ID})
				input.CopyBudget = input.CopyBudget.add(placementAmount{lo: options[option].Move})
				input.NetworkBudget = input.NetworkBudget.add(placementAmount{lo: input.Network[option]})
			}
			input.Movable[i] = required[i] || !placementTargetSatisfied(target, current[i])
		}
		if known {
			budget := placementImproveBudget
			if s.ioPriority.users.Load() > 0 {
				budget = 5 * time.Millisecond
			}
			result.improvement = improvePlacement(s.ctx, demands, resources, options, budgets, &solution, input, budget, mixed)
		}
	}
	// Keep a complete valid solver seed. Rejecting a soft candidate must restore
	// the WHOLE assignment, not mix rows from two different reservation solutions.
	var seedAssignments [][]int
	if optionalReady && known {
		seedAssignments = copyPlacementAssignments(solution.Assignments)
		budget := placementImproveBudget
		if s.ioPriority.users.Load() > 0 {
			budget = 5 * time.Millisecond
		}
		result.improvement = improvePlacement(s.ctx, demands, resources, options, budgets, &solution, input, budget, mixed)
		direction := placementBalanceChange(seedAssignments, solution.Assignments, options, destinations)
		if !r.acceptOptionalBalance(group, now, direction, result.improvement, input.Weights) {
			solution.Assignments = seedAssignments
			result.deferred = result.improvement.Accepted > 0
		}
	}
	result.pending = len(solution.Pending)
	for _, mandatory := range []bool{true, false} {
		for _, i := range solution.Order {
			if required[i] != mandatory {
				continue
			}
			shape := shapes[i]
			target := placementTarget{shape: shape, description: byBucket[shape.bucket]}
			for _, option := range solution.Assignments[i] {
				destination := destinations[options[option].Volume]
				target.locations = append(target.locations, client.Location{Node: destination.node, Volume: destination.volume.ID, Class: destination.volume.Class, Role: 1})
			}
			if len(target.locations) != 0 {
				target.locations[0].Role = 0
				minimum := 0
				for _, member := range families[i] {
					minimum = max(minimum, requiredReplicas(quotaPolicy(byBucket[member.bucket]), view.manifest.Membership, policies))
				}
				if len(target.locations) > minimum {
					// Keep every mandatory copy in place on an optional addition.
					for slot, old := range requiredLocations(current[i].Locations) {
						if slot >= minimum {
							break
						}
						for j, loc := range target.locations {
							if loc.Node == old.Node && loc.Volume == old.Volume {
								target.locations[slot], target.locations[j] = target.locations[j], target.locations[slot]
								break
							}
						}
					}
					for j := range target.locations {
						target.locations[j].Role = uint8(min(j, 1))
					}
					target.locations[len(target.locations)-1].Flags |= readCopy
				}
			}
			for _, member := range families[i] {
				target.shape, target.description = member, byBucket[member.bucket]
				if len(target.locations) > 0 && target.locations[0].Class == uint8(volume.RAM) {
					old, known := image.lookup(member.bucket, member.start)
					if known {
						target.runtime = old.Runtime
						if era := resets[rangeMetricKey{member.bucket, member.start, member.bits}]; era != (client.ID{}) {
							if !placementTargetSatisfied(target, old) {
								return nil
							}
							target.runtime = era
						}
					} else {
						target.runtime = ramIdentity(destinations[options[solution.Assignments[i][0]].Volume].boot, member.bucket)
					}
				}
				result.targets = append(result.targets, target)
			}
		}
	}
	return result
}

func placementTargetSatisfied(target placementTarget, entry client.RangeEntry) bool {
	if hasReadCopy(entry.Locations) {
		if !hasReadCopy(target.locations) || entry.Locations[len(entry.Locations)-1] != target.locations[len(target.locations)-1] {
			return false
		}
	} else if hasReadCopy(target.locations) {
		return false
	}
	return len(entry.Locations) > 0 && len(target.locations) > 0 && entry.Locations[0].Node == target.locations[0].Node && sameStorageCopies(entry.Locations, target.locations)
}

// TODO(rebuild): Dispatch independent diffs in parallel under one generation.
// validatePublishedMove must match the exact published range and owner pair.
// executePlacementDiff handles replica additions, removals, role changes,
// class changes, drain, recovery and COW detach. Add durable copies before
// retiring old ones. Maintain ALL acknowledgements for the active write set.
// Recover uncertain decisions before retry. Retire only receipts transferred
// with their key. Release a device only after proving all references gone.
//
// TODO(rebuild): Use the same per-key handoff for background and urgent work.
// GET tries NEW, OLD and finally NEW only on explicit migration evidence.
// guardMutationHandoff prioritizes the key on OLD before consuming input.
// Preserve preimages, logical generation and retry evidence, checkpoint NEW,
// journal the one-way release and invalidate subscriptions before redirect.
// DELETE removes on OLD and NEW without copying payload. Serialize against
// in-flight imports to prevent resurrection. No lock spans client requests.
// Keep redirects temporary. On timeout retry the same request ID, including
// across restart. Test concurrent APPEND, CAS, DELETE and lost replies.
//
// TODO(rebuild): Clone by publishing a fresh target, both edges with the same
// cluster generation and shared map in a single catalog commit. Use maintained
// counters for emptiness and quota admission. Preserve the existing grant checks.
// Resolve COW locally and durably retain older preimages only for dependent
// peers. Represent deletion of inherited values explicitly within the link.
// Move a whole component's key together. Detach must preserve predecessor and
// successor reads across generations until the last dependency is discharged.

// Compile one CURRENT -> target-map difference using the existing durable
// handoff operations. New copies precede removals; role swaps never copy bytes.
func (r *rangeManager) diffPlacementTarget(target placementTarget, before client.MapPatch) (rangePlan, bool) {
	p, ok := publishedStep(target, before)
	if ok && p.ReplicaRemove {
		r.server.peerStatsMu.RLock()
		peer := r.server.peerStats[p.Target]
		online := peer != nil && peer.online
		r.server.peerStatsMu.RUnlock()
		return p, online
	}
	if !ok {
		return p, false
	}
	var err error
	if p.ReplicaPromote {
		p.Physical, err = r.replicaAbortCost(before, p.Moving)
	} else {
		p.Physical, _, err = r.policyPlacementCost(before, p.Moving, p.Target, p.Volume)
	}
	return p, err == nil && p.validate() == nil
}

// Only the source computes the reservation. Peers verify the same step
// against the published pair without consulting their local load estimates.
func publishedStep(target placementTarget, before client.MapPatch) (rangePlan, bool) {
	entry, d := before.Entries[0], target.description
	if placementTargetSatisfied(target, entry) {
		return rangePlan{}, false
	}
	if len(target.locations) == 0 {
		return rangePlan{}, false
	}
	goal := quotaPolicy(d)
	makePlan := func(loc client.Location, next []client.Location, add, remove, promote, relocate bool) (rangePlan, bool) {
		if len(entry.Locations) == 1 && !add {
			moving := entry
			moving.Start, moving.PrefixBits = target.shape.start, target.shape.bits
			p, err := planRangeMove(before, moving, loc.Node, volume.ID(loc.Volume), loc.Class, 0)
			if err != nil {
				return rangePlan{}, false
			}
			if len(target.locations) == 1 {
				for i, row := range p.After.Entries {
					if row.Start == moving.Start {
						p.After.Entries[i].PolicyVersion = goal.Version
					}
				}
			}
			return p, p.validate() == nil
		}
		after := entry
		after.OwnerEpoch++
		after.Locations = next
		if placementTargetSatisfied(target, after) {
			after.PolicyVersion = goal.Version
		}
		p := rangePlan{Attempt: client.NewRequestID(), Before: before, After: before, Source: entry.Locations[0].Node, Target: loc.Node, Volume: volume.ID(loc.Volume), Moving: entry, ReplicaAdd: add, ReplicaRemove: remove, ReplicaPromote: promote, ReplicaRelocate: relocate}
		p.After.Entries = []client.RangeEntry{after}
		return p, p.validate() == nil
	}
	// Even on the same disk a stale read snapshot cannot be promoted in place.
	if hasReadCopy(entry.Locations) {
		last := entry.Locations[len(entry.Locations)-1]
		if !hasReadCopy(target.locations) || target.locations[len(target.locations)-1] != last {
			return makePlan(last, requiredLocations(entry.Locations), false, true, false, false)
		}
	}
	// Legacy single-owner cohorts must become concrete before adding replicas.
	if entry.Locations[0].Volume == (client.ID{}) {
		return makePlan(target.locations[0], nil, false, false, false, false)
	}
	wantedNodes := make(map[client.ID]bool, len(target.locations))
	for _, loc := range target.locations {
		wantedNodes[loc.Node] = true
	}
	for _, wanted := range target.locations {
		found := -1
		for i, loc := range entry.Locations {
			if loc.Node == wanted.Node {
				found = i
				break
			}
		}
		if found >= 0 && entry.Locations[found].Volume == wanted.Volume {
			continue
		}
		if len(entry.Locations) == 1 && target.shape.copies == 1 {
			return makePlan(wanted, nil, false, false, false, false)
		}
		next := append([]client.Location(nil), entry.Locations...)
		wanted.Role = 1
		if found >= 0 {
			wanted.Role = next[found].Role
			next[found] = wanted
		} else {
			next = append(next, wanted)
		}
		return makePlan(wanted, next, found < 0, false, false, found >= 0)
	}
	for i := 1; i < len(entry.Locations); i++ {
		if wantedNodes[entry.Locations[i].Node] {
			continue
		}
		next := append([]client.Location(nil), entry.Locations[:i]...)
		next = append(next, entry.Locations[i+1:]...)
		return makePlan(entry.Locations[i], next, false, true, false, false)
	}
	if target.locations[0].Node != entry.Locations[0].Node {
		for i := 1; i < len(entry.Locations); i++ {
			if entry.Locations[i].Node != target.locations[0].Node {
				continue
			}
			next := append([]client.Location(nil), entry.Locations...)
			next[0], next[i] = next[i], next[0]
			next[0].Role, next[i].Role = 0, 1
			return makePlan(next[0], next, false, false, true, false)
		}
	}

	return rangePlan{}, false
}

// Role order may differ even though every physical replica is already present.
// Compare only placement, without assigning extra copies to a COW family.
func sameStorageCopies(a, b []client.Location) bool {
	if len(a) != len(b) {
		return false
	}
	if slices.Equal(a, b) {
		return true
	}
	// Location metadata can change without a payload move. Replicas have
	// distinct node IDs, including during a partial generation.
	if len(a) == 1 {
		return a[0].Node == b[0].Node && a[0].Volume == b[0].Volume
	}
	copies := make(map[client.ID]client.ID, len(a))
	for _, loc := range a {
		if loc.Role > 1 {
			return false
		}
		copies[loc.Node] = loc.Volume
	}
	for _, loc := range b {
		if disk, ok := copies[loc.Node]; !ok || disk != loc.Volume || loc.Role > 1 {
			return false
		}
		delete(copies, loc.Node)
	}
	return true
}
