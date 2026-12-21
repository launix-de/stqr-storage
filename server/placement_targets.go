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
	shape       placementShape
	description BucketDescription
	locations   []client.Location
	optional    bool
}
type placementTargetMap struct {
	membership  uint64
	targets     []placementTarget
	cursor      int
	pending     int
	improvement placementImproveResult
	optional    bool
	deferred    bool
}

func (r *rangeManager) placementShapes(group string, descriptions []BucketDescription, image *placementImage, all bool) ([]placementShape, []client.RangeEntry, map[client.ID]BucketDescription) {
	byBucket := make(map[client.ID]BucketDescription, len(descriptions))
	for _, d := range descriptions {
		if (group == "*" || group == d.Policy.PlacementGroup) && d.ID != systemBucket.String() && d.State != BucketDeleting && !d.DeletionComplete && (d.Policy.StorageStrategy != "ram" || d.DesiredPolicy != nil) {
			byBucket[client.ID(newVolumeID(d.ID))] = d
		}
	}
	var shapes []placementShape
	var current []client.RangeEntry
	// Visit only this PG's indexed bucket spans, not the global map per worker.
	buckets := make([]client.ID, 0, len(byBucket))
	for bucket := range byBucket {
		buckets = append(buckets, bucket)
	}
	sort.Slice(buckets, func(i, j int) bool { return bytes.Compare(buckets[i][:], buckets[j][:]) < 0 })
	for _, bucket := range buckets {
		span := image.bounds[bucket]
		for i := span[0]; i < span[1]; i++ {
			entry := image.entry(i)
			d := byBucket[bucket]
			if entry.State != 0 || len(entry.Locations) == 0 || !all && entry.Locations[0].Node != r.node {
				continue
			}
			goal := quotaPolicy(d)
			if (goal.StorageStrategy == "ram") != (d.Policy.StorageStrategy == "ram") || goal.Redundancy.Mode == "erasure" || entry.Runtime != (client.ID{}) && entry.Locations[0].Node == r.node && !r.ramAvailable(volume.ID(bucket), volume.ObjectID(entry.Start), entry) {
				continue
			}
			copies := r.replicaRemovalCount(goal)
			if copies < 1 {
				continue
			}
			// Temporary offline copies remain untouched. Explicit exclusion first
			// commits a smaller surviving set; that set can then be repaired here.
			if entry.Locations[0].Volume != (client.ID{}) && !r.replicaSetOnline(entry) {
				continue
			}
			shapes = append(shapes, placementShape{bucket, entry.Start, entry.PrefixBits, copies})
			current = append(current, entry)
		}
	}
	return shapes, current, byBucket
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

// An authoritative map count is known even when rate telemetry is absent.
// Only existing online/policy-valid replicas reach this helper. Unknown rate
// samples are never treated as idle destinations and cannot create new copies.
func placementPrimaryRoleTarget(image *placementImage, shapes []placementShape, current []client.RangeEntry, descriptions map[client.ID]BucketDescription) (placementTarget, bool) {
	bestRange, bestSlot := -1, -1
	var bestGap uint64
	for i, entry := range current {
		if len(entry.Locations) < 2 || len(descriptions[shapes[i].bucket].ClonePeers) > 0 {
			continue
		}
		source := image.primaries[entry.Locations[0].Node]
		for slot := 1; slot < len(entry.Locations); slot++ {
			target := image.primaries[entry.Locations[slot].Node]
			if source <= target || source-target <= 1 {
				continue
			}
			gap := source - target
			if bestRange >= 0 && (gap < bestGap || gap == bestGap &&
				(i != bestRange || bytes.Compare(entry.Locations[slot].Node[:], current[bestRange].Locations[bestSlot].Node[:]) >= 0)) {
				continue
			}
			bestRange, bestSlot, bestGap = i, slot, gap
		}
	}
	if bestRange < 0 {
		return placementTarget{}, false
	}
	locations := append([]client.Location(nil), current[bestRange].Locations...)
	locations[0], locations[bestSlot] = locations[bestSlot], locations[0]
	locations[0].Role, locations[bestSlot].Role = 0, 1
	return placementTarget{shape: shapes[bestRange], description: descriptions[shapes[bestRange].bucket], locations: locations}, true
}

func (r *rangeManager) placementRequired(d BucketDescription, entry client.RangeEntry, copies int, eligible, pressured map[client.ID]bool) bool {
	goal := quotaPolicy(d)
	valid := len(entry.Locations) == copies && r.server.replicaSetSatisfies(goal, entry.Locations)
	if len(entry.Locations) == 1 && entry.Locations[0].Volume == (client.ID{}) && d.DesiredPolicy == nil && copies == 1 {
		valid = true
	}
	for _, loc := range entry.Locations {
		if pressured[loc.Volume] || loc.Volume != (client.ID{}) && !eligible[loc.Volume] {
			valid = false
		}
	}
	if valid && len(entry.Locations) == 1 && entry.Locations[0].Volume == (client.ID{}) && entry.Locations[0].Node == r.node {
		// Unbound authority has no physical Volume field. Check exact RAM
		// aggregates for old/ineligible/draining stores as well as pressure;
		// filtering through the new policy could hide the data needing a move.
		scope := volume.AccountingRange{Bucket: newVolumeID(d.ID), Start: volume.ObjectID(entry.Start), PrefixBits: entry.PrefixBits}
		for _, store := range r.server.quotaVolumes() {
			id := client.ID(store.Identity().VolumeID)
			if eligible[id] && !pressured[id] {
				continue
			}
			totals, known, err := store.QueryAccountingRange(scope)
			if err != nil || !known || totals.Ordinary.Records != 0 || totals.Imported.Records != 0 {
				valid = false
				break
			}
		}
	}
	return !valid || d.DesiredPolicy != nil && entry.PolicyVersion != goal.Version
}

func (r *rangeManager) planTargets(group string, descriptions []BucketDescription, now time.Time, remote map[rangeMetricKey]placementMeasurement, fresh ...bool) *placementTargetMap {
	s := r.server
	image, view := s.placement.Load(), s.currentSystem.Load()
	if image == nil || view == nil {
		return nil
	}
	shapes, current, byBucket := r.placementShapes(group, descriptions, image, remote != nil)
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
	pressured := make(map[client.ID]bool)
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
		available, _ := r.destinations(d, fresh...)
		for id, needed := range r.capacityNeeds(available, goal) {
			if needed > 0 {
				pressured[id] = true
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
	required := make([]bool, len(shapes))
	anyRequired := false
	for i, shape := range shapes {
		required[i] = r.placementRequired(byBucket[shape.bucket], current[i], shape.copies, eligibleVolumes[shape.bucket], pressured)
		if current[i].Locations[0].Node != r.node && current[i].Locations[0].Volume == (client.ID{}) {
			for disk, n := range remote[rangeMetricKey{shape.bucket, shape.start, shape.bits}].retained {
				id := client.ID(disk)
				required[i] = required[i] || n > 0 && (!eligibleVolumes[shape.bucket][id] || pressured[id])
			}
		}
		anyRequired = anyRequired || required[i]
	}
	optionalReady := false
	if !anyRequired {
		// Spreading write authority among copies already present is not a
		// payload-placement optimization. Repair only a count gap >1, one
		// role at a time; ties retain the incumbent and require no scoring.
		if target, ok := placementPrimaryRoleTarget(image, shapes, current, byBucket); ok {
			result.targets = append(result.targets, target)
			return result
		}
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
	mixed := placementTargetSeed(group, result.membership, shapes, current, byBucket)
	var topology *cowTopologySnapshot
	for _, d := range byBucket {
		if len(d.ClonePeers) > 0 {
			var err error
			if topology, err = s.cowTopology(); err != nil {
				return nil
			}
			break
		}
	}
	families := groupPlacementRanges(shapes, current, required, byBucket, topology)
	shapes, current, required = shapes[:len(families)], current[:len(families)], required[:len(families)]
	demands := make([]placementDemand, len(shapes))
	var options []placementOption
	input := placementImproveInput{Work: make([]placementWorkload, len(shapes)), Horizon: 30, Cohorts: make(map[int][]placementCohort), Unbound: make([]bool, len(shapes))}
	input.PrimaryLoads = make(map[client.ID]float64)
	for node, count := range image.primaries {
		input.PrimaryLoads[node] = float64(count) * (1 << 20)
	}
	for i, shape := range shapes {
		d, entry := byBucket[shape.bucket], current[i]
		source := entry.Locations[0].Node
		goal := quotaPolicy(d)
		demands[i] = placementDemand{Bucket: shape.bucket, Copies: shape.copies, MinimumCopies: min(shape.copies, max(1, len(entry.Locations)))}
		valid := len(entry.Locations) == shape.copies && s.replicaSetSatisfies(goal, entry.Locations)
		unbound := len(entry.Locations) == 1 && entry.Locations[0].Volume == (client.ID{})
		input.Unbound[i] = unbound
		if unbound && d.DesiredPolicy == nil && shape.copies == 1 {
			valid = true
		}
		for _, loc := range entry.Locations {
			if pressured[loc.Volume] || loc.Volume != (client.ID{}) && !eligibleVolumes[shape.bucket][loc.Volume] {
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
		measurement, measured := r.familyMeasurement(families[i], entry, &input.Work[i], remote)
		if measured {
			cost, retained = measurement.cost, measurement.retained
		} else if !valid {
			continue
		}
		if unbound && valid && measured {
			for id, n := range retained {
				if n > 0 {
					if _, ok := resourceIDs[volumeKey{source, client.ID(id)}]; !ok {
						measured = false
						cost = 0
						retained = nil
						break
					}
				}
			}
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
		input.Work[i] = placementWorkload{Physical: float64(movement), Read: read, Write: write, Growth: measurement.growth, Primary: entry.Locations[0].Node, Replicated: len(entry.Locations) > 1}
		if unbound && valid {
			key := volumeKey{source, client.ID{}}
			virtual, exists := resourceIDs[key]
			if !exists {
				virtual = len(resources)
				resourceIDs[key] = virtual
				resources = append(resources, placementResource{Node: source})
				destinations = append(destinations, rangeDestination{node: source, volume: client.VolumeStats{Class: entry.Locations[0].Class}})
			}
			option := len(options)
			options = append(options, placementOption{Range: i, Volume: virtual, Existing: true, Current: true})
			input.Network = append(input.Network, 0)
			input.Held = append(input.Held, 0)
			input.Cohorts[option] = nil
			for id, n := range retained {
				if n > 0 {
					resource := resourceIDs[volumeKey{source, client.ID(id)}]
					input.Cohorts[option] = append(input.Cohorts[option], placementCohort{resource, n})
				}
			}
			sort.Slice(input.Cohorts[option], func(a, b int) bool { return input.Cohorts[option][a].volume < input.Cohorts[option][b].volume })
		}
		for _, id := range eligible[shape.bucket] {
			destination := destinations[id]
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
			if stays && pressured[destination.volume.ID] {
				continue
			}
			if valid && !measured && !stays {
				continue
			}
			// The shared index reserve is admission headroom, not copied bytes.
			allocate, move := cost, movement
			existing := stays
			if entry.Locations[0].Volume == (client.ID{}) && destination.node == source {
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
			charge := uint64(0)
			if shape.copies > len(entry.Locations) {
				charge = allocate
				if destination.node == entry.Locations[0].Node && entry.Locations[0].Volume == (client.ID{}) {
					charge = 0
				}
			}
			options = append(options, placementOption{Range: i, Volume: id, Allocate: allocate, Move: move, Quota: charge, Existing: existing, Current: stays && (shape.copies >= len(entry.Locations) || source == destination.node)})
			held := uint64(0)
			if existing {
				held = movement
				if destination.node == source {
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
	}
	solution := solvePlacement(demands, resources, options, budgets)
	// Slot zero is the primary in the transformation graph. Preserve current
	// authority in the seed whenever that copy still satisfies the new policy.
	for i, ids := range solution.Assignments {
		for slot, id := range ids {
			if resources[options[id].Volume].Node == current[i].Locations[0].Node {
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
			target := placementTarget{shape: shape, description: byBucket[shape.bucket], optional: !required[i] && seedAssignments != nil && !samePlacementAssignments(seedAssignments[i], solution.Assignments[i])}
			for _, option := range solution.Assignments[i] {
				destination := destinations[options[option].Volume]
				target.locations = append(target.locations, client.Location{Node: destination.node, Volume: destination.volume.ID, Class: destination.volume.Class, Role: 1})
			}
			if len(target.locations) != 0 {
				target.locations[0].Role = 0
			}
			for _, member := range families[i] {
				target.shape, target.description = member, byBucket[member.bucket]
				result.targets = append(result.targets, target)
			}
		}
	}
	return result
}

// Advance an already solved map without rebuilding or rescoring all ranges
// after each handoff. A catalog/membership change discards this advisory cache;
// a bound durable handoff is always resumed before consulting it.
func (r *rangeManager) nextPlacementTarget(m *placementTargetMap) (rangePlan, bool) {
	if m == nil {
		return rangePlan{}, false
	}
	m.optional = false
	view := r.server.currentSystem.Load()
	if view == nil || view.manifest.Membership.Epoch != m.membership {
		m.cursor = len(m.targets)
		return rangePlan{}, false
	}
	for m.cursor < len(m.targets) {
		target := m.targets[m.cursor]
		b, err := r.server.Bucket(volume.ID(target.shape.bucket))
		if r.server.controlBlocksPG(target.shape.bucket) {
			return rangePlan{}, false
		}
		if err != nil || b.Describe().Revision != target.description.Revision {
			m.cursor++
			continue
		}
		before, ok := r.server.routingPatch(volume.ID(target.shape.bucket), volume.ObjectID(target.shape.start))
		if !ok || len(before.Entries) != 1 {
			m.cursor++
			continue
		}
		entry := before.Entries[0]
		if entry.Start != target.shape.start || entry.PrefixBits != target.shape.bits || len(entry.Locations) == 0 || entry.Locations[0].Node != r.node || entry.State != 0 {
			m.cursor++
			continue
		}
		if entry.Locations[0].Volume != (client.ID{}) && !r.replicaSetOnline(entry) {
			m.pending++
			m.cursor++
			continue
		}
		if p, ok := r.diffPlacementTarget(target, before); ok {
			m.optional = target.optional
			return p, true
		}
		if !placementTargetSatisfied(target, entry) {
			m.pending++
		}
		m.cursor++
	}
	return rangePlan{}, false
}

func placementTargetSatisfied(target placementTarget, entry client.RangeEntry) bool {
	if len(entry.Locations) != len(target.locations) {
		return false
	}
	if len(entry.Locations) != 0 && entry.Locations[0].Node != target.locations[0].Node {
		return false
	}
	for _, wanted := range target.locations {
		found := false
		for _, loc := range entry.Locations {
			if loc.Node == wanted.Node && loc.Volume == wanted.Volume {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return target.description.DesiredPolicy == nil || entry.PolicyVersion == target.description.DesiredPolicy.Version
}

// Compile one CURRENT -> target-map difference using the existing durable
// handoff operations. New copies precede removals; role swaps never copy bytes.
func (r *rangeManager) diffPlacementTarget(target placementTarget, before client.MapPatch) (rangePlan, bool) {
	entry, d := before.Entries[0], target.description
	if placementTargetSatisfied(target, entry) {
		return rangePlan{}, false
	}
	if len(target.locations) == 0 {
		return rangePlan{}, false
	}
	goal := quotaPolicy(d)
	makePlan := func(loc client.Location, next []client.Location, add, remove, promote, relocate bool) (rangePlan, bool) {
		var cost uint64
		var err error
		if promote {
			cost, err = r.replicaAbortCost(before, entry)
		} else if !remove {
			cost, _, err = r.policyPlacementCost(before, entry, loc.Node, volume.ID(loc.Volume))
		}
		if err != nil {
			return rangePlan{}, false
		}
		if !remove {
			probe := d
			probe.Policy = goal
			available, _ := r.destinations(probe)
			fits := false
			for _, destination := range available {
				if destination.node == loc.Node && destination.volume.ID == loc.Volume && destination.free >= cost {
					fits = true
					break
				}
			}
			if !fits {
				return rangePlan{}, false
			}
		}
		if len(entry.Locations) == 1 && !add {
			p, err := planRangeMove(before, entry, loc.Node, volume.ID(loc.Volume), loc.Class, cost)
			if err != nil {
				return rangePlan{}, false
			}
			if len(target.locations) == 1 {
				p.After.Entries[0].PolicyVersion = goal.Version
			}
			return p, p.validate() == nil
		}
		after := entry
		after.OwnerEpoch++
		after.Locations = next
		if len(next) >= len(target.locations) && r.server.replicaLocationsSatisfy(goal, next) {
			after.PolicyVersion = goal.Version
		}
		p := rangePlan{Attempt: client.NewRequestID(), Before: before, After: before, Source: r.node, Target: loc.Node, Volume: volume.ID(loc.Volume), Moving: entry, Physical: cost, ReplicaAdd: add, ReplicaRemove: remove, ReplicaPromote: promote, ReplicaRelocate: relocate}
		p.After.Entries = []client.RangeEntry{after}
		return p, p.validate() == nil
	}
	// Legacy single-owner cohorts must become concrete before adding replicas.
	if entry.Locations[0].Volume == (client.ID{}) {
		return makePlan(target.locations[0], nil, false, false, false, false)
	}
	wantedNodes := make(map[client.ID]bool, len(target.locations))
	for _, loc := range target.locations {
		wantedNodes[loc.Node] = true
	}
	if !wantedNodes[entry.Locations[0].Node] {
		for i := 1; i < len(entry.Locations); i++ {
			if !wantedNodes[entry.Locations[i].Node] {
				continue
			}
			next := append([]client.Location(nil), entry.Locations...)
			next[0], next[i] = next[i], next[0]
			next[0].Role, next[i].Role = 0, 1
			return makePlan(next[0], next, false, false, true, false)
		}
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
	if d.DesiredPolicy != nil && entry.PolicyVersion != goal.Version {
		if len(entry.Locations) == 1 {
			return makePlan(entry.Locations[0], nil, false, false, false, false)
		}
		if d.Policy.PlacementGroup == "" {
			return rangePlan{}, false
		}
		after := entry
		after.OwnerEpoch++
		after.PolicyVersion = goal.Version
		p := rangePlan{Attempt: client.NewRequestID(), Before: before, After: before, Moving: entry, Source: r.node, Target: r.node, Volume: volume.ID(entry.Locations[0].Volume), PolicyOnly: true}
		p.After.Entries = []client.RangeEntry{after}
		return p, p.validate() == nil
	}
	return rangePlan{}, false
}

// Compact matching COW ranges before allocating solver options. Keep distinct
// reservation domains separate when growing a quota-backed replica set.
func groupPlacementRanges(shapes []placementShape, current []client.RangeEntry, required []bool, buckets map[client.ID]BucketDescription, topology *cowTopologySnapshot) [][]placementShape {
	type key struct {
		component [32]byte
		start     client.ObjectID
		bits      uint16
		copies    int
	}
	index := make(map[key]int)
	out := make([][]placementShape, 0, len(shapes))
	for i, x := range shapes {
		d := buckets[x.bucket]
		goal := quotaPolicy(d)
		if topology != nil && len(d.ClonePeers) > 0 && goal.Limits.Guaranteed == 0 && (goal.Limits.Unlimited || len(current[i].Locations) >= x.copies) {
			if proof, ok := topology.proofs[volume.ID(x.bucket)]; ok {
				k := key{proof, x.start, x.bits, x.copies}
				if j, ok := index[k]; ok && slices.Equal(current[j].Locations, current[i].Locations) && cowSameStorage(goal, quotaPolicy(buckets[shapes[j].bucket])) {
					out[j] = append(out[j], x)
					required[j] = required[j] || required[i]
					continue
				}
				index[k] = len(out)
			}
		}
		j := len(out)
		shapes[j], current[j], required[j] = x, current[i], required[i]
		out = append(out, shapes[j:j+1:j+1])
	}
	return out
}
