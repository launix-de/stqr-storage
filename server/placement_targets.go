// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"encoding/binary"
	"hash/fnv"
	"math"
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
	pressure    map[pressureKey]*rangePressure
	coordinator client.ID
	membership  uint64
	targets     []placementTarget
	pending     int
	seconds     float64
	partial     bool
	refine      bool // metadata-only generation, identical authority on both children
	improvement placementImproveResult
	optional    bool
	direction   placementBalanceDirection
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
	if copies == 1 && len(entry.Locations) == 1 && entry.Locations[0].Volume == (client.ID{}) {
		origin := r.server.currentSystem.Load().recoveryOrigin(client.ID(newVolumeID(d.ID)), entry)
		if origin == nil || origin.WriteVolume == nil || !eligible[*origin.WriteVolume] || entry.PolicyVersion != goal.Version {
			return true
		}
		return slices.ContainsFunc(origin.Volumes, func(id client.ID) bool { return !eligible[id] || pressured[id] > 0 })
	}
	for _, loc := range entry.Locations {
		if !eligible[loc.Volume] || pressured[loc.Volume] > 0 {
			return true
		}
	}
	return !valid
}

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
	needs := map[rangeMetricKey][]rangePressure{}
	for _, h := range hints {
		id := client.ID(h.bucket)
		for i, x := range shapes {
			if x.bucket == id && current[i].OwnerEpoch == h.epoch && (rangePlan{Moving: current[i]}).contains(h.object) {
				k := rangeMetricKey{id, x.start, x.bits}
				needs[k] = append(needs[k], h)
				break
			}
		}
	}
	load := func(x placementShape) uint8 { return remote[rangeMetricKey{x.bucket, x.start, x.bits}].load }
	// Only a quiet observation retires a healthy disposable snapshot.
	// Retaining one does not turn it into a mandatory authority.
	for i, x := range shapes {
		if hasReadCopy(current[i].Locations) && len(current[i].Locations) == x.copies+1 &&
			load(x) != loadQuiet &&
			len(needs) == 0 && len(pressured) == 0 && byBucket[x.bucket].DesiredPolicy == nil {
			shapes[i].copies++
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
	mixed := placementTargetSeed(group, result.membership, shapes, current, byBucket)
	families := planCOWComponents(shapes, current, required, widths)
	shapes, current, required = shapes[:len(families)], current[:len(families)], required[:len(families)]
	anyRequired := slices.Contains(required, true)
	optionalReady := false
	// A wakeup is not an input. Inspect every measured hotspot, including
	// those on peers that did not request this generation.
	totals := map[client.ID]float64{}
	readHot := make([]bool, len(shapes))
	for _, x := range shapes {
		totals[x.bucket] += remote[rangeMetricKey{x.bucket, x.start, x.bits}].read
	}
	for i, x := range shapes {
		m := remote[rangeMetricKey{x.bucket, x.start, x.bits}]
		_, _, ok := loadCandidates(m.load, x, current[i])
		readHot[i] = ok && x.copies == 1 && len(fresh) == 0 && !required[i] && len(families[i]) == 1 && byBucket[x.bucket].DesiredPolicy == nil && m.read > m.write && (x.bits == 0 || m.read-m.write > math.Ldexp(totals[x.bucket], -int(x.bits)))
	}
	if !anyRequired && !slices.Contains(readHot, true) {
		_, _, _, known := r.placementBackgroundForecastKnown(destinations)
		if !known {
			return result
		}
		optionalReady = len(fresh) == 0
		if len(fresh) == 0 {
			for i, x := range shapes {
				if len(eligible[x.bucket]) < 2 || slices.ContainsFunc(families[i], func(member placementShape) bool { return byBucket[member.bucket].DesiredPolicy != nil }) {
					continue
				}
				a, b := r.writeHalves(families[i], current[i], image, remote)
				if a == nil {
					continue
				}
				left, right, _ := client.SplitRange(current[i])
				shapes[i], current[i], families[i] = a[0], left, a
				shapes = append(shapes, b[0])
				current = append(current, right)
				families = append(families, b)
				required = append(required, false)
				break
			}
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
	var splitRelief map[int]uint64
	input := placementImproveInput{Work: make([]placementWorkload, len(shapes)), Horizon: 30, Cohorts: make(map[int][]placementCohort), Unbound: make([]bool, len(shapes))}
	input.Media = placementMedia(r.node, destinations)
	medium := make(map[client.ID]client.ID, len(destinations))
	for i, d := range destinations {
		medium[d.volume.ID] = destinations[input.Media[i]].volume.ID
	}
	charge := func(j *placementJob, from client.Location, to rangeDestination) {
		j.resources = append(j.resources, medium[from.Volume], medium[to.volume.ID])
		if from.Node != to.node {
			j.resources = append(j.resources, from.Node, to.node)
		}
	}
	// A fresh COW link publishes the existing family map. Changing even
	// the primary role would require a separate handoff before publication.
	attaching := make([]bool, len(families))
	rates := r.transferRates(now)
	input.Bandwidth = make([]float64, len(destinations))
	for i, d := range destinations {
		speed := rates[d.volume.ID]
		j := input.Media[i]
		input.Bandwidth[j] = max(input.Bandwidth[j], (serviceRate(speed.read)+serviceRate(speed.write))/(2*initialRate))
	}
	input.PrimaryLoads = make(map[client.ID]float64)
	for node, count := range image.primaries {
		input.PrimaryLoads[node] = float64(count) * (1 << 20)
	}
	for i, shape := range shapes {
		d, entry := byBucket[shape.bucket], current[i]
		attaching[i] = len(fresh) > 0 && len(families[i]) > 1 && len(entry.Locations) > 0 && slices.ContainsFunc(families[i], func(member placementShape) bool {
			_, exists := image.bounds[member.bucket]
			return !exists
		})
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
		input.Work[i] = placementWorkload{Near: measurement.near, LocalRate: measurement.localRate, Members: len(families[i]), Physical: float64(movement), Read: read, Write: write, Growth: measurement.growth, Primary: source, Replicated: len(entry.Locations) > 1}
		var headroom uint64
		canIsolate := false
		blocked := map[client.ID]bool{}
		for _, member := range families[i] {
			for _, h := range needs[rangeMetricKey{member.bucket, member.start, member.bits}] {
				blocked[client.ID(h.failed)] = true
				headroom = max(headroom, h.needed)
				canIsolate = canIsolate || h.records > 1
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
			// A snapshot can stay a snapshot, but it is never a free primary.
			locations := entry.Locations
			if hasReadCopy(locations) && shape.copies <= len(locations)-1 {
				locations = requiredLocations(locations)
			}
			for _, loc := range locations {
				if loc.Node == destination.node && loc.Volume == destination.volume.ID {
					stays = true
					break
				}
			}
			if blocked[destination.volume.ID] {
				continue
			}
			if !stays && (attaching[i] || valid && (!measured || hasReadCopy(entry.Locations))) {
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
			// A child could fit even when the data plus write headroom
			// make this entire parent infeasible. Keep this option for
			// pending ranges only, without rescanning the candidate list.
			if canIsolate && headroom > 0 && move > 0 && shape.bits < 256 && !unbound && len(fresh) == 0 {
				free := resources[id].Free
				if headroom <= free && free < allocate {
					if splitRelief == nil {
						splitRelief = make(map[int]uint64)
					}
					splitRelief[i] = headroom
				}
			}
			charge := uint64(0)
			if shape.copies > len(entry.Locations) {
				charge = allocate
				if unbound && destination.node == source {
					charge = 0
				}
			}
			capacity[destination.node] = addCapacity(capacity[destination.node], destination.capacity)
			options = append(options, placementOption{Local: measurement.near == destination.node, Range: i, Volume: id, Shortfall: pressured[destination.volume.ID], Allocate: allocate, Move: move, Quota: charge, Existing: existing, Current: stays && (shape.copies >= len(entry.Locations) || source == destination.node)})
			held := uint64(0)
			if existing {
				held = movement
				if destination.node == source && unbound {
					if n, ok := retained[volume.ID(destination.volume.ID)]; ok {
						held = n
					}
				}
			}
			options[len(options)-1].Held = held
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
		if attaching[i] {
			// Retain follower order too. The solver already checked eligibility,
			// capacity and replica constraints for these exact volumes.
			for slot, old := range current[i].Locations {
				for j, id := range ids {
					dest := destinations[options[id].Volume]
					if dest.node == old.Node && dest.volume.ID == old.Volume && slot < len(ids) {
						ids[slot], ids[j] = ids[j], ids[slot]
						break
					}
				}
			}
			continue
		}
		for slot, id := range ids {
			if len(current[i].Locations) > 0 && resources[options[id].Volume].Node == current[i].Locations[0].Node {
				ids[0], ids[slot] = ids[slot], ids[0]
				break
			}
		}
	}
	var known bool
	input.BackgroundRead, input.BackgroundWrite, input.BackgroundGrowth, known = r.placementBackgroundForecastKnown(destinations)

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
			input.Movable[i] = !attaching[i] && (required[i] || !placementTargetSatisfied(target, current[i]))
		}
		if known {
			result.improvement = improvePlacement(s.ctx, demands, resources, options, budgets, &solution, input, placementImproveBudget, mixed)
		}
	}
	// Keep a complete valid solver seed. Rejecting a soft candidate must restore
	// the WHOLE assignment, not mix rows from two different reservation solutions.
	var seedAssignments [][]int
	if optionalReady && known {
		input.Movable = make([]bool, len(shapes))
		for i, row := range current {
			input.Movable[i] = !hasReadCopy(row.Locations)
		}
		seedAssignments = copyPlacementAssignments(solution.Assignments)
		result.improvement = improvePlacement(s.ctx, demands, resources, options, budgets, &solution, input, placementImproveBudget, mixed)
		result.optional = true
		result.direction = placementBalanceChange(seedAssignments, solution.Assignments, options, destinations)
	}
	if s.ctx.Err() != nil {
		return nil
	}
	// Charge all hard assignments first. Optional copies can spend only
	// remaining shared headroom and the bucket's remaining physical quota.
	readJobs := map[int]placementJob{}
	if slices.Contains(readHot, true) {
		for _, ids := range solution.Assignments {
			for _, id := range ids {
				o := options[id]
				bucket := shapes[o.Range].bucket
				resources[o.Volume].Free = subtractCapacity(resources[o.Volume].Free, o.Allocate)
				if n, ok := budgets[bucket]; ok {
					budgets[bucket] = subtractCapacity(n, o.Quota)
				}
			}
		}
		choices := map[int]int{}
		for id, o := range options {
			i := o.Range
			if !readHot[i] || len(solution.Assignments[i]) != 1 || !options[solution.Assignments[i][0]].Current {
				continue
			}
			x, row := shapes[i], current[i]
			from := row.Locations[0]
			to := destinations[o.Volume]
			if from.Node == to.node || pressured[to.volume.ID] > 0 {
				continue
			}
			res := resources[o.Volume]
			if n, ok := budgets[x.bucket]; ok {
				res.Free = min(res.Free, n)
			}
			seconds := rates[from.Volume].seconds(o.Move, rates[to.volume.ID], true)
			gain, split := readBenefit(x, row, remote, res, o.Move, seconds)
			j := placementJob{index: i, seconds: seconds, benefit: gain, split: split}
			charge(&j, from, to)
			if best, ok := readJobs[i]; gain > 0 && (!ok || j.density() > best.density()) {
				readJobs[i] = j
				choices[i] = id
			}
		}
		for i := range shapes {
			if id, ok := choices[i]; ok {
				solution.Assignments[i] = append(solution.Assignments[i], id)
			}
		}
	}
	result.pending = len(solution.Pending)
	jobs := make([]placementJob, 0, len(solution.Order))
	for _, i := range solution.Pending {
		if relief := splitRelief[i]; relief > 0 {
			jobs = append(jobs, placementJob{index: i, benefit: float64(relief), split: true})
		}
	}
	for _, i := range solution.Order {
		shape, row := shapes[i], current[i]
		ids := solution.Assignments[i]
		if len(ids) == 0 {
			continue
		}
		if old, ok := image.lookup(shape.bucket, shape.start); ok && old.PrefixBits < shape.bits {
			if len(ids) != len(old.Locations) || !slices.ContainsFunc(ids, func(id int) bool { return !options[id].Current }) {
				continue
			}
			// Publish only new bounds. All roles and physical locations
			// stay unchanged until a later generation moves the children.
			for j := range families[i] {
				families[i][j].bits--
				families[i][j].start = old.Start
			}
			return result.refineFamily(families[i], image, byBucket)
		}
		if j, ok := readJobs[i]; ok {
			jobs = append(jobs, j)
			continue
		}
		job := placementJob{index: i}
		if len(row.Locations) > 0 {
			from := row.Locations[0]
			blocked := false
			var stalled uint64
			for _, member := range families[i] {
				k := rangeMetricKey{member.bucket, member.start, member.bits}
				old, _ := image.lookup(member.bucket, member.start)
				d := byBucket[member.bucket]
				job.mandatory = job.mandatory || d.CloneDetach || resets[k] != (client.ID{}) || r.placementRequired(d, old, shape.copies, eligibleVolumes[member.bucket], nil)
				for _, h := range needs[k] {
					blocked = blocked || h.records > 1 && h.needed > 0
					stalled = addCapacity(stalled, h.needed)
				}
			}
			job.benefit += float64(stalled)
			var moved uint64
			for _, id := range ids {
				opt := options[id]
				to := destinations[opt.Volume]
				if opt.Move != 0 {
					charge(&job, from, to)
				}
				moved = addCapacity(moved, opt.Move)
				job.seconds += rates[from.Volume].seconds(opt.Move, rates[to.volume.ID], from.Node != to.node)
			}
			if job.mandatory {
				job.benefit += float64(moved)
			}
			if i < len(result.improvement.gains) {
				job.benefit += result.improvement.gains[i]
			}
			goal := pressured[from.Volume]
			job.benefit += float64(min(goal, moved))
			isolate := blocked && (shape.bits == 0 || demands[i].Bytes > minimumSplitBytes)
			bulk := goal > 0 && demands[i].Bytes/2 >= goal && demands[i].Bytes > minimumSplitBytes
			job.split = !job.mandatory && (isolate || bulk) && len(fresh) == 0 && len(eligible[shape.bucket]) > 1 && eligibleVolumes[shape.bucket][from.Volume] && moved > 0
			if !job.mandatory && !required[i] && len(fresh) == 0 && len(ids) == len(row.Locations) && resources[options[ids[0]].Volume].Node == from.Node && !slices.ContainsFunc(ids, func(id int) bool { return !options[id].Current }) {
				continue
			}
		}
		jobs = append(jobs, job)
	}
	for _, job := range result.pack(jobs) {
		i := job.index
		shape := shapes[i]
		if job.split {
			if shape.bits >= 256 || current[i].Locations[0].Volume == (client.ID{}) {
				result.pending++
				return result
			}
			if result.refineFamily(families[i], image, byBucket) == nil {
				return nil
			}
			continue
		}
		if _, ok := readJobs[i]; ok {
			o := options[solution.Assignments[i][1]]
			res := &resources[o.Volume]
			if res.Free < o.Allocate {
				continue
			}
			if n, limited := budgets[shape.bucket]; limited {
				if n < o.Allocate {
					continue
				}
				budgets[shape.bucket] = n - o.Allocate
			}
			res.Free -= o.Allocate
			families[i][0].copies++
		}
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

func (result *placementTargetMap) refineFamily(family []placementShape, image *placementImage, byBucket map[client.ID]BucketDescription) *placementTargetMap {
	for _, member := range family {
		old, ok := image.lookup(member.bucket, member.start)
		if !ok || old.PrefixBits != member.bits {
			return nil
		}
		result.split(member, old, byBucket[member.bucket])
	}
	return result
}

func (m *placementTargetMap) split(x placementShape, row client.RangeEntry, d BucketDescription) *placementTargetMap {
	x.start, x.bits, x.copies = row.Start, row.PrefixBits+1, len(row.Locations)
	m.refine = true
	m.pending = 0
	m.targets = append(m.targets, placementTarget{shape: x, locations: row.Locations, description: d, runtime: row.Runtime})
	return m
}
