// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

const peerPGPlacement uint16 = 0x10a3

func (r *rangeManager) placementMembers(d BucketDescription) ([]client.ID, error) {
	if d.Policy.PlacementGroup == "" {
		return r.server.clusterMembers()
	}
	members, _, err := r.server.pgMembers(d)
	return members, err
}

// One result per requested catalog and PG. Workers own their cursors, never
// the shared result. Failed collections may be retried without a new catalog.
func (r *rangeManager) coordinatedTargets(c *pgRebuildCatalog, group string) (*placementTargetMap, error) {
	ds := c.groups[group]
	if len(ds) == 0 {
		return &placementTargetMap{}, nil
	}
	members, err := r.placementMembers(ds[0])
	if err != nil {
		return nil, err
	}
	if members[0] != r.node {
		return r.fetchTargets(members[0], ds, c.sequence)
	}
	run, _ := c.plans.LoadOrStore(group, sync.OnceValues(func() (*placementTargetMap, error) {
		plan, err := r.solveGroup(group, ds)
		if err != nil {
			return nil, err
		}
		// Owner startup and statistics publication are independent. An owner
		// that saw an earlier empty plan must learn about a new assignment.
		notified := make(map[client.ID]bool)
		image := r.server.placement.Load()
		ctx, cancel := context.WithTimeout(r.server.ctx, 3*time.Second)
		defer cancel()
		for _, t := range plan.targets {
			entry, ok := image.lookup(t.shape.bucket, t.shape.start)
			if !ok || len(entry.Locations) == 0 || placementTargetSatisfied(t, entry) {
				continue
			}
			node := entry.Locations[0].Node
			if node == r.node || notified[node] {
				continue
			}
			e := r.placementRequest(2)
			e.ID(t.shape.bucket)
			if _, err := (peerControlParticipants{runtime: r.server.control}).call(ctx, node, peerPGPlacement, e.B); err != nil {
				return nil, err
			}
			notified[node] = true
		}
		return plan, nil
	}))
	result, err := run.(func() (*placementTargetMap, error))()
	if err != nil {
		c.plans.Delete(group)
		return nil, err
	}
	local := *result
	return &local, nil
}

func (r *rangeManager) placementRequest(action byte) client.Encoder {
	var e client.Encoder
	e.U8(action)
	e.V(r.server.currentSystem.Load().manifest.Sequence)
	return e
}
func putShape(e *client.Encoder, x placementShape) {
	e.ID(x.bucket)
	e.V(uint64(x.bits))
	e.B = append(e.B, x.start[:(int(x.bits)+7)/8]...)
}
func getShape(d *client.Decoder) (x placementShape) {
	x.bucket = d.ID()
	bits := d.V()
	if bits > 256 {
		d.Err = client.ErrProtocol
		return
	}
	x.bits = uint16(bits)
	copy(x.start[:], d.Take((int(x.bits)+7)/8))
	return
}

func (r *rangeManager) placementPeer(actor client.ID, body []byte) ([]byte, error) {
	d := client.Decoder{B: body}
	action := d.U8()
	view := r.server.currentSystem.Load()
	image := r.server.placement.Load()
	if view == nil || image == nil || view.manifest.Sequence != d.V() {
		return nil, errControlConflict
	}
	var e client.Encoder
	if action == 2 {
		b, err := r.server.Bucket(volume.ID(d.ID()))
		if err != nil || d.Done() != nil {
			return nil, client.ErrProtocol
		}
		desc := b.storageDescription()
		members, err := r.placementMembers(desc)
		if err != nil || members[0] != actor {
			return nil, ErrBucketForbidden
		}
		r.resumePG(desc.Policy.PlacementGroup)
		return nil, nil
	}
	if action == 3 {
		return r.solveCapacity(actor, &d)
	}
	if action == 4 {
		return r.solveInitial(actor, &d)
	}
	if action > 3 {
		return nil, client.ErrProtocol
	}
	if action == 1 {
		id := d.ID()
		minimum := d.V()
		b, err := r.server.Bucket(volume.ID(id))
		if err != nil || d.Done() != nil {
			return nil, client.ErrProtocol
		}
		desc := b.Describe()
		members, err := r.placementMembers(desc)
		if err != nil || members[0] != r.node || !hasControlNode(members, actor) {
			return nil, ErrBucketForbidden
		}
		c, release := r.pinPGCatalog()
		defer release()
		group := desc.Policy.PlacementGroup
		// RELEASE reaches different members at different times. An older
		// catalog must never answer a new goal with an empty assignment.
		if minimum > view.manifest.Sequence {
			return nil, errControlConflict
		}
		if c == nil || c.sequence < minimum {
			r.requestRebuild()
			return nil, errControlConflict
		}
		if len(c.groups[group]) == 0 {
			return nil, errControlConflict
		}
		first, err := r.placementMembers(c.groups[group][0])
		if err != nil || first[0] != r.node {
			return nil, errControlConflict
		}
		plan, err := r.coordinatedTargets(c, group)
		if err != nil {
			return nil, err
		}
		e.V(uint64(plan.pending))
		for _, t := range plan.targets {
			entry, ok := image.lookup(t.shape.bucket, t.shape.start)
			if !ok || len(entry.Locations) == 0 || entry.Locations[0].Node != actor || placementTargetSatisfied(t, entry) {
				continue
			}
			putShape(&e, t.shape)
			e.V(t.description.Revision)
			e.V(entry.OwnerEpoch)
			e.Bool(t.optional)
			e.V(uint64(len(t.locations)))
			for _, loc := range t.locations {
				e.ID(loc.Node)
				e.ID(loc.Volume)
				e.U8(loc.Class)
			}
			if len(e.B) > client.MaxMessage-256 {
				return nil, client.ErrProtocol
			}
		}
		return e.B, nil
	}
	// The caller supplies only prefixes. The reply uses the same order and
	// includes the actual retained allocation on each source disk.
	for n := 0; len(d.B) > 0; n++ {
		x := getShape(&d)
		epoch := d.V()
		if d.Err != nil || n >= 1024 {
			return nil, client.ErrProtocol
		}
		b, err := r.server.Bucket(volume.ID(x.bucket))
		if err != nil {
			return nil, err
		}
		members, err := r.placementMembers(b.storageDescription())
		if err != nil || members[0] != actor {
			return nil, ErrBucketForbidden
		}
		entry, ok := image.lookup(x.bucket, x.start)
		if !ok || entry.Start != x.start || entry.PrefixBits != x.bits || entry.OwnerEpoch != epoch || len(entry.Locations) == 0 || entry.Locations[0].Node != r.node {
			return nil, errControlConflict
		}
		if entry.Runtime != (client.ID{}) && !r.ramAvailable(volume.ID(x.bucket), volume.ObjectID(x.start), entry) {
			return nil, errControlConflict
		}
		m, ok := r.measuredPlacementWithGrowth(x, entry)
		if !ok {
			return nil, volume.ErrAccountingNotReady
		}
		read, write := r.rangeWorkload(rangeMetricKey{x.bucket, x.start, x.bits})
		e.U64(math.Float64bits(read))
		e.U64(math.Float64bits(write))
		e.U64(math.Float64bits(m.growth))
		e.V(uint64(len(m.retained)))
		for disk, n := range m.retained {
			e.ID(client.ID(disk))
			e.V(n)
		}
		if len(e.B) > client.MaxMessage-256 {
			return nil, client.ErrProtocol
		}
	}
	return e.B, d.Done()
}

func (r *rangeManager) fetchTargets(coordinator client.ID, ds []BucketDescription, minimum uint64) (*placementTargetMap, error) {
	e := r.placementRequest(1)
	e.ID(client.ID(newVolumeID(ds[0].ID)))
	e.V(minimum)
	ctx, cancel := context.WithTimeout(r.server.ctx, 15*time.Second)
	defer cancel()
	raw, err := (peerControlParticipants{runtime: r.server.control}).call(ctx, coordinator, peerPGPlacement, e.B)
	if err != nil {
		return nil, err
	}
	d := client.Decoder{B: raw}
	pending := d.V()
	if pending > 1<<30 {
		return nil, client.ErrProtocol
	}
	m := &placementTargetMap{membership: r.server.currentSystem.Load().manifest.Membership.Epoch, pending: int(pending)}
	image := r.server.placement.Load()
	for len(d.B) > 0 && d.Err == nil {
		x := getShape(&d)
		rev, epoch := d.V(), d.V()
		b, err := r.server.Bucket(volume.ID(x.bucket))
		if err != nil {
			return nil, err
		}
		desc := b.Describe()
		entry, ok := image.lookup(x.bucket, x.start)
		members, err := r.placementMembers(desc)
		if err != nil || members[0] != coordinator || entry.Start != x.start || entry.PrefixBits != x.bits || desc.Policy.PlacementGroup != ds[0].Policy.PlacementGroup || desc.Revision != rev || !ok || entry.OwnerEpoch != epoch || len(entry.Locations) == 0 || entry.Locations[0].Node != r.node {
			return nil, errControlConflict
		}
		x.copies = r.replicaRemovalCount(quotaPolicy(desc))
		t := placementTarget{shape: x, description: desc, optional: d.Bool()}
		for n := d.Count(256); n > 0; n-- {
			t.locations = append(t.locations, client.Location{Node: d.ID(), Volume: d.ID(), Class: d.U8(), Role: 1})
		}
		if len(t.locations) == 0 {
			return nil, client.ErrProtocol
		}
		t.locations[0].Role = 0
		m.targets = append(m.targets, t)
	}
	return m, d.Done()
}

func (r *rangeManager) solveGroup(group string, ds []BucketDescription, fresh ...bool) (*placementTargetMap, error) {
	image := r.server.placement.Load()
	if image == nil {
		return nil, errControlConflict
	}
	shapes, current, _ := r.placementShapes(group, ds, image, true)
	remote := make(map[rangeMetricKey]placementMeasurement)
	requests := make(map[client.ID][]int)
	for i, e := range current {
		if n := e.Locations[0].Node; n != r.node {
			requests[n] = append(requests[n], i)
		}
	}
	ctx, cancel := context.WithTimeout(r.server.ctx, 12*time.Second)
	defer cancel()
	for node, indices := range requests {
		for len(indices) > 0 {
			page := indices[:min(len(indices), 1024)]
			indices = indices[len(page):]
			e := r.placementRequest(0)
			for _, i := range page {
				putShape(&e, shapes[i])
				e.V(current[i].OwnerEpoch)
			}
			raw, err := (peerControlParticipants{runtime: r.server.control}).call(ctx, node, peerPGPlacement, e.B)
			if err != nil {
				return nil, err
			}
			d := client.Decoder{B: raw}
			for _, i := range page {
				x := shapes[i]
				m := placementMeasurement{read: math.Float64frombits(d.U64()), write: math.Float64frombits(d.U64()), growth: math.Float64frombits(d.U64()), retained: make(map[volume.ID]uint64)}
				for n := d.Count(65536); n > 0; n-- {
					disk := volume.ID(d.ID())
					m.retained[disk] = d.V()
					m.cost = addCapacity(m.cost, m.retained[disk])
				}
				if d.Err != nil || math.IsNaN(m.read+m.write+m.growth) || math.IsInf(m.read+m.write+m.growth, 0) {
					return nil, client.ErrProtocol
				}
				remote[rangeMetricKey{x.bucket, x.start, x.bits}] = m
			}
			if d.Done() != nil {
				return nil, client.ErrProtocol
			}
		}
	}
	if image != r.server.placement.Load() {
		return nil, errControlConflict
	}
	result := r.planTargets(group, ds, time.Now(), remote, fresh...)
	if result == nil {
		return nil, errControlConflict
	}
	return result, nil
}

// A split has no existing row in NEXT. Only the owner can measure its
// prospective children. Send one compact set of alternatives to the same PG
// coordinator; the owner retains the exact plan and checks admission on move.
func (r *rangeManager) chooseCapacity(choices []capacityMove, needed uint64) (rangePlan, bool) {
	if len(choices) == 0 {
		return rangePlan{}, false
	}
	first := choices[0].plan
	b, err := r.server.Bucket(volume.ID(first.Before.Bucket))
	if err != nil {
		return rangePlan{}, false
	}
	members, err := r.placementMembers(b.storageDescription())
	if err != nil {
		return rangePlan{}, false
	}
	e := r.placementRequest(3)
	e.V(needed)
	parent := first.Before.Entries[0]
	putShape(&e, placementShape{bucket: first.Before.Bucket, start: parent.Start, bits: parent.PrefixBits})
	e.V(parent.OwnerEpoch)
	for _, choice := range choices {
		e.ID(client.ID(choice.plan.Volume))
		e.V(choice.plan.Physical)
	}
	ctx, cancel := context.WithTimeout(r.server.ctx, 5*time.Second)
	defer cancel()
	raw, err := (peerControlParticipants{runtime: r.server.control}).call(ctx, members[0], peerPGPlacement, e.B)
	d := client.Decoder{B: raw}
	selected := d.V()
	if err != nil || d.Done() != nil || selected >= uint64(len(choices)) {
		return rangePlan{}, false
	}
	return choices[selected].plan, true
}

func (r *rangeManager) solveCapacity(actor client.ID, d *client.Decoder) ([]byte, error) {
	needed := d.V()
	x := getShape(d)
	epoch := d.V()
	row, ok := r.server.placement.Load().lookup(x.bucket, x.start)
	if d.Err != nil || !ok || row.OwnerEpoch != epoch || len(row.Locations) != 1 || row.Locations[0].Node != actor || x.bits != row.PrefixBits || row.Start != x.start {
		return nil, errControlConflict
	}
	b, err := r.server.Bucket(volume.ID(x.bucket))
	if err != nil {
		return nil, err
	}
	desc := b.storageDescription()
	members, err := r.placementMembers(desc)
	if err != nil || members[0] != r.node {
		return nil, ErrBucketForbidden
	}
	pool := make(map[client.ID]rangeDestination)
	available, _ := r.destinations(desc, true)
	for _, v := range available {
		pool[v.volume.ID] = v
	}
	var resources []placementResource
	var options []placementOption
	var indices []int
	for i := 0; len(d.B) > 0 && d.Err == nil; i++ {
		id, cost := d.ID(), d.V()
		v, ok := pool[id]
		if !ok || cost > v.free || needed > v.free-cost {
			continue
		}
		delete(pool, id)
		indices = append(indices, i)
		options = append(options, placementOption{Volume: len(resources), Move: cost, Allocate: needed + cost})
		resources = append(resources, placementResource{Node: v.node, Free: v.free, Capacity: v.capacity})
	}
	if d.Done() != nil || len(options) == 0 {
		return nil, client.ErrProtocol
	}
	s := solvePlacement([]placementDemand{{Copies: 1}}, resources, options, nil)
	if len(s.Assignments[0]) == 0 {
		return nil, volume.ErrFull
	}
	var e client.Encoder
	e.V(uint64(indices[s.Assignments[0][0]]))
	return e.B, nil
}

// An empty bucket has no previous owner to query. The catalog proposer supplies
// its eligible pool and the PG coordinator returns indices into that exact pool.
func (r *rangeManager) initialPlacement(b BucketDescription, membership client.Membership) ([]client.Location, error) {
	if b.Policy.StorageStrategy == "ram" {
		return nil, nil
	}
	pool, _ := r.destinations(b, true)
	if len(pool) == 0 {
		return nil, nil
	}
	members, err := r.placementMembers(b)
	if err != nil {
		return nil, err
	}
	copies := r.server.requiredReplicas(b.Policy, membership)
	e := r.placementRequest(4)
	e.Text(b.Policy.PlacementGroup)
	e.V(b.Policy.PlacementMaskVersion)
	e.V(uint64(copies))
	hint := b.Policy.Limits.Absolute
	if b.Policy.Limits.Unlimited {
		hint = 0
	}
	e.V(hint)
	for _, v := range pool {
		e.ID(v.node)
		e.ID(v.volume.ID)
		e.V(v.capacity)
		e.V(v.free)
	}
	ctx, cancel := context.WithTimeout(r.server.ctx, 5*time.Second)
	defer cancel()
	raw, err := (peerControlParticipants{runtime: r.server.control}).call(ctx, members[0], peerPGPlacement, e.B)
	if err != nil {
		return nil, err
	}
	d := client.Decoder{B: raw}
	var out []client.Location
	for len(d.B) > 0 && d.Err == nil {
		i := d.V()
		if i >= uint64(len(pool)) || len(out) >= copies {
			return nil, client.ErrProtocol
		}
		v := pool[i]
		if copies == 1 && v.node == r.node {
			return nil, d.Done()
		}
		out = append(out, client.Location{Node: v.node, Volume: v.volume.ID, Class: v.volume.Class, Role: 1})
	}
	if len(out) == 0 || d.Done() != nil {
		return nil, client.ErrProtocol
	}
	out[0].Role = 0
	return out, nil
}

func (r *rangeManager) solveInitial(actor client.ID, d *client.Decoder) ([]byte, error) {
	policy := BucketPolicy{PlacementGroup: d.Text(), PlacementMaskVersion: d.V()}
	copies, hint := d.V(), d.V()
	members, err := r.placementMembers(BucketDescription{Policy: policy})
	if err != nil || len(members) == 0 || members[0] != r.node || copies < 1 || copies > 256 {
		return nil, errControlConflict
	}
	var resources []placementResource
	var options []placementOption
	for len(d.B) > 0 && d.Err == nil {
		node, disk := d.ID(), d.ID()
		capacity, free := d.V(), d.V()
		if !hasControlNode(members, node) || !r.server.placementGroups.Load().allowsVersion(policy.PlacementGroup, policy.PlacementMaskVersion, node.String(), disk.String()) {
			return nil, errControlConflict
		}
		// The absolute limit is a sizing hint, never a physical reservation.
		want := min(capacity/10, uint64(4<<20))
		if copies == 1 {
			want = max(want, hint)
		}
		options = append(options, placementOption{Volume: len(resources), Shortfall: subtractCapacity(want, free), Local: node == actor})
		resources = append(resources, placementResource{Node: node, Capacity: capacity, Free: free})
	}
	if d.Done() != nil || len(resources) == 0 {
		return nil, client.ErrProtocol
	}
	if copies > 1 {
		image := r.server.placement.Load()
		capacities := make(map[client.ID]float64)
		for _, v := range resources {
			capacities[v.Node] += float64(v.Capacity)
		}
		for i, v := range resources {
			options[i].PrimaryLoad = float64(image.primaries[v.Node]) / max(1, capacities[v.Node])
		}
	}
	solution := solvePlacement([]placementDemand{{Copies: int(copies), MinimumCopies: 1}}, resources, options, nil)
	var e client.Encoder
	for _, i := range solution.Assignments[0] {
		e.V(uint64(i))
	}
	return e.B, nil
}
