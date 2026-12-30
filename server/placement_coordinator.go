// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"slices"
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
	run, _ := c.plans.LoadOrStore(group, sync.OnceValues(func() (*placementTargetMap, error) {
		return r.solveGroup(group, ds, r.server.placementGroups.Load())
	}))
	result, err := run.(func() (*placementTargetMap, error))()
	if err != nil {
		c.plans.Delete(group)
		return nil, err
	}
	local := *result
	if !r.admitPlacement(group, c.captured, &local) {
		return &placementTargetMap{membership: local.membership}, nil
	}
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
		bucket := volume.ID(d.ID())
		b, err := r.server.Bucket(bucket)
		if err != nil || d.Done() != nil {
			return nil, client.ErrProtocol
		}
		desc := b.storageDescription()
		members, err := r.placementMembers(desc)
		if err != nil || !hasControlNode(members, actor) || !hasControlNode(members, r.node) {
			return nil, ErrBucketForbidden
		}
		e.ID(r.considerOffer(desc.Policy.PlacementGroup, view, actor))
		return e.B, nil
	}
	if action == 5 && hasControlNode(membershipIDs(view.manifest.Membership), actor) {
		group := d.Text()
		includeExisting := d.Bool()
		policies := view.groupImage
		if data := d.Blob(); len(data) > 0 {
			var proposed PlacementGroup
			if json.Unmarshal(data, &proposed) != nil {
				return nil, client.ErrProtocol
			}
			object := policies.object
			object.Groups = slices.Clone(object.Groups)
			i := slices.IndexFunc(object.Groups, func(g PlacementGroup) bool { return g.ID == proposed.ID })
			if i < 0 && proposed.Revision == 1 && proposed.Effective.Version == 1 && proposed.Desired == nil {
				object.Groups = append(object.Groups, proposed)
			} else if i >= 0 && proposed.ID == group && object.Groups[i].Desired == nil && proposed.Desired != nil && proposed.Desired.Version == object.Groups[i].Effective.Version+1 {
				object.Groups[i].Desired = proposed.Desired
			} else {
				return nil, errControlConflict
			}
			var err error
			policies, err = compilePlacementGroups(object)
			if err != nil {
				return nil, err
			}
		}
		updates := map[string]BucketDescription{}
		for len(d.B) > 0 && d.Err == nil {
			var b BucketDescription
			if json.Unmarshal(d.Blob(), &b) != nil || b.ID == "" || updates[b.ID].ID != "" || b.Policy.PlacementGroup != group {
				return nil, client.ErrProtocol
			}
			updates[b.ID] = b
		}
		if d.Done() != nil || len(updates) == 0 {
			return nil, client.ErrProtocol
		}
		var ds []BucketDescription
		for _, b := range view.descriptions {
			if _, changed := updates[b.ID]; !changed && !b.DeletionComplete && b.ID != systemBucket.String() && b.Policy.PlacementGroup == group {
				ds = append(ds, b)
			}
		}
		for _, b := range updates {
			ds = append(ds, b)
		}
		members, err := r.catalogMembers(ds[0], policies)
		if err != nil || catalogDelegate(actor, members, view) != r.node {
			return nil, ErrBucketForbidden
		}
		plan, err := r.solveGroup(group, ds, policies, true)
		if err != nil {
			return nil, err
		}
		incumbents := r.server.placementIncumbents(image, ds)
		e.V(uint64(plan.pending))
		if plan.refine {
			e.U8(1)
		} else {
			e.U8(0)
		}
		for _, t := range plan.targets {
			if _, exists := incumbents.bounds[t.shape.bucket]; exists && !includeExisting {
				continue
			}
			putShape(&e, t.shape)
			e.ID(t.runtime)
			e.V(uint64(len(t.locations)))
			for _, loc := range t.locations {
				e.ID(loc.Node)
				e.ID(loc.Volume)
				e.U8(loc.Class)
				e.U32(loc.Flags)
			}
			if len(e.B) > client.MaxMessage-256 {
				return nil, client.ErrProtocol
			}
		}
		if view != r.server.currentSystem.Load() || image != r.server.placement.Load() {
			return nil, errControlConflict
		}
		return e.B, nil
	}
	if action == 1 {
		return nil, r.receivePressure(actor, image, &d)
	}
	if action != 0 && action != 4 {
		return nil, client.ErrProtocol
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
		if err != nil || !hasControlNode(members, actor) {
			return nil, ErrBucketForbidden
		}
		entry, ok := image.lookup(x.bucket, x.start)
		if !ok || entry.PrefixBits > x.bits || entry.OwnerEpoch != epoch || len(entry.Locations) == 0 || entry.Locations[0].Node != r.node {
			return nil, errControlConflict
		}
		e.ID(r.lostRAM(x, entry))
		parts := []placementShape{x}
		if action == 4 {
			load := r.server.ioPriority.measuredLoad(x.bucket)
			parts = sampleParts(x, entry, load)
			e.U8(load)
			e.U8(byte(len(parts)))
			near, local := r.placementLocality(x)
			e.ID(near)
			e.U64(math.Float64bits(local))
		}
		for _, x := range parts {
			entry = eForShape(entry, x)
			m, ok := r.measuredPlacementWithGrowth(x, entry)
			if !ok {
				return nil, volume.ErrAccountingNotReady
			}
			read, write := r.measuredWorkload(x, image)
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
	}
	return e.B, d.Done()
}

// Existing groups use the admitted participants until the change commits.
func (r *rangeManager) catalogMembers(d BucketDescription, policies *placementGroupImage) ([]client.ID, error) {
	if b, err := r.server.Bucket(newVolumeID(d.ID)); err == nil {
		return r.placementMembers(b.storageDescription())
	}
	members, _, err := pgMembersFrom(d, r.server.currentSystem.Load(), policies)
	return members, err
}

// A proposer sends only changed placement inputs. Unchanged buckets and
// their usage are read from the same committed catalog on the coordinator.
func (r *rangeManager) catalogTargets(ctx context.Context, group string, ds []BucketDescription, policies *placementGroupImage, includeExisting bool) (*placementTargetMap, error) {
	members, err := r.catalogMembers(ds[0], policies)
	if err != nil {
		return nil, err
	}
	// Administrative changes already have a durable initiator. When it is
	// outside this scope, rotate the delegate with the catalog sequence.
	coordinator := catalogDelegate(r.node, members, r.server.currentSystem.Load())
	if coordinator == r.node {
		return r.solveGroup(group, ds, policies, true)
	}
	view := r.server.currentSystem.Load()
	revisions := map[string]uint64{}
	for _, b := range view.descriptions {
		revisions[b.ID] = b.Revision
	}
	byID := map[client.ID]BucketDescription{}
	e := r.placementRequest(5)
	e.Text(group)
	e.Bool(includeExisting)
	var proposal []byte
	for _, b := range ds {
		goal := quotaPolicy(b)
		if _, known := view.groupImage.mask(goal.PlacementGroup, goal.PlacementMaskVersion); known {
			continue
		}
		for _, g := range policies.object.Groups {
			if g.ID == goal.PlacementGroup {
				proposal, err = json.Marshal(g)
				if err != nil {
					return nil, err
				}
				break
			}
		}
		break
	}
	e.Blob(proposal)
	for _, b := range ds {
		byID[client.ID(newVolumeID(b.ID))] = b
		if rev, ok := revisions[b.ID]; ok && rev == b.Revision {
			continue
		}
		b.Grants, b.Receipts = nil, nil
		wire, err := json.Marshal(b)
		if err != nil {
			return nil, err
		}
		e.Blob(wire)
	}
	raw, err := (peerControlParticipants{runtime: r.server.control}).call(ctx, coordinator, peerPGPlacement, e.B)
	if err != nil {
		return nil, err
	}
	d := client.Decoder{B: raw}
	m := &placementTargetMap{coordinator: coordinator, membership: view.manifest.Membership.Epoch, pending: int(d.V()), refine: d.U8() == 1}
	for len(d.B) > 0 && d.Err == nil {
		x := getShape(&d)
		b, ok := byID[x.bucket]
		if !ok {
			return nil, errControlConflict
		}
		t := placementTarget{shape: x, description: b, runtime: d.ID()}
		for n := d.Count(256); n > 0; n-- {
			t.locations = append(t.locations, client.Location{Node: d.ID(), Volume: d.ID(), Class: d.U8(), Flags: d.U32(), Role: uint8(min(1, len(t.locations)))})
		}
		m.targets = append(m.targets, t)
	}
	return m, d.Done()
}

func (r *rangeManager) solveGroup(group string, ds []BucketDescription, policies *placementGroupImage, fresh ...bool) (*placementTargetMap, error) {
	if len(ds) == 0 {
		return nil, errControlConflict
	}
	var members []client.ID
	var err error
	if len(fresh) > 0 {
		members, err = r.catalogMembers(ds[0], policies)
	} else {
		members, err = r.placementMembers(ds[0])
	}
	if err != nil || !hasControlNode(members, r.node) {
		return nil, errControlConflict
	}
	image := r.server.placement.Load()
	if image == nil {
		return nil, errControlConflict
	}
	incumbents := image
	if len(fresh) > 0 {
		incumbents = r.server.placementIncumbents(image, ds)
	}
	var hints []rangePressure
	var selected map[pressureKey]*rangePressure
	if len(fresh) == 0 {
		selected, hints = r.pendingPressure(ds, image)
		for i := range hints {
			r.describePressure(&hints[i])
		}
	}
	shapes, current, dsByID, _ := r.placementShapes(group, ds, incumbents, hints, policies)
	if dsByID == nil {
		return nil, errControlConflict
	}
	remote := make(map[rangeMetricKey]placementMeasurement)
	requests := make(map[client.ID][]int)
	for i, e := range current {
		if len(e.Locations) == 0 {
			continue
		}
		if n := e.Locations[0].Node; n != r.node {
			requests[n] = append(requests[n], i)
		} else if len(fresh) == 0 {
			x := shapes[i]
			load := r.server.ioPriority.measuredLoad(x.bucket)
			near, local := r.placementLocality(x)
			for _, part := range sampleParts(x, e, load) {
				m, ok := r.measuredPlacementWithGrowth(part, eForShape(e, part))
				if !ok {
					return nil, volume.ErrAccountingNotReady
				}
				m.read, m.write = r.measuredWorkload(part, image)
				m.load = load
				m.near, m.localRate = near, local
				remote[rangeMetricKey{x.bucket, part.start, part.bits}] = m
			}
		}
	}
	ctx, cancel := context.WithTimeout(r.server.ctx, 12*time.Second)
	defer cancel()
	var merge sync.Mutex
	collect := func(node client.ID, indices []int) error {
		for len(indices) > 0 {
			page := indices[:min(len(indices), 1024)]
			indices = indices[len(page):]
			action := byte(4)
			if len(fresh) > 0 {
				action = 0
			}
			e := r.placementRequest(action)
			for _, i := range page {
				putShape(&e, shapes[i])
				e.V(current[i].OwnerEpoch)
			}
			raw, err := (peerControlParticipants{runtime: r.server.control}).call(ctx, node, peerPGPlacement, e.B)
			if err != nil {
				return err
			}
			d := client.Decoder{B: raw}
			for _, i := range page {
				x := shapes[i]
				reset := d.ID()
				parts := []placementShape{x}
				var load uint8
				if action == 4 {
					load = d.U8()
					switch d.U8() {
					case 1:
					case 3:
						parts = sampleParts(x, current[i], load)
						if len(parts) != 3 {
							return client.ErrProtocol
						}
					default:
						return client.ErrProtocol
					}
				}
				var near client.ID
				var local float64
				if action == 4 {
					near = d.ID()
					local = math.Float64frombits(d.U64())
					if local < 0 || math.IsNaN(local) || math.IsInf(local, 0) {
						return client.ErrProtocol
					}
				}
				for _, part := range parts {
					m := placementMeasurement{near: near, localRate: local, load: load, reset: reset, read: math.Float64frombits(d.U64()), write: math.Float64frombits(d.U64()), growth: math.Float64frombits(d.U64()), retained: make(map[volume.ID]uint64)}
					for n := d.Count(65536); n > 0; n-- {
						disk := volume.ID(d.ID())
						m.retained[disk] = d.V()
						m.cost = addCapacity(m.cost, m.retained[disk])
					}
					if d.Err != nil || math.IsNaN(m.read+m.write+m.growth) || math.IsInf(m.read+m.write+m.growth, 0) {
						return client.ErrProtocol
					}
					merge.Lock()
					remote[rangeMetricKey{part.bucket, part.start, part.bits}] = m
					merge.Unlock()
				}
			}
			if d.Done() != nil {
				return client.ErrProtocol
			}
		}
		return nil
	}
	// Collect independent owners concurrently, retaining one page per worker.
	// An error invalidates the whole sample, including completed pages.
	if len(requests) == 1 {
		for node, indices := range requests {
			if err := collect(node, indices); err != nil {
				return nil, err
			}
		}
	} else if len(requests) > 1 {
		var wg sync.WaitGroup
		var once sync.Once
		var failure error
		slots := make(chan struct{}, 4)
		for node, indices := range requests {
			if ctx.Err() != nil {
				break
			}
			slots <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-slots }()
				if err := collect(node, indices); err != nil {
					once.Do(func() { failure = err; cancel() })
				}
			}()
		}
		wg.Wait()
		if failure != nil {
			return nil, failure
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if image != r.server.placement.Load() {
		return nil, errControlConflict
	}
	// Parent and child demand must refer to the same observation horizon.
	// Never scale a recent burst by a long-term average that is still near zero.
	for i, x := range shapes {
		key := rangeMetricKey{x.bucket, x.start, x.bits}
		m := remote[key]
		left, right, ok := loadCandidates(m.load, x, current[i])
		if !ok {
			continue
		}
		a := remote[rangeMetricKey{x.bucket, left.Start, left.PrefixBits}]
		b := remote[rangeMetricKey{x.bucket, right.Start, right.PrefixBits}]
		if _, ok := remote[rangeMetricKey{x.bucket, left.Start, left.PrefixBits}]; !ok {
			continue
		}
		m.read, m.write = a.read+b.read, a.write+b.write
		remote[key] = m
	}
	result := r.planTargets(incumbents, group, ds, time.Now(), remote, hints, policies, fresh...)
	if result == nil {
		return nil, errControlConflict
	}
	result.pressure = selected
	result.coordinator = r.node
	return result, nil
}

func catalogDelegate(actor client.ID, members []client.ID, view *systemView) client.ID {
	if hasControlNode(members, actor) {
		return actor
	}
	return members[view.manifest.Sequence%uint64(len(members))]
}

// Offers arbitrate computation only. The control journal binds publication.
// An idle participant is not a contender. A competing observer must consult
// every member, including this node, before it can start a solve.
type planningOffer struct {
	mu        sync.Mutex
	view      *systemView
	preferred client.ID
	bound     bool
}

func (r *rangeManager) considerOffer(group string, view *systemView, actor client.ID) client.ID {
	if id := r.groupCoordinator(view, group); id != (client.ID{}) {
		return id
	}
	v, ok := r.offers.Load(group)
	if !ok {
		return actor
	}
	o := v.(*planningOffer)
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.view != view {
		return actor
	}
	if !o.bound && bytes.Compare(actor[:], o.preferred[:]) < 0 {
		o.preferred = actor
	}
	return o.preferred
}
func (r *rangeManager) offerPlanning(ctx context.Context, view *systemView, d BucketDescription, members []client.ID) (client.ID, func(), error) {
	group := d.Policy.PlacementGroup
	o := &planningOffer{view: view, preferred: r.node}
	if _, busy := r.offers.LoadOrStore(group, o); busy {
		return client.ID{}, nil, errControlConflict
	}
	release := func() { r.offers.CompareAndDelete(group, o) }
	e := r.placementRequest(2)
	e.ID(client.ID(newVolumeID(d.ID)))
	for _, node := range members {
		if node == r.node {
			continue
		}
		raw, err := (peerControlParticipants{runtime: r.server.control}).call(ctx, node, peerPGPlacement, e.B)
		reply := client.Decoder{B: raw}
		id := reply.ID()
		if err != nil {
			release()
			return client.ID{}, nil, err
		}
		if reply.Done() != nil || !hasControlNode(members, id) {
			release()
			return client.ID{}, nil, errControlConflict
		}
		if id != r.node {
			release()
			return id, func() {}, nil
		}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if view != r.server.currentSystem.Load() {
		release()
		return client.ID{}, nil, errControlConflict
	}
	o.bound = true
	return o.preferred, release, nil
}
