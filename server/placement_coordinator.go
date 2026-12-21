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

// TODO(placement): Make solveGroup the sole entry to the solver, including on a
// standalone node. Feed it desired catalog state and immutable CUR. A policy or
// constraint change, topology change (including drain or failure), actual space
// pressure or measured bottleneck sets needRebuild. Coalesce concurrent reasons.
// resumePublishedGeneration must resume unfinished work from the journal without
// a fresh solve. Idle nodes wait for events. Retry only outstanding operations.
//
// TODO(placement): Build placementShapes from desired ranges, including empty
// buckets without a CUR row, RAM incarnations and failed owners. Gather compact
// counters from owners. Split pressured prefixes here from maintained range
// statistics. Never delegate a choice of prefix, node or disk to the requester.
// Missing telemetry or an unreachable owner is unknown. planExcludedRanges must
// establish survivor proofs, preserve explicit loss and respect exclusion fences
// before using the same solver for replacements.
//
// TODO(placement): plannedPatches must publish one validated immutable NEXT for
// the whole generation. Bind the plan to the catalog revision, membership and CUR
// generation. Page owner assignments under this identity. A worker waking late
// must see the same targets. Keep CUR until all required work is durably complete,
// then atomically promote NEXT and retire CUR after its last user releases it.
// Queue new reasons during the transition. Do not replace an in-flight owner pair.
// Complete policy, group, drain and deletion receipts from committed progress.
// Restart must recover the same pair and resume outstanding receipts and grants.
// Implement recoverLegacyClaims for unfinished old rounds before admitting writes.
// Keep legacy hashes and wire IDs stable. Never silently ignore an old fence.

// TODO(placement): In preparePublishedGenerationLocked install the coordinator's
// map pair. publishGenerationProgressLocked records completion without rebuilding
// the whole map per key. runPGWorker dispatches independent ranges under the same
// generation. handleGenerationProgress verifies the submitting owner's identity,
// generation, range and completion proof. Route cancellation and finishPG through
// that same path. Resume RAM handoff only with proof of the correct incarnation.
// Use plannedReservations for committed floors and plannedQuotaShares for the
// admin preview. Schedule nextPendingQuotaRetry only for unsettled ledger work.
// publishCloneIntent must validate inherited usage and establish durability of
// the source cut before acknowledging the clone. Implement local materialize and
// preserveExisting using create-if-absent and finite checkpoint dependencies.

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
	if action == 3 && hasControlNode(membershipIDs(view.manifest.Membership), actor) {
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
	if action != 0 {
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
		entry.Start, entry.PrefixBits = x.start, x.bits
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
	e := r.placementRequest(3)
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
	m := &placementTargetMap{coordinator: coordinator, membership: view.manifest.Membership.Epoch, pending: int(d.V())}
	for len(d.B) > 0 && d.Err == nil {
		x := getShape(&d)
		b, ok := byID[x.bucket]
		if !ok {
			return nil, errControlConflict
		}
		t := placementTarget{shape: x, description: b, runtime: d.ID()}
		for n := d.Count(256); n > 0; n-- {
			t.locations = append(t.locations, client.Location{Node: d.ID(), Volume: d.ID(), Class: d.U8(), Role: uint8(min(1, len(t.locations)))})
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
	if len(fresh) == 0 {
		r.mu.Lock()
		r.pressures = slices.DeleteFunc(r.pressures, func(h rangePressure) bool {
			row, ok := image.lookup(client.ID(h.bucket), client.ObjectID(h.object))
			return !ok || row.OwnerEpoch != h.epoch
		})
		hints = slices.Clone(r.pressures)
		r.mu.Unlock()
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
				m := placementMeasurement{reset: d.ID(), read: math.Float64frombits(d.U64()), write: math.Float64frombits(d.U64()), growth: math.Float64frombits(d.U64()), retained: make(map[volume.ID]uint64)}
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
	result := r.planTargets(incumbents, group, ds, time.Now(), remote, hints, policies, fresh...)
	if result == nil {
		return nil, errControlConflict
	}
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
	if id, ok := view.manifest.Coordinators[group]; ok {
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
