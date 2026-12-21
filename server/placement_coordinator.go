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
	if action > 1 {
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
	shapes, current, _ := r.placementShapes(group, ds, image)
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
