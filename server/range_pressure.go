// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"maps"
	"slices"
)

type rangePressure struct {
	bytes, records uint64
	bucket         volume.ID
	object         volume.ObjectID
	needed         uint64
	failed         volume.ID
	epoch          uint64
}

func (r *rangeManager) requestSpace(bucket volume.ID, object volume.ObjectID, needed uint64, failed ...volume.ID) bool {
	image := r.server.placement.Load()
	if image == nil {
		return false
	}
	row, ok := image.lookup(client.ID(bucket), client.ObjectID(object))
	if !ok || len(row.Locations) == 0 || row.Runtime != (client.ID{}) || row.Locations[0].Node != r.node {
		return false
	}
	disk := volume.ID(row.Locations[0].Volume)
	if len(failed) > 0 && failed[0] != (volume.ID{}) {
		disk = failed[0]
	}
	// An indivisible write larger than every disk cannot be helped by
	// relocation. Reject it before queuing work, without choosing an owner.
	s := r.server
	s.mu.RLock()
	possible := false
	for _, v := range s.volumes {
		if !v.config.System && v.config.SizeBytes > 0 && uint64(v.config.SizeBytes) >= needed {
			possible = true
			break
		}
	}
	s.mu.RUnlock()
	if !possible {
		s.peerStatsMu.RLock()
		for _, peer := range s.peerStats {
			if peer.online && peer.snapshot != nil && slices.ContainsFunc(peer.snapshot.Volumes, func(v client.VolumeStats) bool { return v.CapacityPhysical >= needed }) {
				possible = true
				break
			}
		}
		s.peerStatsMu.RUnlock()
		if !possible {
			return false
		}
	}
	return r.queuePressure(rangePressure{bucket: bucket, object: object, needed: needed, failed: disk, epoch: row.OwnerEpoch})
}

func (r *rangeManager) queuePressure(h rangePressure) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, tx := range r.activeBucketLocked(h.bucket) {
		if r.active(tx) && tx.plan.contains(h.object) {
			return true
		}
	}
	for i, old := range r.pressures {
		if old.bucket == h.bucket && old.object == h.object {
			if h.epoch == old.epoch && h.failed == old.failed && h.needed <= old.needed {
				return true
			}
			r.pressures[i] = h
			r.requestRebuild()
			return true
		}
	}
	if len(r.pressures) >= 128 {
		r.pressures = r.pressures[1:]
	}
	r.pressures = append(r.pressures, h)
	r.requestRebuild()
	return true
}

// Bundle scoped load events and failed admissions. The coordinator determines
// the range and the destination from the same CUR as all other constraints.
func (r *rangeManager) forwardPressure(ctx context.Context, node client.ID, ds []BucketDescription) error {
	r.mu.Lock()
	hints := slices.Clone(r.pressures)
	r.mu.Unlock()
	group := ds[0].Policy.PlacementGroup
	load, _ := r.loads.Load(group)
	var send []rangePressure
	for _, h := range hints {
		if slices.ContainsFunc(ds, func(d BucketDescription) bool { return d.ID == h.bucket.String() }) {
			send = append(send, h)
		}
	}
	if len(send) == 0 && load == nil {
		return nil
	}
	e := r.placementRequest(1)
	if load != nil {
		e.U8(load.(*loadTrigger).reasons)
		e.ID(load.(*loadTrigger).bucket)
	} else {
		e.U8(0)
	}
	for _, h := range send {
		e.ID(client.ID(h.bucket))
		e.B = append(e.B, h.object[:]...)
		e.V(h.epoch)
		e.ID(client.ID(h.failed))
		e.V(h.needed)
		r.describePressure(&h)
		e.V(h.bytes)
		e.V(h.records)
	}
	if _, err := (peerControlParticipants{runtime: r.server.control}).call(ctx, node, peerPGPlacement, e.B); err != nil {
		return err
	}
	if load != nil {
		r.consumeLoad(group, load.(*loadTrigger))
	}
	r.consumePressure(send)
	return nil
}
func (r *rangeManager) consumePressure(sent []rangePressure) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pressures = slices.DeleteFunc(r.pressures, func(h rangePressure) bool { return slices.Contains(sent, h) })
}
func (r *rangeManager) receivePressure(actor client.ID, image *placementImage, d *client.Decoder) error {
	kind := d.U8()
	var group string
	var bucket client.ID
	if kind != 0 {
		bucket = d.ID()
		b, err := r.server.Bucket(volume.ID(bucket))
		if err != nil || kind & ^uint8(loadStorage|loadNetwork|loadQuiet) != 0 {
			return client.ErrProtocol
		}
		desc := b.storageDescription()
		members, err := r.placementMembers(desc)
		if err != nil || !hasControlNode(members, actor) || !hasControlNode(members, r.node) {
			return ErrBucketForbidden
		}
		group = desc.Policy.PlacementGroup
	}
	var hints []rangePressure
	for len(d.B) > 0 {
		h := rangePressure{bucket: volume.ID(d.ID())}
		copy(h.object[:], d.Take(32))
		h.epoch = d.V()
		h.failed = volume.ID(d.ID())
		h.needed = d.V()
		h.bytes, h.records = d.V(), d.V()
		if d.Err != nil || len(hints) >= 128 {
			return client.ErrProtocol
		}
		row, ok := image.lookup(client.ID(h.bucket), client.ObjectID(h.object))
		if !ok || row.OwnerEpoch != h.epoch {
			continue
		}
		if len(row.Locations) == 0 || row.Locations[0].Node != actor || !slices.ContainsFunc(row.Locations, func(loc client.Location) bool { return loc.Volume == client.ID(h.failed) }) {
			return ErrBucketForbidden
		}
		b, err := r.server.Bucket(h.bucket)
		if err != nil {
			return err
		}
		members, err := r.placementMembers(b.storageDescription())
		if err != nil || !hasControlNode(members, r.node) {
			return errControlConflict
		}
		hints = append(hints, h)
	}
	if d.Done() != nil {
		return client.ErrProtocol
	}
	if kind != 0 {
		r.requestLoad(group, kind, bucket)
	}
	for _, h := range hints {
		r.queuePressure(h)
	}
	return d.Done()
}

// Set the latch before signalling. A reason arriving during a round belongs
// to the next round, even when several notifications coalesce.
func (r *rangeManager) requestRebuild() {
	if r == nil {
		return
	}
	r.allGroups.Store(true)
	r.needRebuild.Store(true)
	r.signalRebuild()
}

func (r *rangeManager) signalRebuild() {
	select {
	case r.rebuildWake <- struct{}{}:
	default:
	}
}

func (r *rangeManager) describePressure(h *rangePressure) {
	p, ok := r.server.routingPatch(h.bucket, h.object)
	if ok && p.Entries[0].Locations[0].Node == r.node && p.Entries[0].OwnerEpoch == h.epoch {
		h.bytes, _, h.records, _ = r.placementCostTotals(p, p.Entries[0])
	}
}

type loadTrigger struct {
	reasons uint8
	bucket  client.ID
	pending map[client.ID]uint8
}

func (r *rangeManager) requestLoad(group string, kind uint8, bucket client.ID) {
	for {
		next := &loadTrigger{reasons: kind, bucket: bucket}
		previous, loaded := r.loads.LoadOrStore(group, next)
		if !loaded {
			break
		}
		prior := previous.(*loadTrigger)
		next.pending = maps.Clone(prior.pending)
		if prior.bucket != bucket {
			if next.pending == nil {
				next.pending = map[client.ID]uint8{}
			}
			next.pending[prior.bucket] = prior.reasons
			delete(next.pending, bucket)
		}
		if r.loads.CompareAndSwap(group, prior, next) {
			break
		}
	}
	r.needRebuild.Store(true)
	r.signalRebuild()
}

func (r *rangeManager) consumeLoad(group string, done *loadTrigger) {
	for id, kind := range done.pending {
		next := &loadTrigger{bucket: id, reasons: kind, pending: maps.Clone(done.pending)}
		delete(next.pending, id)
		if r.loads.CompareAndSwap(group, done, next) {
			r.needRebuild.Store(true)
			r.signalRebuild()
		}
		return
	}
	r.loads.CompareAndDelete(group, done)
}
