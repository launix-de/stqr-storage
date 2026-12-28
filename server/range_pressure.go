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
	// A released key can fill NEW before the generation is promoted.
	// Follow the same per-key owner as the write, including temporary redirects.
	patch, ok := r.server.objectPatch(bucket, object)
	if !ok {
		return false
	}
	row := patch.Entries[0]
	if len(row.Locations) == 0 || row.Runtime != (client.ID{}) || row.Locations[0].Node != r.node {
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

// Keep the maximum failed allocation per disk and placement leaf, not
// one entry per write. A pending split can distinguish two keys in CUR.
type pressureKey struct {
	current, next rangeMetricKey
	failed        volume.ID
}

func (r *rangeManager) queuePressure(h rangePressure) bool {
	id, key := client.ID(h.bucket), client.ObjectID(h.object)
	current, ok := r.server.placement.Load().metricKey(id, key)
	if !ok {
		return false
	}
	k := pressureKey{current: current, failed: h.failed}
	if v := r.server.currentSystem.Load(); v != nil {
		k.next, _ = v.next.metricKey(id, key)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.pressures == nil {
		r.pressures = make(map[volume.ID]map[pressureKey]*rangePressure)
	}
	if r.pressures[h.bucket] == nil {
		r.pressures[h.bucket] = make(map[pressureKey]*rangePressure)
	}
	if old := r.pressures[h.bucket][k]; old != nil && old.needed >= h.needed {
		return true
	}
	r.pressures[h.bucket][k] = &h
	r.needRebuild.Store(true)
	r.signalRebuild()
	return true
}

func (r *rangeManager) prunePressureLocked(image *placementImage) {
	if image != nil {
		for bucket := range r.pressures {
			if _, exists := image.bounds[client.ID(bucket)]; !exists {
				delete(r.pressures, bucket)
			}
		}
	}
}

func (r *rangeManager) hasPressure(ds []BucketDescription) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.pressures) == 0 {
		return false
	}
	return slices.ContainsFunc(ds, func(d BucketDescription) bool { return len(r.pressures[newVolumeID(d.ID)]) > 0 })
}

// Only the failed disk leaving this range resolves an outstanding failure.
// A replica addition or split can increment OwnerEpoch without freeing space.
func (r *rangeManager) pendingPressure(ds []BucketDescription, image *placementImage) (map[pressureKey]*rangePressure, []rangePressure) {
	r.mu.Lock()
	if len(r.pressures) == 0 {
		r.mu.Unlock()
		return nil, nil
	}
	selected := make(map[pressureKey]*rangePressure)
	for _, desc := range ds {
		maps.Copy(selected, r.pressures[newVolumeID(desc.ID)])
	}
	r.mu.Unlock()
	var hints []rangePressure
	for _, pending := range selected {
		h := *pending
		row, ok := image.lookup(client.ID(h.bucket), client.ObjectID(h.object))
		if !ok || !slices.ContainsFunc(row.Locations, func(loc client.Location) bool {
			return loc.Volume == client.ID(h.failed) || loc.Volume == (client.ID{})
		}) {
			continue
		}
		h.epoch = row.OwnerEpoch
		hints = append(hints, h)
	}
	return selected, hints
}

// Limit the wire frame, never the number of ranges waiting for relief.
const pressureFrame = 128

func (r *rangeManager) forwardPressure(ctx context.Context, node client.ID, ds []BucketDescription) error {
	selected, hints := r.pendingPressure(ds, r.server.placement.Load())
	group := ds[0].Policy.PlacementGroup
	load, _ := r.loads.Load(group)
	for len(hints) > 0 || load != nil {
		e := r.placementRequest(1)
		if load != nil {
			e.U8(load.(*loadTrigger).reasons)
			e.ID(load.(*loadTrigger).bucket)
		} else {
			e.U8(0)
		}
		page := hints[:min(len(hints), pressureFrame)]
		hints = hints[len(page):]
		for _, h := range page {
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
			load = nil
		}
	}
	r.consumePressure(selected)
	return nil
}
func (r *rangeManager) consumePressure(sent map[pressureKey]*rangePressure) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for k, h := range sent {
		if m := r.pressures[h.bucket]; m[k] == h {
			delete(m, k)
			if len(m) == 0 {
				delete(r.pressures, h.bucket)
			}
		}
	}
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
		if d.Err != nil || len(hints) >= pressureFrame {
			return client.ErrProtocol
		}
		row, ok := image.lookup(client.ID(h.bucket), client.ObjectID(h.object))
		if !ok || row.OwnerEpoch != h.epoch {
			return errControlConflict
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
		if !r.queuePressure(h) {
			return errControlConflict
		}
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
