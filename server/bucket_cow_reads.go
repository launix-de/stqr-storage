// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"github.com/launix-de/stqr-storage/client"

	"github.com/launix-de/stqr-storage/volume"
)

func (s *Server) cowLogicalSnapshot(ctx context.Context, bucket volume.ID, object volume.ObjectID, metadata bool) (*cowSnapshot, error) {
	for range 8 {
		g, err := s.cowTopology()
		if err != nil {
			return nil, err
		}
		proof, err := g.proof(bucket)
		if err != nil {
			return nil, err
		}
		snapshot, resolveErr := g.graph.resolve(ctx, cowServerObjects{server: s, metadata: metadata, readReplica: true, topology: g}, bucket, object, map[volume.ID]bool{})
		// A detached parent can disappear during resolution. Validate the
		// generation before accepting either its value or its error.
		current, err := s.cowTopology()
		if err != nil {
			snapshot.close()
			return nil, err
		}
		after, err := current.proof(bucket)
		if err != nil {
			snapshot.close()
			return nil, err
		}
		if after == proof {
			if resolveErr != nil {
				snapshot.close()
				return nil, cowStorageError(resolveErr)
			}
			return snapshot, nil
		}
		snapshot.close()
	}
	return nil, fail(503, "clone graph changed repeatedly during read")
}

func (s *Server) cowLogicalPage(ctx context.Context, bucket volume.ID, after *volume.ObjectID, limit int, local bool) ([]volume.ObjectRecord, volume.ObjectID, bool, error) {
	if limit < 1 || limit > 1000 {
		return nil, volume.ObjectID{}, false, volume.ErrRange
	}
	g, err := s.cowTopology()
	if err != nil {
		return nil, volume.ObjectID{}, false, err
	}
	proof, err := g.proof(bucket)
	if err != nil {
		return nil, volume.ObjectID{}, false, err
	}
	placement := s.placement.Load()
	out, next, more, err := s.cowTopologyPage(ctx, bucket, after, limit, local, g, placement)
	if err != nil {
		return nil, next, false, err
	}
	current, err := s.cowTopology()
	if err != nil {
		return nil, next, false, err
	}
	now, err := current.proof(bucket)
	if err != nil {
		return nil, next, false, err
	}
	if now != proof || placement != s.placement.Load() {
		return nil, next, false, fail(503, "clone graph changed during inventory")
	}
	return out, next, more, nil
}

// The listing cursor is exclusive. Seek to the predecessor of each slice
// so the first key (including zero) is eligible on a new owner.
func beforeSlice(start volume.ObjectID) *volume.ObjectID {
	for i := len(start) - 1; i >= 0; i-- {
		start[i]--
		if start[i] != 255 {
			return &start
		}
	}
	return nil
}

// Resolve each slice on its primary. All directed COW dependencies are
// co-placed there. The requesting node need not hold any of those bytes.
func (s *Server) cowTopologyPage(ctx context.Context, bucket volume.ID, after *volume.ObjectID, limit int, local bool, g *cowTopologySnapshot, pm *placementImage) ([]volume.ObjectRecord, volume.ObjectID, bool, error) {
	var next volume.ObjectID
	if err := ctx.Err(); err != nil {
		return nil, next, false, err
	}
	rows := []client.RangeEntry{{}}
	if s.controller != nil {
		rows = pm.bucketEntries(client.ID(bucket))
		if len(rows) == 0 {
			return nil, next, false, fail(503, "clone placement unavailable")
		}
	}
	var out []volume.ObjectRecord
	for _, row := range rows {
		end, last, err := client.RangeEnd(row.Start, row.PrefixBits)
		if err != nil {
			return nil, next, false, err
		}
		if after != nil && !last && bytes.Compare(after[:], end[:]) >= 0 {
			continue
		}
		var owner client.ID
		if s.controller != nil {
			if len(row.Locations) == 0 || row.Locations[0].Node == (client.ID{}) || row.State == 4 || row.State == 5 {
				return nil, next, false, fail(503, "clone owner unavailable")
			}
			owner = row.Locations[0].Node
		}
		if local && !s.cowLocal(owner) {
			continue
		}
		cursor := after
		if cursor == nil || bytes.Compare(cursor[:], row.Start[:]) < 0 {
			cursor = beforeSlice(volume.ObjectID(row.Start))
		}
		if !last && cursor != nil && *cursor == *beforeSlice(volume.ObjectID(end)) {
			continue
		}
		remaining := limit - len(out)
		if remaining == 0 {
			return out, next, true, nil
		}
		var page []volume.ObjectRecord
		var more bool
		if s.cowLocal(owner) {
			page, next, more, err = s.localCowPage(ctx, bucket, cursor, remaining, g, row)
		} else {
			page, next, more, err = s.remoteCowPage(ctx, bucket, cursor, remaining, g, row)
		}
		if err != nil {
			return nil, next, false, err
		}
		out = append(out, page...)
		if more {
			return out, next, true, nil
		}
		if !last {
			next = *beforeSlice(volume.ObjectID(end))
		}
	}
	return out, next, false, nil
}

func (s *Server) remoteCowPage(ctx context.Context, bucket volume.ID, after *volume.ObjectID, limit int, g *cowTopologySnapshot, row client.RangeEntry) ([]volume.ObjectRecord, volume.ObjectID, bool, error) {
	var next volume.ObjectID
	proof, err := g.proof(bucket)
	if err != nil {
		return nil, next, false, err
	}
	e := client.Encoder{}
	e.ID(client.ID(bucket))
	if after != nil {
		next = *after
	}
	e.B = append(e.B, next[:]...)
	e.Bool(after != nil)
	e.U32(uint32(limit))
	e.B = append(e.B, row.Start[:]...)
	e.U16(row.PrefixBits)
	e.U64(row.OwnerEpoch)
	e.B = append(e.B, proof[:]...)
	body, err := s.cowCall(ctx, row.Locations[0].Node, peerCowInventory, e.B)
	if err != nil {
		return nil, next, false, err
	}
	d := client.Decoder{B: body}
	more := d.Bool()
	copy(next[:], d.Take(32))
	var page []volume.ObjectRecord
	for n := d.Count(uint64(limit)); n > 0; n-- {
		key, info := decodeRangeInfo(&d)
		if key.Bucket != bucket || !(rangePlan{Moving: row}).contains(key.Object) || after != nil && bytes.Compare(key.Object[:], after[:]) <= 0 {
			return nil, next, false, client.ErrProtocol
		}
		page = append(page, volume.ObjectRecord{Key: key, Info: info})
		after = &page[len(page)-1].Key.Object
	}
	if d.Done() != nil || more && (!(rangePlan{Moving: row}).contains(next) || after != nil && bytes.Compare(next[:], after[:]) < 0) {
		return nil, next, false, client.ErrProtocol
	}
	return page, next, more, nil
}

func (s *Server) cowPeerInventory(ctx context.Context, m client.Message, bucket volume.ID, object volume.ObjectID, d *client.Decoder) ([]byte, error) {
	if bucket == systemBucket {
		return nil, ErrBucketForbidden
	}
	hasAfter := d.Bool()
	limit := d.U32()
	var start client.ObjectID
	copy(start[:], d.Take(32))
	bits, epoch := d.U16(), d.U64()
	var proof [32]byte
	copy(proof[:], d.Take(32))
	if m.Opcode != peerCowInventory || d.Done() != nil || limit == 0 || limit > 1000 {
		return nil, client.ErrProtocol
	}
	pm := s.placement.Load()
	row, ok := pm.lookup(client.ID(bucket), start)
	if !ok || row.Start != start || row.PrefixBits != bits || row.OwnerEpoch != epoch || len(row.Locations) == 0 || !s.cowLocal(row.Locations[0].Node) {
		return nil, fail(503, "clone slice changed")
	}
	g, err := s.cowTopology()
	if err != nil {
		return nil, err
	}
	if now, e := g.proof(bucket); e != nil || now != proof {
		return nil, fail(503, "clone graph changed")
	}
	var after *volume.ObjectID
	if hasAfter {
		after = &object
	}
	page, next, more, err := s.localCowPage(ctx, bucket, after, int(limit), g, row)
	if err != nil {
		return nil, err
	}
	if pm != s.placement.Load() {
		return nil, fail(503, "clone placement changed")
	}
	e := client.Encoder{}
	e.Bool(more)
	e.B = append(e.B, next[:]...)
	e.V(uint64(len(page)))
	for _, r := range page {
		encodeRangeInfo(&e, r.Key, r.Info)
	}
	return e.B, nil
}

func (s *Server) cowPhysicalSlice(ctx context.Context, bucket volume.ID, after *volume.ObjectID, limit int, row client.RangeEntry) ([]volume.ObjectID, bool, error) {
	b, err := s.Bucket(bucket)
	if err != nil {
		return nil, false, err
	}
	pm := s.placement.Load()
	var stores []*volume.Volume
	if s.controller != nil {
		actual, ok := pm.lookup(client.ID(bucket), row.Start)
		if !ok || actual.Start != row.Start || actual.PrefixBits != row.PrefixBits || len(actual.Locations) == 0 || !s.cowLocal(actual.Locations[0].Node) || actual.State == 4 || actual.State == 5 {
			return nil, false, fail(503, "clone slice changed")
		}
		if id := actual.Locations[0].Volume; id != (client.ID{}) {
			s.mu.RLock()
			v := s.volumes[id.String()]
			if v != nil && !v.config.System {
				stores = []*volume.Volume{v.store}
			}
			s.mu.RUnlock()
			if len(stores) == 0 {
				return nil, false, fail(503, "clone volume unavailable")
			}
		}
	}

	seen := map[volume.ObjectID]bool{}
	if stores == nil {
		stores = b.allVolumes()
	}
	for _, v := range stores {
		// A fresh clone destination has no records, including tombstones.
		totals, known, err := v.QueryAccountingRange(volume.AccountingRange{Bucket: bucket})
		if err != nil {
			return nil, false, err
		}
		if known && totals.Ordinary.Records == 0 && totals.Imported.Records == 0 {
			continue
		}

		h, err := openUsageReadContext(ctx, v)
		if err != nil {
			return nil, false, err
		}
		page, err := h.ScanBucketObjectsContext(ctx, bucket, after, int(limit)+1)
		h.Close()
		if err != nil {
			return nil, false, err
		}
		for _, r := range page {
			if (rangePlan{Moving: row}).contains(r.Key.Object) {
				seen[r.Key.Object] = true
			}
		}
	}
	// A page spanning a partial owner cut cannot certify absence at OLD.
	// Retry the slice once the shared map reflects the handoff.
	if s.scopes != nil {
		if a := s.scopes.activity.Load(); a != nil {
			for _, tx := range a.keys[bucket] {
				if tx.plan.Source != tx.plan.Target && !tx.plan.ReplicaAdd && !tx.plan.ReplicaRelocate && tx.published.Load() != nil && (tx.plan.contains(volume.ObjectID(row.Start)) || (rangePlan{Moving: row}).contains(volume.ObjectID(tx.plan.Moving.Start))) {
					return nil, false, fail(503, "clone slice changing owners")
				}
			}
		}
	}
	if s.placement.Load() != pm {
		return nil, false, fail(503, "clone placement changed during inventory")
	}
	ids := make([]volume.ObjectID, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sortCowIDs(ids)
	more := len(ids) > int(limit)
	if more {
		ids = ids[:limit]
	}
	return ids, more, nil
}
func (s *Server) localCowPage(ctx context.Context, bucket volume.ID, after *volume.ObjectID, limit int, g *cowTopologySnapshot, row client.RangeEntry) ([]volume.ObjectRecord, volume.ObjectID, bool, error) {
	// Enumeration and resolution must follow the same directed read edges.
	// Lifetime edges also contain descendants with private, invisible keys.
	store := cowServerObjects{server: s, metadata: true, readReplica: true, topology: g}
	seen := map[volume.ObjectID]bool{}
	more := false
	for _, peer := range cowGraph(g.readPeers).component(bucket) {
		if err := ctx.Err(); err != nil {
			return nil, volume.ObjectID{}, false, err
		}
		page, extra, err := s.cowPhysicalSlice(ctx, peer, after, limit, row)
		if err != nil {
			return nil, volume.ObjectID{}, false, err
		}
		more = more || extra
		for _, id := range page {
			seen[id] = true
		}
	}
	ids := make([]volume.ObjectID, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sortCowIDs(ids)
	if len(ids) > limit {
		ids = ids[:limit]
		more = true
	}
	var next volume.ObjectID
	var out []volume.ObjectRecord
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, next, false, err
		}
		next = id
		snapshot, err := g.graph.resolve(ctx, store, bucket, id, map[volume.ID]bool{})
		if err != nil {
			return nil, next, false, err
		}
		if snapshot != nil && !snapshot.Info.Deleted {
			out = append(out, volume.ObjectRecord{Key: volume.Key{Bucket: bucket, Object: id}, Info: snapshot.Info})
		}
		snapshot.close()
	}
	return out, next, more, nil
}
