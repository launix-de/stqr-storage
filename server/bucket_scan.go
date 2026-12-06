// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"sort"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)


// Merge copies before excluding tombstones: a newer tombstone must hide an old
// live copy. Cursor progress includes tombstones and the zero object address.
type replicaScanKey struct{}

func (b *Bucket) scan(ctx context.Context, description BucketDescription, after *volume.ObjectID, limit int) ([]volume.ObjectRecord, volume.ObjectID, bool, error) {
	return b.scanPlacement(ctx, description, after, limit, b.server.placement.Load(), nil)
}

func (b *Bucket) scanPlacement(ctx context.Context, description BucketDescription, after *volume.ObjectID, limit int, placement *placementImage, exclude func(client.RangeEntry) bool, views ...*systemView) ([]volume.ObjectRecord, volume.ObjectID, bool, error) {
	merged := map[volume.ObjectID]volume.ObjectRecord{}
	visited := map[volume.ObjectID]bool{}
	view := b.server.currentSystem.Load()
	if len(views) > 0 {
		view = views[0]
	}
	stores := b.volumesFor(description)
	if description.DesiredPolicy != nil {
		desired := description
		desired.Policy = *description.DesiredPolicy
		seen := map[*volume.Volume]bool{}
		for _, store := range stores {
			seen[store] = true
		}
		for _, store := range b.volumesFor(desired) {
			if !seen[store] {
				stores = append(stores, store)
				seen[store] = true
			}
		}
	}
	if len(views) > 0 && view != nil {
		seen := map[volume.ID]bool{}
		for _, store := range stores {
			seen[store.Identity().VolumeID] = true
		}
		for _, origin := range view.manifest.VolumeRecoveries {
			if origin.Complete && origin.Target == b.server.control.ledger.node && origin.Before.Bucket == client.ID(b.ID()) {
				for _, id := range origin.Volumes {
					staged := b.server.recoveryVolumes[volume.ID(id)]
					if staged != nil && !seen[volume.ID(id)] {
						stores = append(stores, staged.store)
						seen[volume.ID(id)] = true
					}
				}
			}
		}
	}
	for _, v := range stores {
		if err := ctx.Err(); err != nil {
			return nil, volume.ObjectID{}, false, err
		}
		h, err := openUsageReadContext(ctx, v)
		if err != nil {
			return nil, volume.ObjectID{}, false, err
		}
		page, err := h.ScanBucketObjectsContext(ctx, b.ID(), after, limit+1)
		h.Close()
		if err != nil {
			return nil, volume.ObjectID{}, false, err
		}
		for _, r := range page {
			visited[r.Key.Object] = true
			if b.server.controller != nil {
				entry, known := placement.lookup(client.ID(b.ID()), client.ObjectID(r.Key.Object))
				owned := false
				for _, loc := range entry.Locations {
					if (loc.Role == 0 || ctx.Value(replicaScanKey{}) == true && loc.Role == 1) && loc.Node == b.server.control.ledger.node && entry.State != 4 && b.server.volumeAllowedForEntry(client.ID(b.ID()), entry, v.Identity().VolumeID, view) {
						owned = true
					}
				}
				if !known || !owned || exclude != nil && exclude(entry) {
					continue
				}
			}
			old, exists := merged[r.Key.Object]
			if exists && old.Info != r.Info {
				return nil, volume.ObjectID{}, false, fail(503, "inventory has conflicting physical copies")
			}
			if !exists {
				merged[r.Key.Object] = r
			}
		}
	}
	ids := make([]volume.ObjectID, 0, len(visited))
	for id := range visited {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return bytes.Compare(ids[i][:], ids[j][:]) < 0 })
	more := len(ids) > limit
	if more {
		ids = ids[:limit]
	}
	var next volume.ObjectID
	out := []volume.ObjectRecord{}
	for _, id := range ids {
		next = id
		if record, exists := merged[id]; exists && !record.Info.Deleted {
			out = append(out, record)
		}
	}
	return out, next, more, nil
}

// Read-only native inventory: no S3 names, no maintenance capability and no
// lexicographic key engine. Namespace frontends interpret their own records.
func (s *Server) executeObjectList(ctx context.Context, op *objectMutation, d *client.Decoder, p principal, runtime client.ID) ([]byte, int, error) {
	description, permission, err := op.bucket.authorizeObjectMetadata(p)
	if err != nil {
		return nil, 0, err
	}
	// Peer inventory carries one concrete permission, rechecked by the owner.
	// Never delegate READ for an append-only connection.
	if p.frontendPermission == 0 {
		p.frontendPermission = permission
	}
	var after *volume.ObjectID
	if d.Bool() {
		var id volume.ObjectID
		copy(id[:], d.Take(32))
		after = &id
	}
	limit := d.U32()
	if d.Done() != nil || limit == 0 || limit > 1000 {
		return nil, 0, fail(400, "invalid object scan")
	}
	var records []volume.ObjectRecord
	var next volume.ObjectID
	var more bool
	if len(description.ClonePeers) > 0 {
		records, next, more, err = s.cowLogicalPage(ctx, op.bucket.ID(), after, int(limit), false)
	} else {
		records, next, more, err = op.bucket.scanCluster(ctx, description, p, after, int(limit))
	}
	if err != nil {
		return nil, 0, err
	}
	e := client.Encoder{}
	e.U32(uint32(len(records)))
	for _, r := range records {
		e.B = append(e.B, r.Key.Object[:]...)
		objectRuntime := runtime
		if s.controller != nil {
			if entry, known := s.placement.Load().lookup(client.ID(op.bucket.ID()), client.ObjectID(r.Key.Object)); known {
				objectRuntime = entry.Runtime
			}
		}
		encodeObjectInfo(&e, r.Info, objectRuntime)
	}
	e.Bool(more)
	if more {
		e.B = append(e.B, next[:]...)
	}
	return e.B, 200, nil
}

// Metadata reads must observe cancellation even while another request owns the
// volume. No goroutine is left behind waiting for an uncancellable lock.
func openUsageReadContext(ctx context.Context, v *volume.Volume) (*volume.Handle, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		h, acquired, err := v.TryOpen(false)
		if err != nil || acquired {
			return h, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

func tryUsageRead(v *volume.Volume) (*volume.Handle, error) {
	h, acquired, err := v.TryOpen(false)
	if err == nil && !acquired {
		return nil, &metadataAdmissionWait{v}
	}
	return h, err
}
