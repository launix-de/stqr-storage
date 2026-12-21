// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"github.com/launix-de/stqr-storage/client"
	"time"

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
	out, next, more, err := s.cowTopologyPage(ctx, bucket, after, limit, local, g, s.placement.Load(), volume.ObjectID{})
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
	if now != proof {
		return nil, next, false, fail(503, "clone graph changed during inventory")
	}
	return out, next, more, nil
}
func (b *Bucket) cowLogicalUsage() (uint64, error) { return b.cowLogicalUsageContext(b.server.ctx) }
func (b *Bucket) cowLogicalUsageContext(ctx context.Context) (uint64, error) {
	return b.server.cowUsage(ctx, b.ID(), nil, volume.ObjectID{}, true, nil)
}

// Count a single logical read view. A planned catalog already pins its graph.
// A live inventory checks its read ancestors once across the complete walk.
func (s *Server) cowUsage(ctx context.Context, bucket volume.ID, after *volume.ObjectID, end volume.ObjectID, local bool, view *systemView) (uint64, error) {
	g, err := s.cowTopology()
	placement := s.placement.Load()
	if view != nil {
		g = buildCowTopology(view.descriptions)
		err, placement = g.err, view.placement
	}
	if err != nil {
		return 0, err
	}
	proof, err := g.logicalReadProof(bucket)
	if err != nil {
		return 0, err
	}
	var used uint64
	for {
		page, next, more, err := s.cowTopologyPage(ctx, bucket, after, 128, local, g, placement, end)
		if err != nil {
			return 0, cowStorageError(err)
		}
		for _, r := range page {
			used, err = checkedUserQuotaSum(used, r.Info.Length)
			if err != nil {
				return 0, err
			}
		}
		if !more {
			break
		}
		after = &next
		if local && view == nil {
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-time.After(time.Millisecond):
			}
		}
	}
	if view == nil {
		current, err := s.cowTopology()
		if err != nil {
			return 0, err
		}
		if now, err := current.logicalReadProof(bucket); err != nil || now != proof {
			return 0, fail(503, "clone ancestry changed during inventory")
		}
	}
	return used, nil
}

func (s *Server) cowTopologyPage(ctx context.Context, bucket volume.ID, after *volume.ObjectID, limit int, local bool, g *cowTopologySnapshot, placement *placementImage, end volume.ObjectID) ([]volume.ObjectRecord, volume.ObjectID, bool, error) {
	// Enumeration and resolution must follow the same directed read edges.
	// Lifetime edges also contain descendants with private, invisible keys.
	store := cowServerObjects{server: s, metadata: true, readReplica: true, topology: g}
	seen := map[volume.ObjectID]bool{}
	more := false
	for _, peer := range cowGraph(g.readPeers).component(bucket) {
		if err := ctx.Err(); err != nil {
			return nil, volume.ObjectID{}, false, err
		}
		page, extra, err := s.cowPhysicalPage(ctx, peer, after, limit)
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
		if end != (volume.ObjectID{}) && bytes.Compare(id[:], end[:]) >= 0 {
			more = false
			break
		}
		if err := ctx.Err(); err != nil {
			return nil, next, false, err
		}
		next = id
		if local {
			owner := client.ID{}
			if s.controller != nil {
				entry, known := placement.lookup(client.ID(bucket), client.ObjectID(id))
				if !known || len(entry.Locations) == 0 {
					return nil, next, false, fail(503, "prospective clone owner unavailable")
				}
				owner = entry.Locations[0].Node
			}
			if !s.cowLocal(owner) {
				continue
			}
		}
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
