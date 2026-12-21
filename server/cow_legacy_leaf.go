// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"slices"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// A legacy symmetric leaf can contribute values to its surviving neighbor,
// but removing it cannot interrupt a path between two other namespaces. Only
// physical records in the leaf can cease to be reachable after the unlink.
func (s *Server) cowLegacyDeletingLeaf(d BucketDescription) (volume.ID, bool) {
	if d.State != BucketDeleting || d.DeletionComplete || d.CloneDetach || d.DesiredPolicy != nil || len(d.ClonePeers) != 1 {
		return volume.ID{}, false
	}
	edge := d.ClonePeers[0]
	if edge.Direction != "" {
		return volume.ID{}, false
	}
	parent, err := bucketID(edge.Bucket)
	if err != nil {
		return volume.ID{}, false
	}
	b, err := s.Bucket(parent)
	if err != nil {
		return volume.ID{}, false
	}
	peer := b.storageDescription()
	if peer.State != BucketActive && peer.State != BucketLocked || peer.CloneDetach || peer.DesiredPolicy != nil || !cowSameStorage(d.Policy, peer.Policy) {
		return volume.ID{}, false
	}
	for _, reverse := range peer.ClonePeers {
		if reverse.Bucket == d.ID && reverse.Link == edge.Link && reverse.Direction == "" {
			return parent, true
		}
	}
	return volume.ID{}, false
}

func (s *Server) cowLegacyLeafStep(ctx context.Context, bucket, parent volume.ID, g *cowTopologySnapshot, proof [32]byte) (bool, error) {
	ctx = context.WithValue(ctx, cowProofKey{}, proof)
	s.cow.mu.Lock()
	progress := s.cow.detaches[bucket]
	s.cow.mu.Unlock()
	if progress.proof != proof || !progress.legacyLeaf {
		progress = cowDetachProgress{proof: proof, legacyLeaf: true}
	}
	ids, more, err := s.cowPhysicalPage(ctx, bucket, progress.after, 32)
	if err != nil {
		return false, err
	}
	store := cowServerObjects{server: s, topology: g}
	metadata := cowServerObjects{server: s, metadata: true}
	for _, object := range ids {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		own, err := metadata.capture(ctx, parent, object)
		if err != nil {
			return false, err
		}
		if own == nil {
			// The leaf's raw record is not necessarily the parent's value:
			// another symmetric neighbor may take precedence in resolution.
			snapshot, err := g.graph.resolve(ctx, store, parent, object, map[volume.ID]bool{})
			if err != nil {
				return false, err
			}
			if snapshot == nil {
				snapshot = &cowSnapshot{Info: volume.Info{Deleted: true}}
			}
			err = store.materialize(ctx, parent, object, snapshot)
			snapshot.close()
			if err != nil {
				return false, err
			}
		} else {
			own.close()
		}
		next := object
		progress.after = &next
		s.cow.mu.Lock()
		if s.cow.detaches == nil {
			s.cow.detaches = map[volume.ID]cowDetachProgress{}
		}
		s.cow.detaches[bucket] = progress
		s.cow.mu.Unlock()
	}
	if more {
		return false, nil
	}
	build := func(target *Server) error { return target.publishCowLegacyLeaf(bucket, parent, proof) }
	if s.controller == nil {
		s.opMu.Lock()
		err = s.verifyCowRebase(ctx, bucket, cowRebasePlan{children: []volume.ID{parent}})
		if err == nil {
			err = build(s)
		}
		s.opMu.Unlock()
	} else {
		_, _, err = s.controller.change(ctx, nil, func() (*adminDraft, error) {
			if err := s.requireDirectedCOWCompatibility(ctx); err != nil {
				return nil, err
			}
			// The warm cursor is advisory. Verify from the beginning with both
			// endpoints frozen, then confirm the surviving parent's records.
			if err := s.verifyCowRebase(ctx, bucket, cowRebasePlan{children: []volume.ID{parent}}); err != nil {
				return nil, err
			}
			s.opMu.Lock()
			preview, err := s.newAdminPreview()
			s.opMu.Unlock()
			if err != nil {
				return nil, err
			}
			draft := &adminDraft{server: preview, status: 200}
			if err := build(preview); err != nil {
				draft.close()
				return nil, err
			}
			return draft, nil
		}, client.ID(bucket), client.ID(parent))
	}
	s.cow.mu.Lock()
	delete(s.cow.detaches, bucket)
	s.cow.mu.Unlock()
	return err == nil, err
}

func (s *Server) publishCowLegacyLeaf(bucket, parent volume.ID, proof [32]byte) error {
	g, err := s.cowTopology()
	if err != nil {
		return err
	}
	current, err := g.proof(bucket)
	if err != nil || current != proof {
		return fail(503, "legacy clone topology changed")
	}
	leaf, err := s.Bucket(bucket)
	if err != nil {
		return err
	}
	if now, ok := s.cowLegacyDeletingLeaf(leaf.Describe()); !ok || now != parent {
		return fail(503, "legacy clone neighborhood changed")
	}
	other, err := s.Bucket(parent)
	if err != nil {
		return err
	}
	a, b := leaf.Describe(), other.Describe()
	a.ClonePeers, a.CloneDetach = nil, false
	b.ClonePeers = slices.DeleteFunc(b.ClonePeers, func(edge BucketClonePeer) bool { return edge.Bucket == a.ID })
	after := slices.Clone(s.bucketSnapshots())
	for i, d := range after {
		switch d.ID {
		case a.ID:
			after[i] = a
		case b.ID:
			after[i] = b
		}
	}
	if _, err := cowGraphDescriptions(after); err != nil {
		return err
	}
	preserved := s.captureKnownUserQuotaViews()
	if err := s.buckets.saveBatch([]BucketDescription{a, b}); err != nil {
		return err
	}
	if !s.metadataPreview {
		s.restampPreservedUserQuotaViews(preserved, bucket)
	}
	return nil
}
