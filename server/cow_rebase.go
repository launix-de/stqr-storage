// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type cowRebasePlan struct {
	parent   volume.ID
	children []volume.ID
	actor    string
}

// Directed inheritance is a tree at each namespace. Removing M from P->M->C
// needs only M's physical delta in C, then the reciprocal P->C edge. An
// undirected/transitioning/incompatible neighborhood retains the full detach
// path. No object payload or global inventory is inspected to classify a plan.
func (s *Server) cowDeletionRebasePlan(d BucketDescription) (cowRebasePlan, bool) {
	var plan cowRebasePlan
	parentDeleting := false
	if d.State != BucketDeleting || d.DeletionComplete || d.CloneDetach || d.DesiredPolicy != nil || len(d.ClonePeers) == 0 {
		return plan, false
	}
	for _, edge := range d.ClonePeers {
		id, err := bucketID(edge.Bucket)
		if err != nil {
			return plan, false
		}
		b, err := s.Bucket(id)
		if err != nil {
			return plan, false
		}
		neighbor := b.storageDescription()
		if neighbor.CloneDetach || neighbor.DesiredPolicy != nil || !cowSameStorage(d.Policy, neighbor.Policy) {
			return plan, false
		}
		if neighbor.State == BucketDeleting {
			// A deleted leaf can sever its edge to a deleted parent: no
			// surviving reader needs the leaf's data. Do not reparent a live
			// child through a deleting namespace.
			if edge.Direction != "parent" {
				return plan, false
			}
			parentDeleting = true
		}
		switch edge.Direction {
		case "parent":
			if plan.parent != (volume.ID{}) {
				return plan, false
			}
			plan.parent = id
		case "child":
			plan.children = append(plan.children, id)
		default:
			return plan, false
		}
	}
	if parentDeleting && len(plan.children) != 0 {
		return plan, false
	}
	for i := len(d.Receipts) - 1; i >= 0; i-- {
		if d.Receipts[i].Opcode == client.BucketDelete {
			plan.actor = d.Receipts[i].Actor
			break
		}
	}
	return plan, plan.parent == (volume.ID{}) || len(plan.children) == 0 || plan.actor != ""
}

func (p cowRebasePlan) endpoints(bucket volume.ID) []volume.ID {
	ids := []volume.ID{bucket}
	if p.parent != (volume.ID{}) {
		ids = append(ids, p.parent)
	}
	return append(ids, p.children...)
}

func (s *Server) cowRebaseStep(ctx context.Context, bucket volume.ID, g *cowTopologySnapshot, proof [32]byte, plan cowRebasePlan) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	ctx = context.WithValue(ctx, cowProofKey{}, proof)
	s.cow.mu.Lock()
	progress := s.cow.detaches[bucket]
	s.cow.mu.Unlock()
	if progress.proof != proof || !progress.rebase {
		progress = cowDetachProgress{proof: proof, rebase: true}
	}
	// Only surviving children need preimages. For a directed leaf the
	// catalog cut is sufficient. Physical reclamation follows separately.
	var ids []volume.ObjectID
	var more bool
	var err error
	if len(plan.children) != 0 {
		ids, more, err = s.cowPhysicalPage(ctx, bucket, progress.after, 32)
		if err != nil {
			return false, err
		}
	}
	store := cowServerObjects{server: s, topology: g}
	metadata := cowServerObjects{server: s, metadata: true}
	for _, object := range ids {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var source *cowSnapshot
		for _, child := range plan.children {
			own, err := metadata.capture(ctx, child, object)
			if err != nil {
				source.close()
				return false, err
			}
			if own != nil {
				own.close()
				continue
			}
			if source == nil {
				source, err = store.capture(ctx, bucket, object)
				if err != nil {
					return false, err
				}
				if source == nil {
					break // A physical shadow is not an authoritative delta.
				}
			}
			if !g.inherits(child, source.Info) {
				continue
			}
			if err := store.materialize(ctx, child, object, source); err != nil {
				source.close()
				return false, err
			}
		}
		source.close()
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
	build := func(target *Server) error { return target.publishCowRebase(bucket, proof, plan) }
	if s.controller == nil {
		// Never invoke a create-if-absent mutation while holding opMu here.
		// Verification only captures present records and confirms finite cuts.
		s.opMu.Lock()
		err = s.verifyCowRebase(ctx, bucket, plan)
		if err == nil {
			err = build(s)
		}
		s.opMu.Unlock()
	} else {
		frozen := make([]client.ID, 0, len(plan.children)+2)
		for _, id := range plan.endpoints(bucket) {
			frozen = append(frozen, client.ID(id))
		}
		_, _, err = s.controller.change(ctx, nil, func() (*adminDraft, error) {
			if err := s.requireDirectedCOWCompatibility(ctx); err != nil {
				return nil, err
			}
			// ALL Reserve has drained affected writes and placement changes.
			// Start at zero: the advisory warm cursor cannot certify coverage.
			if err := s.verifyCowRebase(ctx, bucket, plan); err != nil {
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
		}, frozen...)
	}
	s.cow.mu.Lock()
	delete(s.cow.detaches, bucket) // Any failure safely restarts the delta scan.
	s.cow.mu.Unlock()
	return err == nil, err
}

// No payload materialization occurs at this boundary. A missed delta leaves
// the old graph in place and retries the bounded copy on the next tick. Existing
// child records, including accepted writes and tombstones, must be confirmed
// before the only previous backing namespace may be freed.
func (s *Server) verifyCowRebase(ctx context.Context, bucket volume.ID, plan cowRebasePlan) error {
	if len(plan.children) == 0 {
		return ctx.Err()
	}
	g, err := s.cowTopology()
	if err != nil {
		return err
	}
	metadata := cowServerObjects{server: s, metadata: true}
	var after *volume.ObjectID
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		ids, more, err := s.cowPhysicalPage(ctx, bucket, after, 128)
		if err != nil {
			return err
		}
		for _, object := range ids {
			source, err := metadata.capture(ctx, bucket, object)
			if err != nil {
				return err
			}
			if source == nil {
				continue
			}
			source.close()
			for _, child := range plan.children {
				if !g.inherits(child, source.Info) {
					continue
				}
				own, err := metadata.capture(ctx, child, object)
				if err != nil {
					return err
				}
				if own == nil {
					return fail(503, "COW rebase delta is not yet preserved")
				}
				own.close()
			}
		}
		if !more {
			break
		}
		next := ids[len(ids)-1]
		after = &next
	}
	for _, child := range plan.children {
		// Batch confirmation using clone's existing ALL-member native barrier.
		// Required ALL replica publication is already durable. This also fences
		// the primary's accepted cut without per-object confirmations chasing
		// unrelated newer volume generations. Never rely on later M cleanup
		// incidentally checkpointing a co-located child volume.
		if err := s.cowSync(ctx, child); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (s *Server) publishCowRebase(bucket volume.ID, proof [32]byte, plan cowRebasePlan) error {
	g, err := s.cowTopology()
	if err != nil {
		return err
	}
	current, err := g.proof(bucket)
	if err != nil || current != proof {
		return fail(503, "COW rebase topology changed")
	}
	middle, err := s.Bucket(bucket)
	if err != nil {
		return err
	}
	now, ok := s.cowDeletionRebasePlan(middle.Describe())
	if !ok || now.parent != plan.parent || !slices.Equal(now.children, plan.children) || now.actor != plan.actor {
		return fail(503, "COW rebase neighborhood changed")
	}
	changes := make(map[volume.ID]BucketDescription)
	for _, id := range plan.endpoints(bucket) {
		b, err := s.Bucket(id)
		if err != nil {
			return err
		}
		d := b.Describe()
		if id == bucket {
			d.ClonePeers, d.CloneDetach = nil, false
		} else {
			d.ClonePeers = slices.DeleteFunc(d.ClonePeers, func(edge BucketClonePeer) bool { return edge.Bucket == bucket.String() })
		}
		changes[id] = d
	}
	if plan.parent != (volume.ID{}) {
		parent := changes[plan.parent]
		for _, id := range plan.children {
			link, err := volume.NewID()
			if err != nil {
				return err
			}
			child := changes[id]
			parent.ClonePeers = append(parent.ClonePeers, BucketClonePeer{Generation: g.inheritedBefore[bucket], Bucket: id.String(), Link: link.String(), Direction: "child"})
			child.ClonePeers = append(child.ClonePeers, BucketClonePeer{Generation: g.inheritedBefore[bucket], Bucket: plan.parent.String(), Link: link.String(), Direction: "parent"})
			// New edges need paired lifetime-sharing evidence. Retain every old
			// receipt as well, so removing M cannot erase historical dependants.
			e := client.Encoder{}
			e.ID(client.ID(plan.parent))
			e.ID(client.ID(id))
			digest := sha256.New()
			digest.Write([]byte(plan.actor))
			digest.Write([]byte{byte(client.BucketClone & 255), byte(client.BucketClone >> 8)})
			digest.Write(e.B)
			receipt := BucketReceipt{ID: link.String(), Actor: plan.actor, Opcode: client.BucketClone, Status: 200, Digest: hex.EncodeToString(digest.Sum(nil))}
			parent.Receipts = append(parent.Receipts, receipt)
			child.Receipts = append(child.Receipts, receipt)
			changes[id] = child
		}
		changes[plan.parent] = parent
	}
	after := slices.Clone(s.bucketSnapshots())
	for i, d := range after {
		id, _ := bucketID(d.ID)
		if replacement, ok := changes[id]; ok {
			after[i] = replacement
		}
	}
	if _, err := cowGraphDescriptions(after); err != nil {
		return err
	}
	batch := make([]BucketDescription, 0, len(changes))
	for _, id := range plan.endpoints(bucket) {
		batch = append(batch, changes[id])
	}
	preserved := s.captureKnownUserQuotaViews()
	if err := s.buckets.saveBatch(batch); err != nil {
		return err
	}
	if !s.metadataPreview {
		s.restampPreservedUserQuotaViews(preserved, bucket)
	}
	return nil
}
