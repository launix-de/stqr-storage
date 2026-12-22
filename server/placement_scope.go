// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// A placement-only generation can advance independently of the system
// catalog. The range journal already persists the individual CUR changes,
// reservations and release proofs. Retain the solver's exact NEXT alongside
// them until all participants have installed those changes.
const (
	scopePrepared uint8 = iota + 1
	scopeLive
	scopeDone
)

type scopeDecision struct {
	Group                   string
	Epoch, Mask             uint64
	ID, Parent, Coordinator client.ID
	Members                 []client.ID
	Before, Next            []client.MapPatch
	Stage                   uint8
	image                   *placementImage
}

func (r *rangeManager) scoped(group string) *scopeDecision {
	v, ok := r.scopeHeads.Load(group)
	if !ok || v.(*scopeDecision).Stage == scopeDone {
		return nil
	}
	return v.(*scopeDecision)
}
func (r *rangeManager) groupCoordinator(view *systemView, group string) client.ID {
	if d := r.scoped(group); d != nil {
		return d.Coordinator
	}
	return view.manifest.Coordinators[group]
}
func (r *rangeManager) hasScoped(claim *controlClaim) bool {
	busy := false
	r.scopeHeads.Range(func(_, v any) bool {
		d := v.(*scopeDecision)
		if d.Stage != scopeDone {
			busy = claim == nil || claim.GlobalBarrier || claim.addsMembers() || slices.ContainsFunc(d.Next, func(p client.MapPatch) bool { return r.server.blocksPlacement(*claim, p.Bucket) })
		}
		return !busy
	})
	return busy
}
func (r *rangeManager) startScope(ctx context.Context, group string, members []client.ID, intent *generationIntent) error {
	view := intent.base
	next := map[client.ID][]client.RangeEntry{}
	if err := r.server.controller.applyTargets(view, view.groupImage, intent, next); err != nil {
		return err
	}
	if len(next) == 0 {
		return nil
	}
	d := &scopeDecision{Group: group, ID: client.ID(client.NewRequestID()), Coordinator: r.node, Members: members, Stage: scopePrepared}
	d.Epoch = view.manifest.Membership.Epoch
	d.Mask = view.groupImage.effective[group]
	if prev, ok := r.scopeHeads.Load(group); ok {
		old := prev.(*scopeDecision)
		if d.Epoch == old.Epoch && old.Mask == d.Mask {
			d.Parent = old.ID
		}
	}
	for _, patch := range view.patches {
		if rows, ok := next[patch.Bucket]; ok {
			patch.Entries = intent.current.bucketEntries(patch.Bucket)
			d.Before = append(d.Before, patch)
			patch.Entries = rows
			d.Next = append(d.Next, patch)
		}
	}
	if len(next) != len(d.Next) || view != r.server.currentSystem.Load() || intent.current != r.server.placement.Load() {
		return errControlConflict
	}
	if len(members) > 1 {
		wire, err := json.Marshal(pgRebuildStateRequest{Scope: d})
		if err != nil || len(wire) > client.MaxMessage-256 {
			return fail(503, "placement decision exceeds peer message budget")
		}
	}
	if err := r.acceptScope(r.node, d); err != nil {
		return err
	}
	return r.publishScope(ctx, d)
}

// Persist locally before sending. Advance locally last so a lost response
// or coordinator restart repeats the same stage with the original electorate.
func (r *rangeManager) publishScope(ctx context.Context, d *scopeDecision) error {
	msg := *d
	if msg.Stage == scopeLive {
		msg.Stage = scopeDone
	}
	for ; msg.Stage <= scopeDone; msg.Stage++ {
		if msg.Stage != scopePrepared {
			msg.Next, msg.Before = nil, nil
		}
		for _, node := range msg.Members {
			if node != r.node {
				if _, err := r.pgCall(ctx, node, peerPGRebuildState, pgRebuildStateRequest{Scope: &msg}); err != nil {
					return err
				}
			}
		}
		if err := r.acceptScope(r.node, &msg); err != nil {
			return err
		}
		if msg.Stage == scopeLive && d.Stage == scopePrepared {
			return nil
		}
	}
	return nil
}
func (r *rangeManager) acceptScope(actor client.ID, d *scopeDecision) error {
	if actor != d.Coordinator || d.Group == "" || d.ID == (client.ID{}) || len(d.Next) != len(d.Before) || (d.Stage == scopePrepared) != (len(d.Next) > 0) || !hasControlNode(d.Members, actor) || !hasControlNode(d.Members, r.node) || d.Stage < scopePrepared || d.Stage > scopeDone {
		return client.ErrProtocol
	}
	s := r.server
	view := s.currentSystem.Load()
	if view == nil || d.Epoch != view.manifest.Membership.Epoch || d.Mask != view.groupImage.effective[d.Group] {
		return errControlConflict
	}
	if d.Stage == scopePrepared {
		if _, err := buildPlacement(d.Next); err != nil {
			return err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if view != s.currentSystem.Load() {
		return errControlConflict
	}
	var parent client.ID
	var bound *scopeDecision
	if prev, ok := r.scopeHeads.Load(d.Group); ok {
		old := prev.(*scopeDecision)
		if old.ID == d.ID {
			if old.Coordinator != actor || old.Parent != d.Parent || !equalIDs(old.Members, d.Members) {
				return errControlConflict
			}
			if old.Stage == scopeDone {
				return nil
			}
			if d.Stage == scopePrepared && (!reflect.DeepEqual(old.Before, d.Before) || !reflect.DeepEqual(old.Next, d.Next)) {
				return errControlConflict
			}
			if old.Stage >= d.Stage {
				return nil
			}
			bound = old
			if old.Stage+1 != d.Stage {
				return errControlConflict
			}
		} else if old.Stage != scopeDone {
			return errControlConflict
		}
		if old.Epoch == d.Epoch && old.Mask == d.Mask {
			parent = old.ID
		}
	}
	cur := s.placement.Load()
	if d.Stage == scopePrepared {
		if d.Parent != parent {
			return errControlConflict
		}
		for i, p := range d.Before {
			if s.controlBusy(p.Bucket, func(claim controlClaim, id client.ID) bool {
				return claim.GlobalBarrier || claim.addsMembers() || s.blocksPlacement(claim, id)
			}) {
				return errControlConflict
			}
			if p.Bucket != d.Next[i].Bucket || p.Membership != d.Epoch || d.Next[i].Membership != d.Epoch || !reflect.DeepEqual(p.Entries, cur.bucketEntries(p.Bucket)) {
				return errControlConflict
			}
			b, err := s.Bucket(volume.ID(p.Bucket))
			if err != nil {
				return err
			}
			desc := b.storageDescription()
			members, err := r.placementMembers(desc)
			if err != nil || !equalIDs(members, d.Members) || desc.Policy.PlacementGroup != d.Group || desc.DesiredPolicy != nil || desc.CloneDetach || desc.State == BucketDeleting || len(view.next.bucketEntries(p.Bucket)) != 0 {
				return errControlConflict
			}
			for _, row := range d.Next[i].Entries {
				if row.PolicyVersion != desc.Policy.Version || !s.validGoal(desc.Policy, view.manifest.Membership, view.groupImage, row) {
					return errControlConflict
				}
			}
		}
	} else if bound == nil {
		return errControlConflict
	}
	if d.Stage == scopeDone {
		for _, p := range bound.Next {
			for _, row := range p.Entries {
				old, ok := cur.lookup(p.Bucket, row.Start)
				if !ok || old.Start != row.Start || old.PrefixBits != row.PrefixBits || !slices.Equal(old.Locations, row.Locations) {
					return errControlConflict
				}
			}
			for _, t := range r.activeBucketLocked(volume.ID(p.Bucket)) {
				if r.active(t) {
					return errControlConflict
				}
			}
		}
	}
	if _, err := r.persist(rangeScopedDecision, rangeEvent{Scope: d}); err != nil {
		return err
	}
	if d.Stage == scopeLive {
		r.needRebuild.Store(true)
		r.signalRebuild()
	}
	return nil
}

// Explicit membership replacement retires the previous electorate. A
// transport timeout cannot enter this path. Range decisions and their
// capacity obligations remain in the ordinary transaction journal.
func (r *rangeManager) staleScope(epoch uint64) *scopeDecision {
	var stale *scopeDecision
	r.scopeHeads.Range(func(_, v any) bool {
		d := v.(*scopeDecision)
		if d.Stage != scopeDone && d.Epoch < epoch {
			stale = d
			return false
		}
		return true
	})
	return stale
}

func (r *rangeManager) restoreScope(d *scopeDecision, retired uint64) error {
	if retired != 0 && d != nil {
		prior := r.scoped(d.Group)
		if prior == nil || prior.ID != d.ID || prior.Epoch >= retired {
			return volume.ErrCorrupt
		}
		for _, patch := range prior.Next {
			r.scopeBuckets.Delete(patch.Bucket)
		}
		r.scopeHeads.Delete(d.Group)
		return nil
	}
	if d == nil || d.Stage < scopePrepared || d.Stage > scopeDone {
		return volume.ErrCorrupt
	}
	if d.Stage != scopePrepared {
		prior := r.scoped(d.Group)
		if prior == nil || prior.ID != d.ID || prior.Stage+1 != d.Stage {
			return volume.ErrCorrupt
		}
		d.Next, d.Before = prior.Next, prior.Before
	}
	if len(d.Next) == 0 {
		return volume.ErrCorrupt
	}
	if d.Stage == scopeLive {
		image, err := buildPlacement(d.Next)
		if err != nil {
			return err
		}
		d.image = image
		for _, p := range d.Next {
			r.scopeBuckets.Store(p.Bucket, d)
		}
	} else if d.Stage == scopeDone {
		for _, p := range d.Next {
			r.scopeBuckets.Delete(p.Bucket)
		}
		d.Next, d.Before = nil, nil
	}
	r.scopeHeads.Store(d.Group, d)
	return nil
}
