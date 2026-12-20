// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// The ordered cursor covers holes as well as records. Only writes that
// jumped ahead of it need individual entries. Published cuts are immutable.
type keyCut struct {
	Through volume.ObjectID
	Ahead   []volume.ObjectID
	Used    uint64
}

func (c *keyCut) owns(k volume.ObjectID) bool {
	if c == nil {
		return false
	}
	if bytes.Compare(k[:], c.Through[:]) <= 0 {
		return true
	}
	for _, a := range c.Ahead {
		if a == k {
			return true
		}
	}
	return false
}
func (c *keyCut) advances(t *rangeTxn) bool {
	if c == nil || !t.plan.contains(c.Through) || len(c.Ahead) > 256 || t.aborted || t.forceRetired || t.decision != nil || t.plan.ram() || t.plan.Source == t.plan.Target || t.plan.ReplicaAdd || t.plan.ReplicaRelocate || t.plan.ReplicaRemove || t.plan.ReplicaPromote || t.plan.PolicyOnly {
		return false
	}
	for _, a := range c.Ahead {
		if !t.plan.contains(a) || bytes.Compare(a[:], c.Through[:]) <= 0 {
			return false
		}
	}
	if t.cut != nil {
		if bytes.Compare(c.Through[:], t.cut.Through[:]) <= 0 {
			return false
		}
		for _, a := range t.cut.Ahead {
			if !c.owns(a) {
				return false
			}
		}
	}
	return true
}

type keyRoute struct {
	plan *rangePlan
	cut  *keyCut
}

func (s *Server) keyOwner(bucket volume.ID, k volume.ObjectID) *rangePlan {
	if s.scopes != nil {
		if a := s.scopes.activity.Load(); a != nil {
			for _, route := range a.keys[bucket] {
				if route.plan.contains(k) && route.cut.owns(k) {
					return route.plan
				}
			}
		}
	}
	return nil
}

// MAP_GET continues to advertise the pair. Only this object's admission
// and temporary redirect use the effective volume, with the pair's epoch.
func (s *Server) objectPatch(bucket volume.ID, k volume.ObjectID) (client.MapPatch, bool) {
	patch, ok := s.routingPatch(bucket, k)
	if p := s.keyOwner(bucket, k); ok && p != nil {
		for _, e := range p.After.Entries {
			if e.Start == p.Moving.Start && e.PrefixBits == p.Moving.PrefixBits {
				patch.Entries[0].Locations = e.Locations
				break
			}
		}
	}
	return patch, ok
}

func (r *rangeManager) sendCut(ctx context.Context, p rangePlan, c *keyCut) error {
	e := rangeMessage(peerRangeState, p.id())
	e.B[0] = 3
	wire, err := json.Marshal(c)
	if err != nil {
		return err
	}
	_, err = r.call(ctx, p.Target, peerRangeState, append(e.B, wire...))
	return err
}

// Check the observation under the same short lease as local publication.
// No peer request or target checkpoint runs under the lease.
func (r *rangeManager) releaseKeys(ctx context.Context, p rangePlan, v *volume.Volume, seed *rangeAccountingSeed, c *keyCut) error {
	id := p.id()
	r.mu.Lock()
	t := r.txns[id]
	r.mu.Unlock()
	err := func() error {
		t.lease.Lock()
		defer t.lease.Unlock()
		if !v.AccountingRangeUnchanged(seed.token) {
			return volume.ErrBusy
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if !c.advances(t) || t.fencing || t.fenced {
			return errControlConflict
		}
		_, err := r.persist(rangeKeysReleased, rangeEvent{ID: id, Cut: c})
		return err
	}()
	if err != nil {
		return err
	}
	r.server.objectSubscriptions.resyncWhere(func(k volume.Key) bool {
		return client.ID(k.Bucket) == p.Before.Bucket && p.contains(k.Object) && c.owns(k.Object)
	})
	return r.sendCut(ctx, p, c)
}

func (r *rangeManager) receiveCut(id [32]byte, actor client.ID, wire []byte) error {
	var c keyCut
	if json.Unmarshal(wire, &c) != nil {
		return client.ErrProtocol
	}
	t, snap, err := r.snapshot(id)
	if err != nil || t.plan.Source != actor {
		return errControlConflict
	}
	if snap != nil {
		snap.mu.Lock()
		defer snap.mu.Unlock()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if t.cut != nil && bytes.Compare(t.cut.Through[:], c.Through[:]) >= 0 {
		return nil
	}
	if !c.advances(t) || snap != t.snapshot {
		return errControlConflict
	}
	_, err = r.persist(rangeKeysReleased, rangeEvent{ID: id, Cut: &c})
	if err == nil {
		t.checkCut = false
	}
	return err
}
