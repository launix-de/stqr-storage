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
type cutCredit struct {
	ID      [32]byte
	Logical uint64
}

type keyCut struct {
	Family  []cutCredit `json:",omitempty"`
	done    chan struct{}
	failed  bool
	Through volume.ObjectID
	Ahead   []volume.ObjectID
	Used    uint64
	Quota   uint64 `json:",omitempty"`
	Boot    client.ID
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

// An explicit OLD pin excludes the destination from the source cohort.
// Both volumes then share one journal and need no peer acknowledgement.
func (p rangePlan) localMove() bool {
	return p.Source == p.Target && p.Before.Entries[0].Locations[0].Volume != (client.ID{}) && p.Before.Entries[0].Locations[0].Volume != client.ID(p.Volume)
}

func (p rangePlan) lastKey() volume.ObjectID {
	last := volume.ObjectID(p.Moving.Start)
	for bit := int(p.Moving.PrefixBits); bit < len(last)*8; bit++ {
		last[bit/8] |= 128 >> uint(bit%8)
	}
	return last
}

// A release covers the whole interval only when the ordered cursor reaches
// its end. An early write may already have handed off the last key alone.
func (t *rangeTxn) released() bool {
	return t.cut != nil && t.cut.Through == t.plan.lastKey()
}

func (t *rangeTxn) sourceClosed() bool { return t.fenced || t.released() }

func (c *keyCut) advances(t *rangeTxn) bool {
	if c == nil || !t.plan.contains(c.Through) || len(c.Ahead) > 256 || t.aborted || t.forceRetired || t.decision != nil {
		return false
	}
	p := t.plan
	if p.ram() && c.Boot == (client.ID{}) {
		return false
	}
	if c.Through != p.lastKey() && (p.ram() || p.Source == p.Target && !p.localMove() || p.ReplicaRemove || p.ReplicaPromote || p.PolicyOnly) {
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

func (s *Server) releasedPlan(bucket volume.ID, k volume.ObjectID) *rangePlan {
	if s.scopes != nil {
		if a := s.scopes.activity.Load(); a != nil {
			for _, route := range a.keys[bucket] {
				if route.plan.contains(k) && route.published.Load().owns(k) {
					return &route.plan
				}
			}
		}
	}
	return nil
}

// MAP_GET continues to advertise the pair. Only this object's admission
// and temporary redirect use the effective volume, with the pair's epoch.
func (s *Server) objectPatch(bucket volume.ID, k volume.ObjectID) (client.MapPatch, bool) {
	p := s.keyOwner(bucket, k)
	patch, ok := s.routingPatch(bucket, k)
	if ok && p != nil && patch.Entries[0].OwnerEpoch == p.Before.Entries[0].OwnerEpoch {
		for _, e := range p.After.Entries {
			if e.Start == p.Moving.Start && e.PrefixBits == p.Moving.PrefixBits {
				patch.Entries[0].Locations = e.Locations
				patch.Entries[0].PolicyVersion = e.PolicyVersion
				break
			}
		}
	}
	return patch, ok
}

func (r *rangeManager) sendCut(ctx context.Context, p rangePlan, c *keyCut) error {
	// Recovery must not advertise OLD as an independent copy. Complete the
	// header checkpoint without holding a key lease or fencing client I/O.
	if c.Through == p.lastKey() {
		if err := r.server.ensureVolumeAuthority(); err != nil {
			return err
		}
	}
	if p.Source == p.Target {
		return nil
	}
	e := rangeMessage(peerRangeState, p.id())
	e.B[0] = 3
	wire, err := json.Marshal(c)
	if err != nil {
		return err
	}
	_, err = r.call(ctx, p.Target, peerRangeState, append(e.B, wire...))
	return err
}

func (r *rangeManager) receiveCut(id [32]byte, actor client.ID, wire []byte) error {
	var c keyCut
	if json.Unmarshal(wire, &c) != nil {
		return client.ErrProtocol
	}
	t, snap, err := r.snapshot(id)
	if err != nil || t.plan.Source != actor || t.plan.ram() {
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
	if snap != t.snapshot {
		return errControlConflict
	}
	return r.recordCut(t, id, &c)
}

// A single journal event releases all namespaces needed to resolve this
// page. Both live admission and replay validate the entire event first.
func (r *rangeManager) cutMembers(t *rangeTxn, c *keyCut) []*rangeTxn {
	if !c.advances(t) || t.pending != nil || t.fenced {
		return nil
	}
	if len(c.Family) == 0 {
		return []*rangeTxn{t}
	}
	members := make([]*rangeTxn, 0, len(c.Family))
	seen := make(map[*rangeTxn]bool)
	for _, part := range c.Family {
		m := r.txns[part.ID]
		if m == nil || seen[m] || !c.advances(m) || m.pending != nil || m.fenced || m.plan.Source != t.plan.Source || m.plan.Target != t.plan.Target || m.plan.Moving.Start != t.plan.Moving.Start || m.plan.Moving.PrefixBits != t.plan.Moving.PrefixBits {
			return nil
		}
		seen[m] = true
		members = append(members, m)
	}
	if !seen[t] {
		return nil
	}
	return members
}

// Called with r.mu. The pending cut closes admission only for the keys
// changing hands. Never retain the range lease or manager during disk I/O.
// Independent journal records can finish while this one is being applied.
func (r *rangeManager) recordCut(t *rangeTxn, id [32]byte, c *keyCut) error {
	members := r.cutMembers(t, c)
	if len(members) == 0 {
		return errControlConflict
	}
	c.done = make(chan struct{})
	for _, m := range members {
		m.pending = c
	}
	r.mu.Unlock()
	data, err := json.Marshal(rangeEvent{ID: id, Cut: c})
	if err == nil {
		_, err = r.journal.append(rangeKeysReleased, data)
	}
	if err == nil && t.plan.Source == r.node {
		for _, m := range members {
			p := m.plan
			r.server.objectSubscriptions.resyncWhere(func(k volume.Key) bool {
				return client.ID(k.Bucket) == p.Before.Bucket && p.contains(k.Object) && c.owns(k.Object)
			})
		}
	}
	r.mu.Lock()
	close(c.done)
	if err != nil {
		// An unknown outcome must be resolved by journal replay.
		c.failed = true
		return err
	}
	for _, t := range members {
		if t.changed != nil {
			close(t.changed)
			t.changed = nil
		}
		t.pending = nil
		t.checkCut = false
		if t.cut == nil && t.plan.ReplicaAdd && t.plan.Source == r.node {
			row := t.plan.destinationEntry()
			if hasReadCopy(row.Locations) {
				r.readCopies.Store(proofScope(t.plan.Before.Bucket, row), &readCopyProof{epoch: row.OwnerEpoch})
			}
		}
		t.cut = c
		t.published.Store(c)
		if t.plan.Source == r.node && t.released() {
			r.server.dirtyVolumeAuthority()
		}
	}
	return nil
}

func (t *rangeTxn) pendingKey(id volume.ObjectID) error {
	if t.pending == nil || !t.pending.owns(id) || t.cut.owns(id) {
		return nil
	}
	if t.pending.failed {
		return fail(503, "handoff journal recovery required")
	}
	return &rangeSnapshotWait{activation: t.pending.done}
}

// Adding a follower changes write admission for released keys without
// changing the primary or advertising the follower to readers.
func (s *Server) keyOwner(bucket volume.ID, k volume.ObjectID) *rangePlan {
	p := s.releasedPlan(bucket, k)
	if p != nil && (p.ReplicaAdd || p.ReplicaRemove || p.ReplicaRelocate && p.Target != s.scopes.node) {
		return nil
	}
	return p
}

func (s *Server) replicaEntry(key volume.Key, binding *volume.ReplicaBinding) (client.RangeEntry, bool) {
	id, k := client.ID(key.Bucket), client.ObjectID(key.Object)
	entry, ok := s.placement.Load().lookup(id, k)
	if !ok {
		return entry, false
	}
	if p := s.releasedPlan(key.Bucket, key.Object); p != nil && p.changesReplicas() && p.Before.Entries[0].OwnerEpoch == entry.OwnerEpoch {
		return p.destinationEntry(), true
	}
	// A retained follower has no import journal. Accept the primary's newer
	// binding only for the exact change prescribed by the published NEXT.
	if binding != nil && binding.Epoch == entry.OwnerEpoch+1 && len(entry.Locations) > 1 && entry.Locations[0].Node != s.scopes.node {
		for _, loc := range entry.Locations[1:] {
			if loc.Node != s.scopes.node {
				continue
			}
			if p, valid := s.publishedKeyStep(key); valid && p.changesReplicas() && p.Target != s.scopes.node && p.Before.Entries[0].OwnerEpoch == entry.OwnerEpoch && replicaSetHash(key.Bucket, p.destinationEntry()) == binding.SetHash {
				return p.destinationEntry(), true
			}
			break
		}
	}
	return entry, true
}

// An OLD delete must leave a record until the transfer has replaced any
// staged bytes and copied the original request receipt, even after restart.
// Admission has already registered the mutation against the active move.
func (s *Server) retainHandoffDelete(bucket volume.ID, id volume.ObjectID) bool {
	if s.scopes != nil {
		if a := s.scopes.activity.Load(); a != nil {
			for _, t := range a.keys[bucket] {
				if t.plan.Source == s.scopes.node && (t.plan.ram() || t.plan.ReplicaAdd || t.plan.ReplicaRelocate) && t.plan.contains(id) && !t.published.Load().owns(id) {
					return true
				}
			}
		}
	}
	return false
}
