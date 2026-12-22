// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"crypto/sha256"
	"encoding/json"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"math/big"
	"slices"
)

// Runtime user accounting reads existing per-bucket scalars only. A cold or
// uncertain bucket is unavailable, never zero and never a normal-request census.
func (s *Server) userQuotaUsage(owner string) (uint64, error) {
	image := s.ensureQuotaPolicies()
	var total uint64
	for _, id := range image.prefixBuckets[owner] {
		b, err := s.Bucket(id)
		if err != nil {
			return 0, fail(503, "account bucket membership is unavailable")
		}
		n, err := b.observedCOWLogicalUsage()
		if err != nil {
			return 0, err
		}
		total, err = checkedUserQuotaSum(total, n)
		if err != nil {
			return 0, err
		}
	}
	if s.ensureQuotaPolicies() != image {
		return 0, fail(503, "account bucket membership changed during usage observation")
	}
	return total, nil
}

func (s *Server) logicalUsageScope(d BucketDescription, p *placementImage, graph [32]byte, recoveries []volumeRecoveryOrigin) ([32]byte, error) {
	type primary struct {
		Start   client.ObjectID
		Prefix  uint16
		State   uint8
		Runtime client.ID
		Volume  client.ID
	}
	var owned []primary
	if s.controller != nil && p != nil {
		node := s.control.ledger.node
		for _, e := range p.bucketEntries(client.ID(mustBucketID(d.ID))) {
			for _, l := range e.Locations {
				if l.Role == 0 && l.Node == node {
					// A boundary-only generation does not change logical usage.
					// Canonicalize complete sibling pairs, never bridge a foreign gap.
					part := primary{e.Start, e.PrefixBits, e.State, e.Runtime, l.Volume}
					for len(owned) > 0 && part.Prefix > 0 {
						bit := part.Prefix - 1
						left := part
						left.Start[bit/8] &^= 1 << (7 - bit%8)
						if left.Start == part.Start || left != owned[len(owned)-1] {
							break
						}
						owned = owned[:len(owned)-1]
						part = left
						part.Prefix--
					}
					owned = append(owned, part)
					break
				}
			}
		}
	}
	// An unrelated recovered namespace cannot change this bucket's local
	// logical image. Match the same completed local-origin predicate used by
	// scanPlacement rather than hashing all cluster recovery history.
	var relevant []volumeRecoveryOrigin
	for _, origin := range recoveries {
		if origin.Complete && origin.Before.Bucket == client.ID(mustBucketID(d.ID)) && s.control != nil && origin.Target == s.control.ledger.node {
			relevant = append(relevant, origin)
		}
	}
	body, err := json.Marshal(struct {
		Class    string
		Volumes  []string
		Primary  []primary
		Graph    [32]byte
		Recovery []volumeRecoveryOrigin
	}{d.Policy.StorageStrategy, d.LocalVolumes, owned, graph, relevant})
	return sha256.Sum256(body), err
}
func (b *Bucket) currentLogicalUsageScope() ([32]byte, error) {
	s := b.server
	d := b.storageDescription()
	g, err := s.cowTopology()
	if err != nil {
		return [32]byte{}, err
	}
	proof, err := g.logicalReadProof(b.ID())
	if err != nil {
		return [32]byte{}, err
	}
	var recovery []volumeRecoveryOrigin
	if view := s.currentSystem.Load(); view != nil {
		recovery = view.manifest.VolumeRecoveries
	}
	return s.logicalUsageScope(d, s.placement.Load(), proof, recovery)
}

// Caller owns usage.mu. Only a configuration cut with identical primary
// ownership and inheritance may refresh these scalar stamps without a census.
// Replica/admission proof fields deliberately retain their separate old stamps.
func (b *Bucket) refreshLogicalUsageStampLocked(p *placementImage, generation uint64) (bool, error) {
	u := &b.usage
	if !u.valid {
		return false, nil
	}
	if u.placement == p && u.generation == generation {
		return true, nil
	}
	if !u.scopeKnown {
		return false, nil
	}
	scope, err := b.currentLogicalUsageScope()
	if err != nil {
		return false, err
	}
	if scope != u.scope {
		return false, nil
	}
	u.placement, u.generation = p, generation
	return true, nil
}

// The caller holds administrative mutation admission and has just published a
// proven fresh namespace. This initializes only its scalar, never scans media.
func (b *Bucket) seedFreshUserQuotaUsage() error {
	scope, err := b.currentLogicalUsageScope()
	if err != nil {
		return err
	}
	p, generation := b.usageStamp()
	b.usage.mu.Lock()
	defer b.usage.mu.Unlock()
	u := &b.usage
	if u.activeAdmissions != 0 || u.valid && u.bytes != 0 {
		return fail(503, "fresh account namespace already has active usage")
	}
	u.valid, u.bytes, u.placement, u.generation = true, 0, p, generation
	u.scope, u.scopeKnown = scope, true
	return nil
}

// Each cut is emitted once by the range manager when causal BEFORE-binding
// replay first incorporates its existing transaction into the published map.
// Sequence is evidence, never a high-water eligibility filter: a late parent
// can make an older locally journaled child applicable for the first time.
type userQuotaHandoffCut struct {
	Plan        rangePlan
	LogicalUsed uint64
	Sequence    uint64
}

// Caller owns node/range publication admission. No volume, object or network
// reads occur here. Exact-once authority is the existing transaction's runtime
// usageApplied marker, NOT pointer equality or a guessed journal high-water.
func (s *Server) applyUserQuotaHandoffCuts(before, after *placementImage, cuts []userQuotaHandoffCut) {
	if len(cuts) == 0 {
		return
	}
	type change struct {
		cuts    []userQuotaHandoffCut
		delta   big.Int
		invalid bool
	}
	changes := map[volume.ID]*change{}
	node := client.ID{}
	knownNode := s.control != nil && s.control.ledger != nil
	if knownNode {
		node = s.control.ledger.node
	}
	for _, cut := range cuts {
		id := volume.ID(cut.Plan.Before.Bucket)
		b, lookupErr := s.Bucket(id)
		if lookupErr != nil {
			continue
		}
		d := b.storageDescription()
		if d.PrefixOwnerID == "" && !s.requiresLogicalHandoff(d) || d.State == BucketDeleting || d.DeletionComplete {
			continue
		}
		value := changes[id]
		if value == nil {
			value = &change{}
			changes[id] = value
		}
		if !knownNode || cut.Sequence == 0 || cut.Plan.Before.Bucket != cut.Plan.After.Bucket {
			value.invalid = true
			continue
		}
		p := cut.Plan
		if p.ReplicaAdd || p.ReplicaRemove || p.ReplicaRelocate || p.PolicyOnly || p.Source == p.Target {
			continue
		}
		// Legacy/unlimited handoffs retain physical OWN-record READY lengths.
		// Those cannot certify a COW namespace's inherited logical bytes. Both
		// finite logical domains use the inherited count.
		if len(d.ClonePeers) != 0 && (p.Source == node || p.Target == node) && !s.requiresLogicalHandoff(d) {
			value.invalid = true
			continue
		}
		value.cuts = append(value.cuts, cut)
		n := new(big.Int).SetUint64(cut.LogicalUsed)
		if p.Source == node {
			value.delta.Sub(&value.delta, n)
		}
		if p.Target == node {
			value.delta.Add(&value.delta, n)
		}
	}
	if len(changes) == 0 {
		return
	}
	g, graphErr := s.cowTopology()
	var recovery []volumeRecoveryOrigin
	if view := s.currentSystem.Load(); view != nil {
		recovery = view.manifest.VolumeRecoveries
	}
	for id, value := range changes {
		b, err := s.Bucket(id)
		if err != nil {
			continue
		}
		d := b.storageDescription()
		if d.PrefixOwnerID == "" && !s.requiresLogicalHandoff(d) || d.State == BucketDeleting || d.DeletionComplete {
			continue
		}
		var oldScope, nextScope [32]byte
		valid := !value.invalid && graphErr == nil
		if valid {
			proof, e := g.logicalReadProof(id)
			if e != nil {
				valid = false
			} else {
				oldScope, e = s.logicalUsageScope(d, before, proof, recovery)
				if e != nil {
					valid = false
				}
				nextScope, e = s.logicalUsageScope(d, after, proof, recovery)
				if e != nil {
					valid = false
				}
			}
		}
		b.usage.mu.Lock()
		u := &b.usage
		// A newly joined target may never have observed this bucket.
		// A complete foreign-primary partition proves its prior local share.
		if valid && !u.valid && before != nil && u.activeAdmissions == 0 && stableForeignPrimaryCoverage(before.bucketEntries(client.ID(id)), node) {
			u.valid, u.bytes, u.scopeKnown, u.scope = true, 0, true, oldScope
		}
		if !valid || !u.valid || !u.scopeKnown || u.scope != oldScope || u.activeAdmissions != 0 {
			u.invalidate()
			b.usage.mu.Unlock()
			continue
		}
		total := new(big.Int).SetUint64(u.bytes)
		total.Add(total, &value.delta)
		if !total.IsUint64() {
			u.invalidate()
			b.usage.mu.Unlock()
			continue
		}
		for _, cut := range value.cuts {
			u.applySliceCut(cut, node)
		}
		u.bytes, u.scope, u.placement, u.generation = total.Uint64(), nextScope, after, d.Revision
		b.usage.mu.Unlock()
	}
}

// A cold account needs only the clone cut and maintained range counters.
// A private record, a split or a missing owner invalidates the whole-bucket
// proof. In those cases keep the counter unknown.
func (s *Server) restoreCloneUsage() {
	view := s.currentSystem.Load()
	if view == nil || s.control == nil {
		return
	}
	for _, domain := range view.manifest.Quotas {
		for link, proof := range domain.CloneSizes {
			id := volume.ID(proof.Bucket)
			b, err := s.Bucket(id)
			if err != nil {
				continue
			}
			d := b.storageDescription()
			if d.PrefixOwnerID == "" || userQuotaDomain(d.PrefixOwnerID) != domain.Bucket || !slices.ContainsFunc(d.ClonePeers, func(e BucketClonePeer) bool { return e.Link == link && e.Direction == "parent" }) {
				continue
			}
			size := proof.Bytes
			entries := s.placement.Load().bucketEntries(client.ID(id))
			if len(entries) != 1 || !stablePrimaryCoverage(entries, client.ID{}) {
				continue
			}
			loc := entries[0].Locations[0]
			if loc.Node != s.control.ledger.node {
				size = 0
			} else {
				s.mu.RLock()
				v := s.volumes[loc.Volume.String()]
				s.mu.RUnlock()
				if v == nil {
					continue
				}
				counts, known, err := v.store.TryQueryAccountingRange(volume.AccountingRange{Bucket: id})
				if err != nil || !known || counts.Ordinary.Records != 0 || counts.Imported.Records != 0 {
					continue
				}
			}
			b.inheritCloneUsage(size, nil)
		}
	}
}
