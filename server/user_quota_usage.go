// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"math/big"
	"slices"
	"sync"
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

// Administrative ALL admission may inspect its fenced prospective graph. This
// path is never used by an ordinary object mutation or statistics observation.
func (s *Server) plannedUserQuotaUsage(view *systemView, owner string) (uint64, error) {
	if view == nil {
		return 0, fail(503, "prospective account usage unavailable")
	}
	var round client.RoundID
	if s.control != nil {
		s.control.ledger.mu.Lock()
		if slot := s.control.ledger.slot; slot != nil {
			round = slot.Claim.Round
		}
		s.control.ledger.mu.Unlock()
	}
	g := buildCowTopology(view.descriptions)
	if g.err != nil {
		return 0, g.err
	}
	var total uint64
	for _, d := range userQuotaMembers(view.descriptions, owner) {
		id, err := bucketID(d.ID)
		if err != nil {
			return 0, err
		}
		proof, err := g.logicalReadProof(id)
		if err != nil {
			return 0, err
		}
		plannedScope, err := s.logicalUsageScope(d, view.placement, proof, view.manifest.VolumeRecoveries)
		if err != nil {
			return 0, err
		}
		b, err := s.Bucket(id)
		if errors.Is(err, ErrBucketNotFound) {
			// Only a new namespace can be empty by construction. A known deleted
			// namespace or arbitrary missing metadata is not an empty object set.
			s.bucketMu.RLock()
			_, known := s.bucketsByID[id]
			s.bucketMu.RUnlock()
			fresh := false
			var inherited uint64
			for _, r := range d.Receipts {
				if !known && r.Status == 200 && r.Opcode == client.BucketClone && len(d.ClonePeers) == 1 && d.ClonePeers[0].Link == r.ID && d.ClonePeers[0].Direction == "parent" {
					source, err := s.Bucket(mustBucketID(d.ClonePeers[0].Bucket))
					if err != nil {
						return 0, err
					}
					if s.controller != nil && !sameClonePrimaries(s.placement.Load().bucketEntries(client.ID(source.ID())), view.placement.bucketEntries(client.ID(id))) {
						return 0, fail(503, "clone quota requires matching primary ranges")
					}
					inherited, err = source.logicalUsage()
					if err != nil {
						return 0, err
					}
					fresh = true
					break
				}
				if r.Status == 201 && (r.Opcode == client.BucketCreate || r.Opcode == client.BucketCreateInGroup) {
					fresh = true
					break
				}
			}
			if known || !fresh {
				return 0, fail(503, "prospective account bucket has no authoritative namespace")
			}
			total, err = checkedUserQuotaSum(total, inherited)
			if err != nil {
				return 0, err
			}
			if err := s.stageUserQuotaUsageCut(round, id, plannedScope, inherited); err != nil {
				return 0, err
			}
			continue
		}
		if err != nil {
			return 0, err
		}
		var n uint64
		cached := false
		currentScope, scopeErr := b.currentLogicalUsageScope()
		if scopeErr == nil && currentScope == plannedScope {
			n, err = b.observedCOWLogicalUsage()
			if err == nil {
				cached = true
			} else if statusOf(err) != 503 {
				return 0, err
			}
		}
		if !cached {
			n, err = b.plannedLogicalUsage(view)
			if err != nil {
				return 0, err
			}
		}
		if err = s.stageUserQuotaUsageCut(round, id, plannedScope, n); err != nil {
			return 0, err
		}
		total, err = checkedUserQuotaSum(total, n)
		if err != nil {
			return 0, err
		}
	}
	return total, nil
}

// A single pending cut per bucket is tied to the actual ALL round, not just a
// reusable placement shape. Aborted cuts can never certify later mutations.
type userQuotaUsageStage struct {
	round client.RoundID
	scope [32]byte
	bytes uint64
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
					owned = append(owned, primary{e.Start, e.PrefixBits, e.State, e.Runtime, l.Volume})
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
func (s *Server) stageUserQuotaUsageCut(round client.RoundID, id volume.ID, scope [32]byte, n uint64) error {
	if round == (client.RoundID{}) {
		return nil
	}
	_, existingErr := s.Bucket(id)
	if existingErr != nil && !errors.Is(existingErr, ErrBucketNotFound) {
		return existingErr
	}
	s.control.ledger.mu.Lock()
	defer s.control.ledger.mu.Unlock()
	slot := s.control.ledger.slot
	if slot == nil || slot.Claim.Round != round || slot.Committed.RecordSequence != 0 {
		return errControlConflict
	}
	// Existing members must be covered by this exact round's native write
	// fence. Placement-only GlobalBarrier is not a data mutation freeze.
	if existingErr == nil && slot.Claim.Exclusion == nil && !s.quotaClaimFreezesBucket(slot.Claim, client.ID(id)) {
		return errControlConflict
	}
	if slot.userQuotaUsage == nil {
		slot.userQuotaUsage = map[volume.ID]userQuotaUsageStage{}
	}
	slot.userQuotaUsage[id] = userQuotaUsageStage{round, scope, n}
	return nil
}
func (s *Server) promoteUserQuotaUsage(round client.RoundID, view *systemView) {
	if round == (client.RoundID{}) || s.currentSystem.Load() != view {
		return
	}
	s.control.ledger.mu.Lock()
	slot := s.control.ledger.slot
	if slot == nil || slot.Claim.Round != round {
		s.control.ledger.mu.Unlock()
		return
	}
	stages := slot.userQuotaUsage
	slot.userQuotaUsage = nil
	s.control.ledger.mu.Unlock()
	// A participant may restart between READY and COMMIT and lose RAM stages.
	// This installed administrative cut is an explicit recovery wake; known
	// unchanged scopes remain cache hits, never an ordinary handoff census.
	defer s.requestUserQuotaBootstrap()
	for id, staged := range stages {
		b, err := s.Bucket(id)
		if err != nil {
			continue
		}
		d := b.storageDescription()
		if d.PrefixOwnerID == "" || d.State == BucketDeleting || d.DeletionComplete {
			continue
		}
		scope, err := b.currentLogicalUsageScope()
		if err != nil {
			continue
		}
		b.usage.mu.Lock()
		u := &b.usage
		if staged.round == round && staged.scope == scope && u.activeAdmissions == 0 {
			u.valid, u.bytes, u.placement, u.generation = true, staged.bytes, s.placement.Load(), d.Revision
			u.scope, u.scopeKnown = scope, true
		}
		b.usage.mu.Unlock()
	}
}
func (s *Server) primeUserQuotaUsage() error {
	owners := s.ensureQuotaPolicies().prefixBuckets
	if len(owners) == 0 {
		return nil
	}
	accounts, err := s.accountIndex()
	if err != nil {
		return err
	}
	var firstError error
	for owner, ids := range owners {
		position, exists := accounts.byID[owner]
		// Missing accounts have no active admission domain. Unlimited owners
		// need no census unless a member has its own finite logical quota.
		if !exists {
			continue
		}
		ownerFinite := accounts.image.Users[position].PrefixQuota >= 0
		for _, id := range ids {
			b, err := s.Bucket(id)
			if err == nil {
				d := b.storageDescription()
				if !ownerFinite && (d.Policy.Limits.Unlimited || d.Policy.Limits.Accounting != "logical") {
					continue
				}
				_, err = b.primeLogicalUsage()
			}
			if err != nil && firstError == nil {
				firstError = err
			}
		}
	}
	return firstError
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

// Generic standalone publication pins its first local volume before any bytes
// are acknowledged (ordinary and preservation writes share that path). For a
// server-issued fresh prefix namespace this changes physical routing, never its
// already measured logical image. Other namespaces additionally prove that no
// excluded disk contains any bucket record (including tombstones). Preserve
// that scalar, including inherited bytes, without scanning on a write.
func (b *Bucket) rebindLogicalUsageAfterInitialPin(before, after BucketDescription) error {
	s := b.server
	if s.controller != nil || before.PrefixOwnerID != after.PrefixOwnerID || before.ID != after.ID || !slices.Equal(before.ClonePeers, after.ClonePeers) || len(before.LocalVolumes) != 0 || len(after.LocalVolumes) != 1 {
		return fail(503, "account initial placement proof unavailable")
	}
	if before.PrefixOwnerID == "" {
		for _, v := range b.volumesFor(before) {
			if v.Identity().VolumeID.String() == after.LocalVolumes[0] {
				continue
			}
			snapshot, err := v.TryUsageSnapshot(s.quotaOwnership(v))
			if err != nil {
				return nil
			} // Keep the old scope UNKNOWN; never invent a cut.
			for _, row := range snapshot.All {
				if row.Bucket == b.ID() && row.Physical != 0 {
					return nil
				}
			}
		}
	}
	g, err := s.cowTopology()
	if err != nil {
		return err
	}
	proof, err := g.logicalReadProof(b.ID())
	if err != nil {
		return err
	}
	var recoveries []volumeRecoveryOrigin
	if view := s.currentSystem.Load(); view != nil {
		recoveries = view.manifest.VolumeRecoveries
	}
	oldScope, err := s.logicalUsageScope(before, nil, proof, recoveries)
	if err != nil {
		return err
	}
	nextScope, err := s.logicalUsageScope(after, nil, proof, recoveries)
	if err != nil {
		return err
	}
	// Only the volume pin may have changed the storage view. Compare the same
	// post-pin description with its pin removed against the captured pre-pin cut.
	unpinned := after
	unpinned.LocalVolumes = before.LocalVolumes
	sameScope, err := s.logicalUsageScope(unpinned, nil, proof, recoveries)
	if err != nil {
		return err
	}
	if sameScope != oldScope {
		return fail(503, "account namespace changed while pinning placement")
	}
	if !b.usage.mu.TryLock() {
		return &usageAdmissionWait{bucket: b}
	}
	defer b.usage.mu.Unlock()
	u := &b.usage
	// ACLs, names and other metadata-only edits may have advanced the catalog
	// revision before the first write. The exact old logical scope certifies
	// unchanged contents; requiring an identical revision would strand this
	// scalar after the already-published physical pin. Never accept a future cut.
	if !u.valid || !u.scopeKnown || u.scope != oldScope || u.placement != nil || u.generation > before.Revision {
		if before.PrefixOwnerID == "" {
			return nil
		}
		return fail(503, "account initial usage is unavailable")
	}
	u.scope, u.generation = nextScope, after.Revision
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
		if d.PrefixOwnerID == "" || d.State == BucketDeleting || d.DeletionComplete {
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
		// Those cannot certify a COW namespace's inherited logical bytes. Only
		// the activated user-logical domain negotiates that stronger cut.
		if len(d.ClonePeers) != 0 && (p.Source == node || p.Target == node) && !s.requiresUserQuotaLogicalHandoff(d) {
			value.invalid = true
			continue
		}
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
		if d.PrefixOwnerID == "" || d.State == BucketDeleting || d.DeletionComplete {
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
		u.bytes, u.scope, u.placement, u.generation = total.Uint64(), nextScope, after, d.Revision
		b.usage.mu.Unlock()
	}
}

// Administrative COW rewrites can prove that selected existing namespaces keep
// exactly the same logical image despite a new ancestry. Capture only already
// known scalars. Cold/uncertain namespaces remain unknown, never guessed zero.
type preservedUserQuotaView struct {
	bucket         volume.ID
	owner          string
	bytes          uint64
	scope, routing [32]byte
}

func (s *Server) captureKnownUserQuotaViews() []preservedUserQuotaView {
	var result []preservedUserQuotaView
	g, err := s.cowTopology()
	if err != nil {
		return nil
	}
	var recovery []volumeRecoveryOrigin
	if view := s.currentSystem.Load(); view != nil {
		recovery = view.manifest.VolumeRecoveries
	}
	for _, ids := range s.ensureQuotaPolicies().prefixBuckets {
		for _, id := range ids {
			b, err := s.Bucket(id)
			if err != nil {
				continue
			}
			d := b.storageDescription()
			if d.State == BucketDeleting || d.DeletionComplete {
				continue
			}
			proof, err := g.logicalReadProof(id)
			if err != nil {
				continue
			}
			scope, err := s.logicalUsageScope(d, s.placement.Load(), proof, recovery)
			if err != nil {
				continue
			}
			routing, err := s.logicalUsageScope(d, s.placement.Load(), [32]byte{}, recovery)
			if err != nil {
				continue
			}
			b.usage.mu.Lock()
			u := &b.usage
			if u.valid && u.scopeKnown && u.scope == scope && u.activeAdmissions == 0 {
				result = append(result, preservedUserQuotaView{id, d.PrefixOwnerID, u.bytes, scope, routing})
			}
			b.usage.mu.Unlock()
		}
	}
	return result
}

// Caller owns mutation admission and has proved survivors' values unchanged.
// A clone destination/deleted intermediate is excluded: its image may change.
func (s *Server) restampPreservedUserQuotaViews(cuts []preservedUserQuotaView, exclude ...volume.ID) {
	g, err := s.cowTopology()
	if err != nil {
		return
	}
	var recovery []volumeRecoveryOrigin
	if view := s.currentSystem.Load(); view != nil {
		recovery = view.manifest.VolumeRecoveries
	}
	for _, cut := range cuts {
		if slices.Contains(exclude, cut.bucket) {
			continue
		}
		b, err := s.Bucket(cut.bucket)
		if err != nil {
			continue
		}
		d := b.storageDescription()
		if d.PrefixOwnerID != cut.owner || d.State == BucketDeleting || d.DeletionComplete {
			continue
		}
		routing, err := s.logicalUsageScope(d, s.placement.Load(), [32]byte{}, recovery)
		if err != nil || routing != cut.routing {
			continue
		}
		proof, err := g.logicalReadProof(cut.bucket)
		if err != nil {
			continue
		}
		scope, err := s.logicalUsageScope(d, s.placement.Load(), proof, recovery)
		if err != nil {
			continue
		}
		b.usage.mu.Lock()
		u := &b.usage
		if u.valid && u.scopeKnown && u.scope == cut.scope && u.bytes == cut.bytes && u.activeAdmissions == 0 {
			u.scope, u.placement, u.generation = scope, s.placement.Load(), d.Revision
		}
		b.usage.mu.Unlock()
	}
}

// Account-local cold proof recovery has no periodic retry and never runs from
// an ordinary mutation. Startup and newly validated peer connections are the
// only automatic evidence sources; concurrent events coalesce into one pass.
type userQuotaBootstrap struct {
	mu                 sync.Mutex
	running, requested bool
	done               chan struct{}
}

func (s *Server) requestUserQuotaBootstrap() {
	if s.storageWarming.Load() || s.ctx == nil || s.ctx.Err() != nil {
		return
	}
	// Register before Close starts waiting; no worker may outlive its volumes.
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	q := &s.userQuotaBootstrap
	q.mu.Lock()
	q.requested = true
	if q.running {
		q.mu.Unlock()
		s.mu.Unlock()
		return
	}
	q.running = true
	q.done = make(chan struct{})
	s.workers.Add(1)
	q.mu.Unlock()
	s.mu.Unlock()
	go func() {
		defer s.workers.Done()
		for {
			q.mu.Lock()
			if !q.requested || s.ctx.Err() != nil {
				q.running = false
				close(q.done)
				q.mu.Unlock()
				return
			}
			q.requested = false
			q.mu.Unlock()
			// Failure leaves only this account's counter UNKNOWN. Continue other
			// owners; neither storageWarmError nor the global ready gate is changed.
			_ = s.primeUserQuotaUsage()
		}
	}()
}

// A first authenticated post-HELLO request proves the remote has processed its
// ACK and finished identity binding. NODE_HELLO itself is too early for reverse
// COW RPCs; no sleeps or speculative reverse connection are used as readiness.
func (s *Server) userQuotaPeerOperational(c *connectionAuthorization) {
	if c != nil && c.peerVerified.Load() && c.userQuotaOperational.CompareAndSwap(false, true) {
		s.requestUserQuotaBootstrap()
	}
}
