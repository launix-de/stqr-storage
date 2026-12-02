// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
	"slices"
	"unsafe"
)

// A promise has two publication cuts: RAM admission, then the durable journal.
// Mutation phases hold their complete identity/inventory read mask when checking
// this fence. Reserve installs it under the corresponding write mask, draining
// those phases before inspecting pending records. The guard MUST be released
// before journal I/O: the journal has independent native object stripes.
// An uncertain journal outcome retains this immutable fence until recovery.
type controlAdmission struct {
	claim                      controlClaim
	priorClaim                 controlClaim
	priorExists, priorShutdown bool
	credit                     *memorybudget.Credit
	mask                       stripelock.Set
	writes                     []stripelock.Index
}

// Account the decoded vectors and strings, not just wire length: a tiny
// encoded tag still retains two Go string headers. No count-based admission
// ceiling is introduced; the shared node byte budget is the bound.
func controlClaimMemory(c controlClaim) uint64 {
	n := uint64(unsafe.Sizeof(controlAdmission{})) + uint64(len(c.Required)+len(c.FrozenBuckets)+len(c.Base.Membership.Excluded))*16
	n += uint64(len(c.Base.Membership.Members)) * uint64(unsafe.Sizeof(client.Member{}))
	for _, m := range c.Base.Membership.Members {
		n += uint64(len(m.Addresses))*uint64(unsafe.Sizeof("")) + uint64(len(m.Tags))*uint64(unsafe.Sizeof(client.MemberTag{}))
		for _, address := range m.Addresses {
			n += uint64(len(address))
		}
		for _, tag := range m.Tags {
			n += uint64(len(tag.Name) + len(tag.Value))
		}
	}
	if e := c.Exclusion; e != nil {
		n += uint64(unsafe.Sizeof(*e)) + uint64(len(e.Nodes)+len(e.AlreadyRetired))*16 + uint64(len(e.Username))
		if x := e.Restore; x != nil {
			n += uint64(unsafe.Sizeof(*x)) + uint64(len(x.Origins))*32 + uint64(len(x.Volumes))*16
		}
	}
	return n
}
func (s *Server) reserveControlAdmission(n uint64) (*memorybudget.Credit, bool) {
	pool := s.memoryBudgetPool()
	_, limit := pool.Usage()
	return pool.TryReserveFloor(nil, n, min(limit/8, 1<<20))
}

func (r *controlRuntime) closeAdmission() {
	if f := r.followup.Swap(nil); f != nil {
		f.credit.Release()
	}
	if fence := r.admission.Swap(nil); fence != nil {
		fence.credit.Release()
	}
}

func (r *controlRuntime) clearAdmission(f *controlAdmission) {
	if r.admission.CompareAndSwap(f, nil) {
		f.credit.Release()
	}
}

func (s *Server) controlClaimWrites(claim controlClaim, bucket client.ID) bool {
	return claim.GlobalBarrier || s.quotaClaimFreezesBucket(claim, bucket)
}

// A bucket-specific quota cut also fences its shared owner's grant domain,
// without stopping sibling bucket writes that already possess credit.
func (s *Server) controlQuotaClaimWrites(claim controlClaim, bucket client.ID) bool {
	if s.controlClaimWrites(claim, bucket) {
		return true
	}
	image := s.quotaPolicies.Load()
	if image != nil {
		for _, id := range claim.FrozenBuckets {
			if domain, ok := image.prefixDomains[id]; ok && domain == bucket {
				return true
			}
		}
	}
	return false
}
func (s *Server) controlSlotWrites(slot *controlSlot, bucket client.ID) bool {
	return slot != nil && (s.controlClaimWrites(slot.Claim, bucket) || slot.Proposal != nil && slot.Proposal.Kind == controlShutdown)
}

// With an active Reserve fence the old slot scope is snapshotted immutably.
// Do not take ledger.mu in this case: it can be held by blocked journal I/O,
// which must not stop unrelated buckets from progressing.
func (r *controlRuntime) admissionWrites(bucket client.ID) (bool, bool) {
	reserve := r.admission.Load()
	for _, f := range []*controlAdmission{reserve, r.followup.Load()} {
		if f != nil && (r.server.controlClaimWrites(f.claim, bucket) || f == reserve && f.priorExists && (r.server.controlClaimWrites(f.priorClaim, bucket) || f.priorShutdown)) {
			return true, true
		}
	}
	// Only Reserve's immutable old-slot snapshot permits skipping ledger.mu.
	// A retained follow-up may outlive unrelated later control transitions.
	return false, reserve != nil
}

// prepareFollowupAdmission is called before the system identity cut. The
// returned mask must join that ONE complete mask. Matching retries reuse
// an uncertain fence rather than dropping the earlier promise.
func (r *controlRuntime) prepareFollowupAdmission(claim controlClaim) (*controlAdmission, error) {
	// This is a local data-scope fence, not a wire/journal claim. Catch-up may
	// therefore use GlobalBarrier alone without inventing a round or membership.
	scope := controlClaim{GlobalBarrier: claim.GlobalBarrier || claim.Exclusion != nil, FrozenBuckets: claim.FrozenBuckets}
	if old := r.followup.Load(); old != nil {
		if old.claim.GlobalBarrier == scope.GlobalBarrier && slices.Equal(old.claim.FrozenBuckets, scope.FrozenBuckets) {
			return old, nil
		}
		return nil, fail(503, "earlier system quota protection remains pending")
	}
	credit, ok := r.server.reserveControlAdmission(controlClaimMemory(scope) + 4096)
	if !ok {
		return nil, fail(503, "system quota protection memory is busy")
	}
	scope.FrozenBuckets = append([]client.ID(nil), scope.FrozenBuckets...)
	mask, writes, err := r.server.controlAdmissionStripes(scope)
	if err != nil {
		credit.Release()
		return nil, err
	}
	return &controlAdmission{claim: scope, credit: credit, mask: mask, writes: writes}, nil
}

func (r *controlRuntime) publishFollowupAdmission(f *controlAdmission, g *stripelock.Guard) error {
	var missing []stripelock.Index
	for _, index := range f.writes {
		if g == nil || !g.Covers(index, true) {
			missing = append(missing, index)
		}
	}
	if len(missing) > 0 {
		return &volume.StripeRequirementsError{Writes: missing}
	}
	if r.followup.Load() == f || r.followup.CompareAndSwap(nil, f) {
		return nil
	}
	return fail(503, "system quota protection publication is busy")
}

// Clear only after native quota floors are installed. A failed/unknown native
// publication retains the fence; a never-published draft may simply be discarded.
func (r *controlRuntime) clearFollowupAdmission(f *controlAdmission) {
	if f != nil && r.followup.CompareAndSwap(f, nil) {
		f.credit.Release()
	}
}
func (r *controlRuntime) discardFollowupAdmission(f *controlAdmission) {
	if f != nil && r.followup.Load() != f {
		f.credit.Release()
	}
}

func (s *Server) controlAdmissionMask(claim controlClaim) (stripelock.Set, error) {
	mask, _, err := s.controlAdmissionStripes(claim)
	return mask, err
}
func (s *Server) controlAdmissionStripes(claim controlClaim) (stripelock.Set, []stripelock.Index, error) {
	var mask stripelock.Set
	var seen [stripelock.Count]bool
	var writes []stripelock.Index
	add := func(index stripelock.Index) {
		mask.Add(index, true)
		if !seen[index] {
			seen[index] = true
			writes = append(writes, index)
		}
	}
	if claim.GlobalBarrier || claim.Exclusion != nil {
		add(s.inventoryStripe())
	}
	for _, id := range claim.FrozenBuckets {
		add(stripelock.Identity(id[:]))
		// Synthetic quota domains are not the identities normal writes hold.
		// Fence the actual owning account as well, including not-yet-created buckets.
		if account, ok := s.quotaDomainAccount(id); ok {
			owner, err := parseID(account.ID)
			if err != nil {
				return mask, writes, err
			}
			add(stripelock.Identity(owner[:]))
		}
		if b, err := s.Bucket(volume.ID(id)); err == nil {
			if ownerID := b.Describe().PrefixOwnerID; ownerID != "" {
				owner, err := parseID(ownerID)
				if err != nil {
					return mask, writes, err
				}
				add(stripelock.Identity(owner[:]))
			}
		}
	}
	return mask, writes, nil
}

// Caller serializes control planners with opMu, never normal data work.
func (r *controlRuntime) reserveAdmission(claim controlClaim, wire []byte) error {
	s := r.server
	f := r.admission.Load()
	fresh := f == nil
	if !fresh && !equalControlClaim(f.claim, claim) {
		return errControlConflict
	}
	if fresh {
		// Decode owns nested membership/exclusion slices too. Charge their exact
		// representation plus codec scratch before allocating a retained snapshot.
		credit, ok := s.reserveControlAdmission(controlClaimMemory(claim) + uint64(len(wire)) + 4096)
		if !ok {
			return fail(503, "control admission memory is busy")
		}
		owned, err := decodeControlClaim(wire)
		if err != nil {
			credit.Release()
			return err
		}
		r.ledger.mu.Lock()
		prior := r.ledger.slot
		f = &controlAdmission{claim: owned, credit: credit}
		if prior != nil {
			f.priorExists = true
			f.priorClaim = prior.Claim
			f.priorShutdown = prior.Proposal != nil && prior.Proposal.Kind == controlShutdown
		}
		r.ledger.mu.Unlock()
	}
	mask, err := s.controlAdmissionMask(claim)
	if err != nil {
		if fresh {
			f.credit.Release()
		}
		return err
	}
	guard := stripelock.Acquire(mask)
	if fresh {
		r.admission.Store(f)
	}
	// All failure paths before reserve are proven not to have attempted journal
	// publication. A fence retained from an earlier unknown outcome cannot clear.
	reject := func(err error) error {
		guard.Close()
		if fresh {
			r.clearAdmission(f)
		}
		return err
	}
	if claim.GlobalBarrier || claim.Exclusion != nil || len(claim.FrozenBuckets) > 0 {
		if err := s.checkPendingReplicas(func(k volume.Key) bool { return s.controlClaimWrites(claim, client.ID(k.Bucket)) }); err != nil {
			return reject(err)
		}
	}
	if claim.Exclusion == nil {
		for _, grant := range s.pendingQuotaGrants() {
			if s.controlQuotaClaimWrites(claim, grant.Bucket) {
				return reject(fail(503, "quota grants must settle before control"))
			}
		}
	}
	if scopes := s.scopes; scopes != nil {
		scopes.mu.Lock()
		busy := scopes.blocksGlobalLocked(claim)
		scopes.mu.Unlock()
		if busy && claim.Exclusion == nil {
			return reject(fail(503, "range handoff must finish before global control"))
		}
	}
	guard.Close()
	err = r.ledger.reserve(claim)
	// The slot is visible before clearing RAM. errControlConflict is a definite
	// validation rejection; every I/O/publication/recovery failure is uncertain.
	if err == nil || fresh && err == errControlConflict {
		r.clearAdmission(f)
	}
	return err
}
