// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"math"
	"sync"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/volume"
)

// prepublicationQuotaFull marks a reservation failure that must be settled
// before publishing the object mutation.
type prepublicationQuotaFull struct{}

func (*prepublicationQuotaFull) Error() string { return volume.ErrFull.Error() }
func (*prepublicationQuotaFull) Unwrap() error { return volume.ErrFull }

// Contended or unknown RAM accounting requires a retry after the full
// object admission cut has unwound; it never upgrades to a global lock.
type exclusiveMutationRetry struct{ cold []*Bucket }

// Warm all missing prefix counters in one pass after releasing admission.
// Only the next reservation attempt can use the refreshed values.
func (r *exclusiveMutationRetry) warm(ctx context.Context) error {
	for _, b := range r.cold {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := b.observedLogicalUsage(); err != nil {
			return err
		}
	}
	return nil
}

func (*exclusiveMutationRetry) Error() string { return "mutation accounting is not ready" }

// An ordinary Accepted plain write has no logical ceiling when its creator
// budget is unlimited and its own bucket limit is unlimited or physical.
// Keep physical admission, but never demand an unused logical scalar.
func (s *Server) prefixLogicalQuotaUnbounded(b *Bucket) bool {
	d := b.storageDescription()
	if d.PrefixOwnerID == "" || len(d.ClonePeers) != 0 || !d.Policy.Limits.Unlimited && d.Policy.Limits.Accounting != "physical" {
		return false
	}
	owner, err := s.findAccountID(d.PrefixOwnerID)
	return err == nil && owner.PrefixQuota < 0
}
func parallelUsageUnbounded(b *Bucket, p principal) bool {
	d := b.storageDescription()
	return !p.cowInternal && (d.Policy.Limits.Unlimited || d.Policy.Limits.Accounting == "physical") && (d.PrefixOwnerID == "" || b.server.prefixLogicalQuotaUnbounded(b))
}

// Register before acquiring any Volume handle so a cold logicalUsage reader
// cannot hold usage.mu while waiting for this publisher's Volume lock.
func (b *Bucket) beginParallelUsage(physicalOnly bool) error {
	u := &b.usage
	if !u.mu.TryLock() {
		return &usageAdmissionWait{bucket: b}
	}
	defer u.mu.Unlock()
	placement, revision := b.usageStamp()
	if !physicalOnly {
		current, err := b.refreshLogicalUsageStampLocked(placement, revision)
		if err != nil {
			return err
		}
		if !current {
			return &exclusiveMutationRetry{cold: []*Bucket{b}}
		}
	}
	u.activeAdmissions++
	return nil
}
func (b *Bucket) endParallelUsage() {
	u := &b.usage
	u.mu.Lock()
	u.activeAdmissions--
	u.mu.Unlock()
}

// Only bounded in-flight tickets are stored. No object metadata, object version
// or persistent reservation is introduced. A tag identifies one operation,
// independently of RequestID. Idle native handles provide no exclusion; several
// tickets on one volume are valid and callbacks never select by volume alone.
// This mutex must never be held while acquiring a Volume/server/range lock or
// waiting for storage/network I/O. Admission and observer callbacks may use it
// under their existing Volume lock; no reverse acquisition is permitted.
type parallelQuotaState struct {
	mu               sync.Mutex
	slots            map[uint64]*mutationQuotaTicket
	pending          map[volume.ID]*mutationQuotaTicket
	pendingGrowth    map[volume.ID]uint64
	quarantineMemory map[volume.ID][]*memorybudget.Credit
	nextTag          uint64
	physical         map[volume.ID]uint64
	quarantine       map[volume.ID]map[volume.ID]uint64
	userReserved     map[client.ID]uint64 // only admitted in-flight logical growth
}

// The physical-only kind skips no engine admission callback. It omits only a
// meaningless logical-growth reservation when no logical ceiling exists.
type mutationQuotaKind uint8

const (
	mutationLogicalQuota mutationQuotaKind = iota
	mutationPhysicalOnlyQuota
)

type mutationQuotaTicket struct {
	tag        uint64
	memory     *memorybudget.Credit
	finished   bool
	key        volume.Key
	previous   uint64
	restored   *volume.Volume
	kind       mutationQuotaKind
	bucket     *Bucket
	volume     volume.ID
	growth     uint64
	physical   map[volume.ID]uint64
	userDomain client.ID
	userGrowth uint64
}

func nextMutationLength(op uint16, off, n uint64, old volume.Info, opt volume.Options) (uint64, error) {
	prior := old.Length
	if old.Deleted {
		prior = 0
	}
	switch op {
	case 0x0102:
		return n, nil
	case 0x0103:
		if n > math.MaxUint64-off {
			return 0, volume.ErrRange
		}
		return max(prior, off+n), nil
	case 0x0104:
		if n > math.MaxUint64-prior {
			return 0, volume.ErrRange
		}
		return prior + n, nil
	case 0x0105:
		return n, nil
	case 0x0106:
		return 0, nil
	case 0x0108:
		if opt.WholeObject {
			return n, nil
		}
		if n > math.MaxUint64-off {
			return 0, volume.ErrRange
		}
		return max(prior, off+n), nil
	}
	return prior, nil
}

func (s *Server) reserveMutationQuota(b *Bucket, d BucketDescription, device volume.ID, key volume.Key, op uint16, off, n uint64, old volume.Info, repeated bool, opt volume.Options, kind mutationQuotaKind) (*mutationQuotaTicket, error) {
	if kind == mutationPhysicalOnlyQuota && !d.Policy.Limits.Unlimited && d.Policy.Limits.Accounting != "physical" && !s.prefixLogicalQuotaUnbounded(b) {
		return nil, &exclusiveMutationRetry{}
	}
	if kind == mutationPhysicalOnlyQuota && d.PrefixOwnerID != "" {
		owner, err := s.findAccountID(d.PrefixOwnerID)
		if err != nil || owner.PrefixQuota >= 0 {
			return nil, &exclusiveMutationRetry{}
		}
	}
	next, err := nextMutationLength(op, off, n, old, opt)
	if err != nil {
		return nil, err
	}
	prior := old.Length
	if old.Deleted {
		prior = 0
	}
	growth := uint64(0)
	if kind != mutationPhysicalOnlyQuota && !repeated && next > prior {
		growth = next - prior
	}
	// Resolve immutable membership before the reservation lock: no server,
	// range or Volume lock may be acquired beneath q.mu.
	var members []*Bucket
	var owner account
	if d.PrefixOwnerID != "" {
		members, owner, err = s.parallelUserQuotaMembers(d.PrefixOwnerID)
		if err != nil {
			return nil, err
		}
	}
	memory, memoryErr := s.reserveQuotaTicketMemory()
	if memoryErr != nil {
		return nil, memoryErr
	}
	installed := false
	defer func() {
		if !installed {
			memory.Release()
		}
	}()
	q := &s.parallelQuota
	q.mu.Lock()
	defer q.mu.Unlock()
	var domain client.ID
	if owner.ID != "" && owner.PrefixQuota >= 0 && growth > 0 {
		domain = userQuotaDomain(owner.ID)
		used, e := s.parallelUserQuotaUsedLocked(members)
		if e != nil {
			return nil, e
		}
		used, e = checkedUserQuotaSum(used, q.userReserved[domain])
		if e != nil {
			return nil, e
		}
		limit := uint64(owner.PrefixQuota)
		if s.controller != nil {
			limit, e = s.quotaAllowance(domain)
			if e != nil {
				return nil, e
			}
		}
		if used > limit || growth > limit-used {
			if used < uint64(owner.PrefixQuota) && growth <= uint64(owner.PrefixQuota)-used && s.quotas != nil && s.quotas.request(volume.ID(domain), userQuotaDemandObject(b.ID(), key.Object), growth) {
				return nil, fail(503, "waiting for user quota growth credits")
			}
			return nil, &prepublicationQuotaFull{}
		}
	}
	u := &b.usage
	if !u.mu.TryLock() {
		return nil, &usageAdmissionWait{bucket: b}
	}
	defer u.mu.Unlock()
	placement, revision := b.usageStamp()
	if kind == mutationPhysicalOnlyQuota && u.valid && (u.placement != placement || u.generation != revision) {
		_, _ = b.refreshLogicalUsageStampLocked(placement, revision)
	}
	if kind != mutationPhysicalOnlyQuota && (!u.valid || u.placement != placement || u.generation != revision) {
		return nil, &exclusiveMutationRetry{}
	}
	used := addCapacity(u.bytes, u.reservedGrowth)
	if !d.Policy.Limits.Unlimited && d.Policy.Limits.Accounting == "logical" && growth > 0 {
		limit := d.Policy.Limits.Absolute
		if s.controller != nil {
			limit, err = s.quotaAllowance(client.ID(b.ID()))
			if err != nil {
				return nil, err
			}
		}
		if used > limit || growth > limit-used {
			if used >= d.Policy.Limits.Absolute || growth > d.Policy.Limits.Absolute-used {
				return nil, &prepublicationQuotaFull{}
			}
			if s.quotas != nil && s.quotas.request(b.ID(), key.Object, growth) {
				return nil, fail(503, "waiting for bucket growth credits")
			}
			return nil, &prepublicationQuotaFull{}
		}
	}
	if growth > math.MaxUint64-u.reservedGrowth {
		return nil, volume.ErrRange
	}
	tag, err := q.nextAdmissionTagLocked()
	if err != nil {
		return nil, err
	}
	t := &mutationQuotaTicket{tag: tag, memory: memory, kind: kind, bucket: b, volume: device, growth: growth, key: key}
	if q.slots == nil {
		q.slots = make(map[uint64]*mutationQuotaTicket)
	}
	if domain != (client.ID{}) {
		t.userDomain, t.userGrowth = domain, growth
		if q.userReserved == nil {
			q.userReserved = make(map[client.ID]uint64)
		}
		q.userReserved[domain] += growth
	}
	q.slots[t.tag] = t
	u.reservedGrowth += growth
	u.activeTickets++
	installed = true
	return t, nil
}

func (q *parallelQuotaState) releasePhysicalLocked(t *mutationQuotaTicket) {
	for bucket, n := range t.physical {
		q.physical[bucket] -= n
		if q.physical[bucket] == 0 {
			delete(q.physical, bucket)
		}
	}
	t.physical = nil
}

// Settle exactly this operation once. Its tagged native observer already
// converted physical reservations into committed usage atomically; an idle
// handle provides no exclusion against another same-volume operation.
// Ambiguous unpublished physical charges are quarantined until exact accounting
// is republished; an unavailable volume cannot silently donate uncertain space.
// Logical publication is independent of a later failed physical reclamation:
// preserve the known logical delta while quarantining uncertain physical growth.
func (s *Server) finishMutationQuota(t *mutationQuotaTicket, old, next uint64, repeated bool, logicalErr, physicalErr error) {
	q := &s.parallelQuota
	q.mu.Lock()
	defer q.mu.Unlock()
	s.finishMutationQuotaLocked(t, old, next, repeated, logicalErr, physicalErr)
}
func (s *Server) finishMutationQuotaLocked(t *mutationQuotaTicket, old, next uint64, repeated bool, logicalErr, physicalErr error) {
	q := &s.parallelQuota
	if t.finished || q.slots[t.tag] != t {
		return
	}
	t.finished = true
	defer q.finishTicketMemoryLocked(t, mutationQuotaAmbiguous(physicalErr) && len(t.physical) > 0)
	if q.slots[t.tag] == t {
		delete(q.slots, t.tag)
		if mutationQuotaAmbiguous(physicalErr) && len(t.physical) > 0 {
			if q.quarantine == nil {
				q.quarantine = make(map[volume.ID]map[volume.ID]uint64)
			}
			held := q.quarantine[t.volume]
			if held == nil {
				held = make(map[volume.ID]uint64)
				q.quarantine[t.volume] = held
			}
			for bucket, n := range t.physical {
				held[bucket] = addCapacity(held[bucket], n)
			}
			t.physical = nil
		} else {
			q.releasePhysicalLocked(t)
		}
	}
	// Settlement and reservation release are one atomic account-domain cut.
	// updateUsage is RAM-only and cannot acquire storage locks.
	u := &t.bucket.usage
	// This ticket owns activeAdmissions from before opening its native handle.
	// Bootstrap must reject that state before any storage/network work under u.
	// Thus settlement waits only for short RAM readers, never a cold census.
	u.mu.Lock()
	defer u.mu.Unlock()
	u.reservedGrowth -= t.growth
	u.activeTickets--
	t.bucket.updateUsage(t.key.Object, old, next, repeated, logicalErr)
	if t.userGrowth != 0 {
		if logicalErr == nil && s.quotas != nil {
			s.quotas.fulfilled(volume.ID(t.userDomain), userQuotaDemandObject(t.key.Bucket, t.key.Object))
		}
		q.userReserved[t.userDomain] -= t.userGrowth
		if q.userReserved[t.userDomain] == 0 {
			delete(q.userReserved, t.userDomain)
		}
	}
}

func mutationQuotaAmbiguous(err error) bool {
	// Publication markers and recovery dominate wrapped capacity/precondition
	// causes: uncertain publication must not donate reserved bytes. Native Busy
	// without either marker is a proven prepublication guard conflict.
	var publication interface{ MayHavePublished() bool }
	if errors.As(err, &publication) && publication.MayHavePublished() || errors.Is(err, volume.ErrRecovery) {
		return true
	}
	return err != nil && !errors.Is(err, volume.ErrBusy) && !errors.Is(err, volume.ErrPrecondition) && !errors.Is(err, volume.ErrFull) && !errors.Is(err, volume.ErrRange) && !errors.Is(err, volume.ErrNotFound)
}

// Called under q.mu. Tags are transient process-local callback identities, not
// retry IDs or persisted metadata. Never wrap into a possibly live old ticket.
func (q *parallelQuotaState) nextAdmissionTagLocked() (uint64, error) {
	if q.nextTag == math.MaxUint64 {
		return 0, volume.ErrRange
	}
	q.nextTag++
	return q.nextTag, nil
}

// A physical-only ticket adapter for growing paths without ordinary logical
// admission (replica/import/native administration). Those callers must retain
// their existing logical/placement fence and settle this ticket after native
// completion; it does not authorize or reserve logical growth by itself.
// A primary replicated mutation instead needs its logical ticket retained over
// peer ACK waits until publication or a proven abort. Replacing the current
// exclusive fallback must carry that ticket, not repeatedly scan pending
// objects to reconstruct reservations on ordinary writes.
func (s *Server) reservePhysicalQuotaTicket(device volume.ID) (*mutationQuotaTicket, error) {
	memory, memoryErr := s.reserveQuotaTicketMemory()
	if memoryErr != nil {
		return nil, memoryErr
	}
	installed := false
	defer func() {
		if !installed {
			memory.Release()
		}
	}()
	q := &s.parallelQuota
	q.mu.Lock()
	defer q.mu.Unlock()
	tag, err := q.nextAdmissionTagLocked()
	if err != nil {
		return nil, err
	}
	t := &mutationQuotaTicket{tag: tag, memory: memory, volume: device, kind: mutationPhysicalOnlyQuota}
	if q.slots == nil {
		q.slots = make(map[uint64]*mutationQuotaTicket)
	}
	q.slots[tag] = t
	installed = true
	return t, nil
}
func (s *Server) finishPhysicalQuotaTicket(t *mutationQuotaTicket, outcome error) {
	if t == nil {
		return
	}
	q := &s.parallelQuota
	q.mu.Lock()
	defer q.mu.Unlock()
	s.finishPhysicalQuotaTicketLocked(t, outcome)
}
func (s *Server) finishPhysicalQuotaTicketLocked(t *mutationQuotaTicket, outcome error) {
	q := &s.parallelQuota
	if t.finished || q.slots[t.tag] != t {
		return
	}
	t.finished = true
	defer q.finishTicketMemoryLocked(t, mutationQuotaAmbiguous(outcome) && len(t.physical) > 0)
	delete(q.slots, t.tag)
	if mutationQuotaAmbiguous(outcome) && len(t.physical) > 0 {
		if q.quarantine == nil {
			q.quarantine = make(map[volume.ID]map[volume.ID]uint64)
		}
		held := q.quarantine[t.volume]
		if held == nil {
			held = make(map[volume.ID]uint64)
			q.quarantine[t.volume] = held
		}
		for bucket, n := range t.physical {
			held[bucket] = addCapacity(held[bucket], n)
		}
		t.physical = nil
	} else {
		q.releasePhysicalLocked(t)
	}
}

// Pending tickets are semantic native transactions, not keyed mutexes or
// historical object metadata. Only a proved native prepare enters this table.
func (s *Server) pendingMutationQuota(request volume.ID, key volume.Key) (*mutationQuotaTicket, error) {
	q := &s.parallelQuota
	q.mu.Lock()
	defer q.mu.Unlock()
	t := q.pending[request]
	if t != nil && t.key != key {
		return nil, volume.ErrRequestID
	}
	return t, nil
}
func (s *Server) retainPendingMutationQuota(request volume.ID, key volume.Key, previous uint64, t *mutationQuotaTicket) error {
	q := &s.parallelQuota
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.retainPendingMutationQuotaLocked(request, key, previous, t)
}
func (q *parallelQuotaState) retainPendingMutationQuotaLocked(request volume.ID, key volume.Key, previous uint64, t *mutationQuotaTicket) error {
	if prior := q.pending[request]; prior != nil {
		if prior != t || prior.key != key {
			return volume.ErrRequestID
		}
		return nil
	}
	if t == nil || t.finished || q.slots[t.tag] != t {
		return volume.ErrPrecondition
	}
	if q.pending == nil {
		q.pending = make(map[volume.ID]*mutationQuotaTicket)
	}
	if t.growth > math.MaxUint64-q.pendingGrowth[key.Bucket] {
		return volume.ErrRange
	}
	if q.pendingGrowth == nil {
		q.pendingGrowth = make(map[volume.ID]uint64)
	}
	q.pendingGrowth[key.Bucket] += t.growth
	t.key, t.previous = key, previous
	q.pending[request] = t
	return nil
}

// Caller has proved this exact native transaction published or aborted. A
// timeout alone is never such proof. Returns true iff a retained ticket settled.
func (s *Server) finishPendingMutationQuota(request volume.ID, key volume.Key, info volume.Info, outcome error) bool {
	q := &s.parallelQuota
	q.mu.Lock()
	defer q.mu.Unlock()
	t := q.pending[request]
	if t == nil || t.key != key {
		return false
	}
	delete(q.pending, request)
	q.pendingGrowth[key.Bucket] -= t.growth
	if q.pendingGrowth[key.Bucket] == 0 {
		delete(q.pendingGrowth, key.Bucket)
	}
	if t.bucket == nil {
		s.finishPhysicalQuotaTicketLocked(t, outcome)
	} else {
		next := info.Length
		if info.Deleted {
			next = 0
		}
		s.finishMutationQuotaLocked(t, t.previous, next, false, outcome, outcome)
	}
	return true
}

// Explicit startup/recovery only. Native pending metadata is visited once to
// restore aggregate growth for already accepted transactions before admission.
// A recovery row and its eventual ticket share one precharged descriptor.
// Native callbacks only copy bounded records; counter admission happens AFTER
// the scan handle closes, never while a native metadata reader is held.
type pendingQuotaRecoveryRow struct {
	record volume.ReplicaRecord
	memory *memorybudget.Credit
	next   *pendingQuotaRecoveryRow
}

func (s *Server) restorePendingMutationQuotas(ctx context.Context, stores ...*volume.Volume) error {
	if s.control == nil {
		return nil
	}
	if len(stores) == 0 {
		stores = s.quotaVolumes()
	}
	for _, store := range stores {
		if err := ctx.Err(); err != nil {
			return err
		}
		var rows *pendingQuotaRecoveryRow
		cleanup := func() {
			for rows != nil {
				row := rows
				rows = row.next
				if row.memory != nil {
					row.memory.Release()
				}
			}
		}
		h, err := store.Open(false)
		if err != nil {
			return err
		}
		err = h.ScanPendingReplicas(func(record volume.ReplicaRecord) error {
			if e := ctx.Err(); e != nil {
				return e
			}
			if record.State == volume.ReplicaAborted || record.NeedsDelivery {
				return nil
			}
			key := record.Request.Key
			entry, ok := s.placement.Load().lookup(client.ID(key.Bucket), client.ObjectID(key.Object))
			if !ok || len(entry.Locations) == 0 || entry.Locations[0].Node != s.control.ledger.node {
				return nil
			}
			if prior, e := s.pendingMutationQuota(record.Request.ID, key); e != nil || prior != nil {
				return e
			}
			credit, e := s.reserveQuotaTicketMemory()
			if e != nil {
				return e
			}
			rows = &pendingQuotaRecoveryRow{record: record, memory: credit, next: rows}
			return nil
		})
		h.Close()
		if err != nil {
			cleanup()
			return err
		}
		for rows != nil {
			row := rows
			rows = row.next
			row.next = nil
			if e := ctx.Err(); e != nil {
				row.memory.Release()
				cleanup()
				return e
			}
			key := row.record.Request.Key
			b, e := s.Bucket(key.Bucket)
			if e != nil {
				row.memory.Release()
				cleanup()
				return e
			}
			d := b.storageDescription()
			device := store.Identity().VolumeID
			q := &s.parallelQuota
			q.mu.Lock()
			if prior := q.pending[row.record.Request.ID]; prior != nil {
				q.mu.Unlock()
				row.memory.Release()
				if prior.key != key {
					cleanup()
					return volume.ErrRequestID
				}
				continue
			}
			tag, e := q.nextAdmissionTagLocked()
			if e != nil {
				q.mu.Unlock()
				row.memory.Release()
				cleanup()
				return e
			}
			ticket := &mutationQuotaTicket{tag: tag, memory: row.memory, volume: device, kind: mutationPhysicalOnlyQuota, restored: store}
			row.memory = nil
			if q.slots == nil {
				q.slots = make(map[uint64]*mutationQuotaTicket)
			}
			q.slots[tag] = ticket
			var usage *bucketUsage
			if !row.record.IsSnapshot() {
				usage = &b.usage
				if !usage.mu.TryLock() {
					s.finishPhysicalQuotaTicketLocked(ticket, volume.ErrPrecondition)
					q.mu.Unlock()
					cleanup()
					return fail(503, "pending quota recovery awaits logical counter; retry")
				}
				next := row.record.Request.Result.Info.Length
				if row.record.Request.Result.Info.Deleted {
					next = 0
				}
				ticket.growth = subtractCapacity(next, row.record.PreviousLength)
				if d.PrefixOwnerID != "" {
					ticket.userDomain = userQuotaDomain(d.PrefixOwnerID)
					ticket.userGrowth = ticket.growth
				}
				if ticket.growth > math.MaxUint64-usage.reservedGrowth || ticket.userGrowth > math.MaxUint64-q.userReserved[ticket.userDomain] {
					usage.mu.Unlock()
					s.finishPhysicalQuotaTicketLocked(ticket, volume.ErrPrecondition)
					q.mu.Unlock()
					cleanup()
					return volume.ErrRange
				}
			}
			e = q.retainPendingMutationQuotaLocked(row.record.Request.ID, key, row.record.PreviousLength, ticket)
			if e == nil && usage != nil {
				ticket.bucket = b
				usage.reservedGrowth += ticket.growth
				usage.activeTickets++
				if ticket.userGrowth != 0 {
					if q.userReserved == nil {
						q.userReserved = make(map[client.ID]uint64)
					}
					q.userReserved[ticket.userDomain] += ticket.userGrowth
				}
			}
			if usage != nil {
				usage.mu.Unlock()
			}
			if e != nil {
				s.finishPhysicalQuotaTicketLocked(ticket, volume.ErrPrecondition)
			}
			q.mu.Unlock()
			if e != nil {
				cleanup()
				return e
			}
		}
	}
	return nil
}

// Explicit pre-exposure rollback ONLY. Exact store pointers distinguish a fresh
// recovery attempt from another attached instance with the same durable ID.
// A busy cold counter returns503; callers must retain the store and retry after
// dropping their administrative masks, never close it with orphan quota state.
func (s *Server) rollbackRestoredMutationQuotas(store *volume.Volume) error {
	q := &s.parallelQuota
	q.mu.Lock()
	defer q.mu.Unlock()
	for request, t := range q.pending {
		if t.restored != store {
			continue
		}
		var u *bucketUsage
		if t.bucket != nil {
			u = &t.bucket.usage
			if !u.mu.TryLock() {
				return fail(503, "pending quota rollback awaits logical counter; retry")
			}
		}
		delete(q.pending, request)
		q.pendingGrowth[t.key.Bucket] -= t.growth
		if q.pendingGrowth[t.key.Bucket] == 0 {
			delete(q.pendingGrowth, t.key.Bucket)
		}
		if u != nil {
			u.reservedGrowth -= t.growth
			u.activeTickets--
			if t.userGrowth != 0 {
				q.userReserved[t.userDomain] -= t.userGrowth
				if q.userReserved[t.userDomain] == 0 {
					delete(q.userReserved, t.userDomain)
				}
			}
			u.mu.Unlock()
		}
		s.finishPhysicalQuotaTicketLocked(t, volume.ErrPrecondition)
	}
	return nil
}

// Aggregate pending logical growth; never walks native records or object keys.
func (s *Server) pendingMutationGrowth(bucket volume.ID) uint64 {
	q := &s.parallelQuota
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.pendingGrowth[bucket]
}

const quotaTicketMemoryBytes = uint64(1024)

// Serving startup initializes the shared pool before requests. No probing or
// unbounded fallback is permitted under a request's native/identity guards.
func (s *Server) reserveQuotaTicketMemory() (*memorybudget.Credit, error) {
	s.memory.mu.Lock()
	pool := s.memory.pool
	s.memory.mu.Unlock()
	if pool == nil {
		return nil, fail(503, "quota memory budget is not initialized")
	}
	_, limit := pool.Usage()
	credit, ok := pool.TryReserveFloor(nil, quotaTicketMemoryBytes, min(limit/8, 1<<20))
	if !ok {
		return nil, fail(503, "quota metadata memory budget busy; retry")
	}
	return credit, nil
}

// Caller holds q.mu. Credits are independent of any frame/socket scope, and
// follow prepared transactions across ACK gaps. Uncertain terminal operations
// transfer their charge until an authoritative volume accounting observation.
func (q *parallelQuotaState) finishTicketMemoryLocked(t *mutationQuotaTicket, quarantine bool) {
	if t.memory == nil {
		return
	}
	if quarantine {
		if q.quarantineMemory == nil {
			q.quarantineMemory = make(map[volume.ID][]*memorybudget.Credit)
		}
		q.quarantineMemory[t.volume] = append(q.quarantineMemory[t.volume], t.memory)
	} else {
		t.memory.Release()
	}
	t.memory = nil
}
func (q *parallelQuotaState) releaseQuarantineMemoryLocked(device volume.ID) {
	for _, credit := range q.quarantineMemory[device] {
		credit.Release()
	}
	delete(q.quarantineMemory, device)
}

// quotaDonationUsage runs under the domain identity stripe and ledger mutex.
// Native physical measurements precede q.mu (native callbacks use v.mu -> q.mu).
// Logical usage and ticket settlement share q.mu, preventing a mixed cut that
// loses a reserved growth while its committed scalar has not yet been observed.
func (s *Server) quotaDonationUsage(domain client.ID, accounting string) (uint64, error) {
	if s.storageWarming.Load() {
		return 0, s.storageUnavailable()
	}
	var members []*Bucket
	var err error
	user := accounting == userQuotaAccounting
	if user {
		owner, ok := s.quotaDomainAccount(domain)
		if !ok {
			return 0, fail(503, "user quota owner unavailable")
		}
		members, _, err = s.parallelUserQuotaMembers(owner.ID)
	} else {
		var b *Bucket
		b, err = s.Bucket(volume.ID(domain))
		members = []*Bucket{b}
	}
	if err != nil {
		return 0, err
	}
	if s.controller != nil {
		for _, b := range members {
			if err := b.validateUsageOwners(s.placement.Load().bucketEntries(client.ID(b.ID()))); err != nil {
				return 0, err
			}
		}
	}
	var used uint64
	if accounting == "physical" {
		used, err = members[0].observedPhysicalUsage()
		if err != nil {
			return 0, err
		}
	}
	// A credit owner need not currently hold this bucket's objects. Establish
	// a cold scalar from maintained native aggregates before q.mu; false
	// forbids scheduling a census when the aggregate cut is unavailable.
	if accounting != "physical" && !user {
		if _, err := members[0].observedLogicalUsage(); err != nil {
			return 0, err
		}
	}
	q := &s.parallelQuota
	q.mu.Lock()
	defer q.mu.Unlock()
	if accounting == "physical" {
		used = addCapacity(used, q.physical[volume.ID(domain)])
		for _, held := range q.quarantine {
			used = addCapacity(used, held[volume.ID(domain)])
		}
		return used, nil
	}
	used, err = s.parallelUserQuotaUsedLocked(members)
	if err != nil {
		return 0, err
	}
	if user {
		return checkedUserQuotaSum(used, q.userReserved[domain])
	}
	u := &members[0].usage
	if !u.mu.TryLock() {
		return 0, &usageAdmissionWait{bucket: members[0]}
	}
	// Re-read committed and reserved together: settlement may have happened
	// between the readiness check above and this final scalar cut.
	placement, revision := members[0].usageStamp()
	current, err := members[0].refreshLogicalUsageStampLocked(placement, revision)
	if err == nil && !current {
		err = &exclusiveMutationRetry{}
	}
	used = addCapacity(u.bytes, u.reservedGrowth)
	u.mu.Unlock()
	return used, err
}
