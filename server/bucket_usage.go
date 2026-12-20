// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"math"
	"sync"
	"time"
)

// The cache contains one scalar per bucket, not one entry per object. Growth
// admission must not walk a million-object index for every ten-byte APPEND.
// A committed placement image invalidates the count after handoff/checkpoint;
// exclusive legacy writes hold this mutex through commit; parallel publishers
// reserve growth and settle committed deltas in short critical sections.
type bucketUsage struct {
	mu                    sync.Mutex
	valid                 bool
	bytes                 uint64
	reservedGrowth        uint64
	activeTickets         uint64
	activeAdmissions      uint64
	bootstrapActive       bool
	bootstrapPending      bool
	backgroundScheduled   bool
	changeSerial          uint64
	replicaProofSequence  uint64
	replicaProofPlacement *placementImage
	replicaProofRevision  uint64
	replicaProofValid     bool
	placement             *placementImage
	generation            uint64 // bucket catalog revision; never an object-content counter
	scope                 [32]byte
	scopeKnown            bool
}

// Caller holds usage.mu. Invalidation must also reject a concurrent census,
// including one that started with an already invalid scalar.
func (u *bucketUsage) invalidate() { u.valid = false; u.changeSerial++ }

// Observation must never reconstruct a COW namespace while holding node
// admission or block behind a publisher settling its usage counters. Unknown
// logical usage is unavailable, not zero and not permission to exceed a quota.
func (b *Bucket) observedCOWLogicalUsage() (uint64, error) {
	u := &b.usage
	if !u.mu.TryLock() {
		return 0, &usageAdmissionWait{bucket: b}
	}
	defer u.mu.Unlock()
	placement, revision := b.usageStamp()
	if current, err := b.refreshLogicalUsageStampLocked(placement, revision); err != nil {
		return 0, err
	} else if !current {
		return 0, fail(503, "bucket logical usage is not available")
	}
	return u.bytes, nil
}

func (b *Bucket) usageStamp() (*placementImage, uint64) {
	s := b.server
	if s.controller != nil {
		return s.placement.Load(), b.storageDescription().Revision
	}
	return nil, b.storageDescription().Revision
}

func (b *Bucket) logicalUsage() (uint64, error) {
	if b.server.storageWarming.Load() {
		return 0, b.server.storageUnavailable()
	}
	return b.primeLogicalUsage()
}

// observedLogicalUsage is the normal request path. Reconstruction belongs to
// explicit recovery/bootstrap, never a capacity probe or quota admission.
func (b *Bucket) observedLogicalUsage() (uint64, error) { return b.observedLogicalUsageMode(true) }
func (b *Bucket) observedLogicalUsageMode(bootstrap bool) (uint64, error) {
	if b.server.storageWarming.Load() {
		return 0, b.server.storageUnavailable()
	}
	if b.server.controller != nil {
		if err := b.validateUsageOwners(b.server.placement.Load().bucketEntries(client.ID(b.ID()))); err != nil {
			return 0, err
		}
	}
	u := &b.usage
	if !u.mu.TryLock() {
		return 0, &usageAdmissionWait{bucket: b}
	}
	defer u.mu.Unlock()
	placement, revision := b.usageStamp()
	if current, err := b.refreshLogicalUsageStampLocked(placement, revision); err != nil {
		return 0, err
	} else if current {
		return u.bytes, nil
	}
	if u.bootstrapActive {
		return 0, fail(503, "bucket logical usage bootstrap is active")
	}
	if u.activeAdmissions != 0 {
		return 0, fail(503, "bucket usage awaits publishers")
	}
	scope, err := b.currentLogicalUsageScope()
	if err != nil {
		return 0, err
	}
	proof := logicalUsageObservation{placement, revision, scope, u.changeSerial, b.logicalCensusTopology()}
	n, exact, err := b.pinnedLogicalUsageReady()
	if err != nil {
		return 0, err
	}
	if !exact {
		var empty bool
		empty, err = b.maintainedZeroLogicalUsage()
		if err != nil {
			return 0, err
		}
		if empty {
			n, exact = 0, true
		}
	}
	if !exact {
		if bootstrap {
			b.scheduleLogicalUsageBootstrapLocked()
		}
		return 0, fail(503, "bucket logical usage requires bootstrap")
	}
	return b.publishLogicalUsageObservationLocked(proof, n)
}

// The proof describes the cut before sampling maintained counters. Keep its
// original scope: a later placement/attach must not label old bytes with a new
// scope and thereby make a stale count reusable by refreshLogicalUsageStampLocked.
type logicalUsageObservation struct {
	placement *placementImage
	revision  uint64
	scope     [32]byte
	serial    uint64
	topology  usageCensusTopology
}

// Caller holds usage.mu; publication/invalidation serials share that mutex.
func (b *Bucket) publishLogicalUsageObservationLocked(proof logicalUsageObservation, n uint64) (uint64, error) {
	u := &b.usage
	scope, err := b.currentLogicalUsageScope()
	if err != nil {
		return 0, err
	}
	placement, revision := b.usageStamp()
	if placement != proof.placement || revision != proof.revision || scope != proof.scope || u.changeSerial != proof.serial || !sameCensusTopology(proof.topology, b.logicalCensusTopology()) {
		return 0, fail(503, "bucket usage changed during observation")
	}
	u.valid, u.bytes, u.placement, u.generation = true, n, proof.placement, proof.revision
	u.scope, u.scopeKnown = proof.scope, true
	return n, nil
}

// Explicit bootstrap/admin recovery may populate a missing scalar. Normal user
// quota admission calls observedCOWLogicalUsage instead and never enters here.
func (b *Bucket) primeLogicalUsage() (uint64, error) {
	if b.storageDescription().PrefixOwnerID != "" {
		return b.bootstrapUserLogicalUsage()
	}
	u := &b.usage
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.bootstrapActive {
		return 0, fail(503, "bucket logical usage bootstrap is active")
	}
	placement, generation := b.usageStamp()
	if current, err := b.refreshLogicalUsageStampLocked(placement, generation); err != nil {
		return 0, err
	} else if current {
		return u.bytes, nil
	}
	// Never scan volumes while a parallel publisher can need this mutex to
	// settle its counters under its Volume handle. Exclusive cold admission
	// waits for those publishers and reconstructs once; stats report unknown.
	if u.activeAdmissions != 0 {
		return 0, fail(503, "bucket usage awaits active publishers")
	}
	scope, err := b.currentLogicalUsageScope()
	if err != nil {
		return 0, err
	}
	var value uint64
	if len(b.storageDescription().ClonePeers) > 0 {
		value, err = b.cowLogicalUsage()
	} else if b.server.storageWarming.Load() {
		var exact bool
		value, exact, err = b.pinnedLogicalUsageReady()
		if err == nil && !exact {
			value, err = b.scanLogicalObjectUsage()
		}
	} else {
		value, err = b.scanLogicalUsage()
	}
	if err != nil {
		return 0, err
	}
	current, currentGeneration := b.usageStamp()
	if current != placement || currentGeneration != generation {
		return 0, fail(503, "bucket placement changed during usage measurement")
	}
	u.valid, u.bytes, u.placement, u.generation = true, value, placement, generation
	u.scope, u.scopeKnown = scope, true
	return value, nil
}

// Caller holds usage.mu. Exclusive callers have closed their Volume handle;
// parallel callers settle before Close while activeAdmissions prevents a cold
// reader from scanning volumes under this mutex. Cache hits never take a Volume
// lock, preventing an inversion or a refresh between publication and adjustment.
func (b *Bucket) updateUsage(old, next uint64, repeated bool, err error) {
	u := &b.usage
	u.changeSerial++
	if err != nil {
		var published interface{ MayHavePublished() bool }
		if errors.As(err, &published) && published.MayHavePublished() {
			u.invalidate()
			return
		}

		// Rejected preconditions/capacity do not change logical lengths.
		// Immutable create-if-absent probes and capacity handoff retries are
		// common; invalidating here turns each retry into a full bucket scan.
		// Ambiguous backend errors still invalidate the count conservatively.
		if !errors.Is(err, volume.ErrPrecondition) && !errors.Is(err, volume.ErrBusy) &&
			!(errors.Is(err, volume.ErrFull) && !errors.Is(err, volume.ErrRecovery)) {
			u.invalidate()
		}
		return
	}
	if repeated || !u.valid {
		return
	}
	placement, generation := b.usageStamp()
	if placement != u.placement || generation != u.generation || old > u.bytes || next > math.MaxUint64-(u.bytes-old) {
		u.invalidate()
		return
	}
	u.bytes = u.bytes - old + next
}

// Fully pinned single-copy maps have one physical record per logical object.
// Maintained ownership counters therefore give the exact logical total without
// walking every object on a cold quota/dashboard read. Unbound maps, replicas
// and inherited COW views keep the logical merge path.
func (b *Bucket) pinnedLogicalUsage() (uint64, bool, error) {
	if b.server.storageWarming.Load() {
		return 0, true, b.server.storageUnavailable()
	}
	return b.pinnedLogicalUsageReady()
}
func (b *Bucket) pinnedLogicalUsageReady() (uint64, bool, error) {
	s := b.server
	inherited := len(b.storageDescription().ClonePeers) != 0
	if s.controller == nil {
		if inherited {
			return 0, false, nil
		}
		stores := b.volumesFor(b.storageDescription())
		if len(stores) != 1 {
			return 0, false, nil
		}
		snapshot, err := stores[0].TryUsageSnapshot(s.quotaOwnership(stores[0]))
		if err != nil {
			return 0, true, foregroundUsageError(err)
		}
		for _, row := range snapshot.Owned {
			if row.Bucket == b.ID() {
				return row.Logical, true, nil
			}
		}
		return 0, true, nil
	}
	placement := s.placement.Load()
	if placement == nil || s.control == nil || s.control.ledger == nil {
		return 0, false, nil
	}
	entries := placement.bucketEntries(client.ID(b.ID()))
	if err := b.validateUsageOwners(entries); err != nil {
		return 0, true, err
	}
	if len(entries) == 0 {
		return 0, false, nil
	}
	// Logical usage counts only the child's local primary ranges, including
	// inherited objects (cowReadGraphPage's local filter uses the first owner).
	// A complete stable foreign-primary map therefore proves zero even when
	// local replicas or ancestor payloads exist. It says nothing about absence
	// or availability of those objects on their owners.
	if stableForeignPrimaryCoverage(entries, s.control.ledger.node) {
		return 0, true, nil
	}
	if inherited {
		return 0, false, nil
	}
	for _, entry := range entries {
		if entry.State != 0 || len(entry.Locations) != 1 || entry.Locations[0].Role != 0 {
			return 0, false, nil
		}
	}
	// Unbound placement may contain interrupted copies on multiple volumes.
	// Exact zero counters exclude candidates without reading object descriptors.
	// At most one nonempty candidate then proves there are no duplicate copies.
	stores := s.quotaVolumes()
	unbound := false
	for _, entry := range entries {
		unbound = unbound || entry.Locations[0].Volume == (client.ID{})
	}
	nonempty := 0
	stamp := inventoryStamp(entries, client.ID{})
	var total uint64
	for _, v := range stores {
		snapshot, err := v.TryUsageSnapshot(s.quotaOwnership(v))
		if err != nil {
			return 0, true, foregroundUsageError(err)
		}
		for _, u := range snapshot.Owned {
			if u.Bucket != b.ID() {
				continue
			}
			// Objects excludes tombstones; physical metadata includes them and
			// zero-length objects, so neither can falsely certify an empty disk.
			if u.Physical != 0 || u.Logical != 0 || u.Objects != 0 {
				nonempty++
			}
			if unbound && nonempty > 1 {
				return 0, false, nil
			}
			if u.Logical > math.MaxUint64-total {
				return 0, true, volume.ErrRange
			}
			total += u.Logical
		}
	}
	if inventoryStamp(s.placement.Load().bucketEntries(client.ID(b.ID())), client.ID{}) != stamp {
		return 0, true, fail(503, "bucket ownership changed during usage measurement")
	}
	return total, true, nil
}

// buildPlacement already validates complete committed maps. Check coverage
// defensively here too: an absent, partial, held or malformed map is unknown,
// never a proof of zero. No ancestor/native metadata is needed for this proof.
func stableForeignPrimaryCoverage(entries []client.RangeEntry, local client.ID) bool {
	return local != (client.ID{}) && stablePrimaryCoverage(entries, local)
}

// A zero excluded node validates the full partition regardless of ownership.
func stablePrimaryCoverage(entries []client.RangeEntry, excluded client.ID) bool {
	if len(entries) == 0 {
		return false
	}
	var expected client.ObjectID
	toEnd := false
	for _, entry := range entries {
		if toEnd || entry.Start != expected || entry.State != 0 || entry.PolicyVersion == 0 || entry.OwnerEpoch == 0 || len(entry.Locations) == 0 || len(entry.Locations) > 256 {
			return false
		}
		first := entry.Locations[0]
		if first.Role != 0 || first.Node == (client.ID{}) || first.Node == excluded {
			return false
		}
		primaries := 0
		for _, loc := range entry.Locations {
			if loc.Node == (client.ID{}) || loc.Role > 4 || loc.Class > 3 {
				return false
			}
			if loc.Role == 0 {
				primaries++
			}
		}
		if primaries != 1 {
			return false
		}
		var err error
		expected, toEnd, err = client.RangeEnd(entry.Start, entry.PrefixBits)
		if err != nil {
			return false
		}
	}
	return toEnd
}

// Prefix bootstrap excludes publishers only in this namespace. The mutex is
// never held during metadata RPCs, so range/admin/global quota locks cannot be
// held waiting on an offline ancestor. Identity changes discard the cold cut.
func (b *Bucket) bootstrapUserLogicalUsage() (uint64, error) {
	u := &b.usage
	u.mu.Lock()
	placement, revision := b.usageStamp()
	current, err := b.refreshLogicalUsageStampLocked(placement, revision)
	if err != nil {
		u.mu.Unlock()
		return 0, err
	}
	if current {
		n := u.bytes
		u.mu.Unlock()
		return n, nil
	}
	if u.bootstrapActive {
		u.mu.Unlock()
		return 0, fail(503, "account usage bootstrap is in progress")
	}
	if u.activeAdmissions != 0 {
		u.bootstrapPending = true
		u.mu.Unlock()
		return 0, fail(503, "account usage bootstrap awaits active publishers")
	}
	scope, err := b.currentLogicalUsageScope()
	if err != nil {
		u.mu.Unlock()
		return 0, err
	}
	u.bootstrapActive = true
	u.bootstrapPending = false
	u.invalidate()
	u.mu.Unlock()
	var n uint64
	if len(b.storageDescription().ClonePeers) > 0 {
		n, err = b.cowLogicalUsage()
	} else if b.server.storageWarming.Load() {
		var exact bool
		n, exact, err = b.pinnedLogicalUsageReady()
		if err == nil && !exact {
			n, err = b.scanLogicalObjectUsage()
		}
	} else {
		n, err = b.scanLogicalUsage()
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	u.bootstrapActive = false
	if err != nil {
		return 0, err
	}
	after, afterRevision := b.usageStamp()
	afterScope, scopeErr := b.currentLogicalUsageScope()
	if scopeErr != nil {
		return 0, scopeErr
	}
	if after != placement || afterRevision != revision || afterScope != scope || u.activeAdmissions != 0 {
		return 0, fail(503, "account usage scope changed during bootstrap")
	}
	u.valid, u.bytes, u.placement, u.generation = true, n, placement, revision
	u.scope, u.scopeKnown = scope, true
	return n, nil
}

// The last publisher wakes only a bootstrap that actually observed its active
// publication. Call after releasing node/quota/usage critical sections.
func (b *Bucket) wakePendingUserQuotaBootstrap() {
	u := &b.usage
	u.mu.Lock()
	wake := u.bootstrapPending && u.activeAdmissions == 0
	if wake {
		u.bootstrapPending = false
	}
	u.mu.Unlock()
	if wake {
		b.server.requestUserQuotaBootstrap()
	}
}

// At most two node-local workers reconstruct missing scalars with the existing
// primary-only deduplicating census. A bucket bootstrap fence and short mutex
// sections protect each cut; census IO never holds node admission. Publishers
// in that bucket retry while other buckets stay live.
// A failed/cancelled reconstruction leaves UNKNOWN and the next probe retries.
func (b *Bucket) scheduleLogicalUsageBootstrapLocked() {
	u := &b.usage
	s := b.server
	d := b.storageDescription()
	if u.backgroundScheduled || u.activeAdmissions != 0 || d.PrefixOwnerID != "" || s.ctx == nil || s.ctx.Err() != nil {
		return
	}
	if len(d.ClonePeers) != 0 && !b.automaticCOWUsageAvailable() {
		return
	}
	if s.controller != nil {
		entries := s.placement.Load().bucketEntries(client.ID(b.ID()))
		if len(entries) == 0 {
			return
		}
		for _, e := range entries {
			// Lost ranges retain a repair owner. Their surviving/new canonical
			// records still count toward quota; HOLD/recovery transitions do not.
			if e.State != 0 && e.State != 5 {
				return
			}
			primaries := 0
			for _, loc := range e.Locations {
				if loc.Role == 0 {
					primaries++
				} else if loc.Role != 1 {
					return
				}
			}
			if primaries != 1 {
				return
			}
		}
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if s.usageBootstrapSlot == nil {
		s.usageBootstrapSlot = make(chan struct{}, 2)
	}
	select {
	case s.usageBootstrapSlot <- struct{}{}:
	default:
		s.mu.Unlock()
		return
	}
	u.backgroundScheduled = true
	s.workers.Add(1)
	s.mu.Unlock()
	go func() {
		defer s.workers.Done()
		defer func() { <-s.usageBootstrapSlot }()
		u.mu.Lock()
		if u.activeAdmissions != 0 || u.bootstrapActive || s.ctx.Err() != nil {
			u.backgroundScheduled = false
			u.mu.Unlock()
			return
		}
		placement, revision := b.usageStamp()
		// Scheduling never certifies a later descriptor or read graph. A new
		// namespace/prefix mode must be scheduled afresh with its own proof.
		if revision != d.Revision {
			u.backgroundScheduled = false
			u.mu.Unlock()
			return
		}
		if current, err := b.refreshLogicalUsageStampLocked(placement, revision); current || err != nil {
			u.backgroundScheduled = false
			u.mu.Unlock()
			return
		}
		scope, err := b.currentLogicalUsageScope()
		if err != nil {
			u.backgroundScheduled = false
			u.mu.Unlock()
			return
		}
		if len(d.ClonePeers) != 0 && !b.automaticCOWUsageAvailable() {
			u.backgroundScheduled = false
			u.mu.Unlock()
			return
		}
		currentPlacement, currentRevision := b.usageStamp()
		currentScope, scopeErr := b.currentLogicalUsageScope()
		if scopeErr != nil || currentPlacement != placement || currentRevision != revision || currentScope != scope {
			u.backgroundScheduled = false
			u.mu.Unlock()
			return
		}
		serial := u.changeSerial
		topology := b.logicalCensusTopology()
		u.bootstrapActive = true
		u.mu.Unlock()
		// Only the bucket fence spans the census. Invalidators never wait for
		// storage IO while holding node admission, and every page releases handles.
		ctx, cancel := context.WithTimeout(s.ctx, time.Hour)
		defer cancel()
		var n uint64
		if len(d.ClonePeers) != 0 {
			n, err = b.cowLogicalUsageContext(ctx)
		} else {
			n, err = b.scanLogicalObjectUsageContext(ctx)
		}
		// Retry only the short publication cut after unrelated contention;
		// never throw away a completed census merely because another bucket
		// was publishing at that instant.
		for err == nil && ctx.Err() == nil {
			admission, admitErr := acquireObjectAdmission(ctx, b, principal{cowInternal: true}, volume.ObjectID{}, volume.ID{}, false, nil)
			if admitErr != nil {
				err = admitErr
				break
			}
			{
				if u.mu.TryLock() {
					after, afterRevision := b.usageStamp()
					afterScope, scopeErr := b.currentLogicalUsageScope()
					if scopeErr == nil && ctx.Err() == nil && u.changeSerial == serial && after == placement && afterRevision == revision && afterScope == scope && sameCensusTopology(topology, b.logicalCensusTopology()) && (len(d.ClonePeers) == 0 || b.automaticCOWUsageAvailable()) {
						u.valid, u.bytes, u.placement, u.generation = true, n, placement, revision
						u.scope, u.scopeKnown = scope, true
					}
					u.mu.Unlock()
					admission.Close()
					break
				}
				admission.Close()
			}
			select {
			case <-ctx.Done():
			case <-time.After(time.Millisecond):
			}
		}
		u.mu.Lock()
		u.backgroundScheduled, u.bootstrapActive = false, false
		u.mu.Unlock()
	}()
}

// Actual attached/recovery volume pointers are part of the census cut. Bucket
// metadata alone does not change when an unbound namespace gains a new disk.
type usageCensusTopology struct {
	generation uint64
	stores     map[*volume.Volume]struct{}
}

func (b *Bucket) logicalCensusTopology() usageCensusTopology {
	stores := make(map[*volume.Volume]struct{})
	candidates := b.volumesFor(b.storageDescription())
	if len(b.storageDescription().ClonePeers) != 0 {
		candidates = b.server.quotaVolumes()
	}
	for _, v := range candidates {
		stores[v] = struct{}{}
	}
	b.server.mu.RLock()
	for _, m := range b.server.recoveryVolumes {
		stores[m.store] = struct{}{}
	}
	generation := b.server.cfg.Generation
	b.server.mu.RUnlock()
	return usageCensusTopology{generation, stores}
}
func sameCensusTopology(a, b usageCensusTopology) bool {
	if a.generation != b.generation || len(a.stores) != len(b.stores) {
		return false
	}
	for v := range a.stores {
		if _, ok := b.stores[v]; !ok {
			return false
		}
	}
	return true
}

// Direct admin/replica publications run under exclusive node admission and
// invalidate this bucket's census before publishing. Unrelated buckets never
// invalidate each other's reconstruction.
func (s *Server) noteBucketUsagePublication(id volume.ID) {
	if id == systemBucket {
		return
	}
	s.bucketMu.RLock()
	b := s.bucketsByID[id]
	s.bucketMu.RUnlock()
	if b == nil {
		return
	}
	b.usage.mu.Lock()
	b.usage.changeSerial++
	b.usage.mu.Unlock()
}
func (s *Server) noteRecordUsagePublication(records []volume.ObjectRecord) {
	seen := make(map[volume.ID]struct{})
	for _, record := range records {
		if _, ok := seen[record.Key.Bucket]; !ok {
			seen[record.Key.Bucket] = struct{}{}
			s.noteBucketUsagePublication(record.Key.Bucket)
		}
	}
}

// A missing pinned disk is unavailable data. Even exact counters for every
// remaining volume cannot certify that this node's omitted owner is empty.
func (b *Bucket) validateUsageOwners(entries []client.RangeEntry) error {
	s := b.server
	if s.controller == nil || s.control == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, entry := range entries {
		for _, loc := range entry.Locations {
			if loc.Node != s.control.ledger.node || loc.Role > 1 || loc.Volume == (client.ID{}) {
				continue
			}
			m := s.volumes[loc.Volume.String()]
			if m == nil || m.config.System {
				return fail(503, "bucket usage owner volume is unavailable")
			}
		}
	}
	return nil
}

// Aggregate zero is an exact logical zero even when copies cannot otherwise
// be deduplicated. This proves fresh empty namespaces without a cold scan;
// neither a missing owner nor unaccounted repaired/lost range can qualify.
func (b *Bucket) maintainedZeroLogicalUsage() (bool, error) {
	s := b.server
	if len(b.storageDescription().ClonePeers) != 0 {
		return false, nil
	}
	if s.controller != nil {
		entries := s.placement.Load().bucketEntries(client.ID(b.ID()))
		if len(entries) == 0 {
			return false, nil
		}
		for _, e := range entries {
			if e.State != 0 {
				return false, nil
			}
		}
	}
	stores := s.quotaVolumes()
	if len(stores) == 0 {
		return false, nil
	}
	for _, v := range stores {
		snap, err := v.TryUsageSnapshot(s.quotaOwnership(v))
		if errors.Is(err, volume.ErrBusy) {
			return false, nil
		}
		if err != nil {
			return false, foregroundUsageError(err)
		}
		for _, row := range snap.Owned {
			if row.Bucket == b.ID() && row.Logical != 0 {
				return false, nil
			}
		}
	}
	return true, nil
}

// A pinned remote read ancestor cannot gain newly visible native records when
// another volume attaches. Unbound remote ancestors have no topology cut in
// this protocol, so only existing explicit administration may measure them.
func (b *Bucket) automaticCOWUsageAvailable() bool {
	s := b.server
	if s.controller == nil {
		return true
	}
	graph, err := s.cowTopology()
	if err != nil {
		return false
	}
	placement := s.placement.Load()
	if placement == nil {
		return false
	}
	pending := []volume.ID{b.ID()}
	seen := make(map[volume.ID]bool)
	for len(pending) > 0 {
		id := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if seen[id] {
			continue
		}
		seen[id] = true
		entries := placement.bucketEntries(client.ID(id))
		if len(entries) == 0 {
			return false
		}
		for _, entry := range entries {
			if entry.State != 0 {
				return false
			}
			primaries := 0
			for _, loc := range entry.Locations {
				if loc.Role != 0 {
					continue
				}
				primaries++
				if loc.Node == s.control.ledger.node {
					continue
				}
				if loc.Volume == (client.ID{}) {
					return false
				}
				s.peerStatsMu.RLock()
				peer := s.peerStats[loc.Node]
				available := false
				if peer != nil && peer.online && peer.connection != nil && peer.snapshot != nil && peer.snapshot.Node == peer.connection.Node && peer.snapshot.BootID == peer.connection.Boot && time.Since(peer.lastSeen) < 10*time.Second {
					for _, v := range peer.snapshot.Volumes {
						if v.ID == loc.Volume && (v.State == uint8(volume.Active) || v.State == uint8(volume.Draining)) {
							available = true
							break
						}
					}
				}
				s.peerStatsMu.RUnlock()
				if !available {
					return false
				}
			}
			if primaries != 1 {
				return false
			}
		}
		pending = append(pending, graph.readPeers[id]...)
	}
	return true
}

// Attaching native records can extend inherited namespaces without changing
// clone graph metadata. Invalidate every local logical view in that component.
func (s *Server) invalidateAttachedLogicalUsage(rows []volume.BucketStorage) {
	affected := make(map[volume.ID]bool)
	graph, err := s.cowTopology()
	for _, row := range rows {
		affected[row.Bucket] = true
		if err == nil {
			for _, id := range graph.graph.component(row.Bucket) {
				affected[id] = true
			}
		}
	}
	if err != nil {
		for _, d := range s.bucketSnapshots() {
			affected[mustBucketID(d.ID)] = true
		}
	}
	for id := range affected {
		bucket, err := s.Bucket(id)
		if err != nil {
			continue
		}
		bucket.usage.mu.Lock()
		bucket.usage.invalidate()
		bucket.usage.mu.Unlock()
	}
}
