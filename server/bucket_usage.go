// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"errors"
	"math"
	"sync"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// The cache contains a scalar and bounded range totals per bucket. Growth
// admission must not walk a million-object index for every ten-byte APPEND.
// A committed placement image invalidates the count after handoff/checkpoint;
// exclusive legacy writes hold this mutex through commit; parallel publishers
// reserve growth and settle committed deltas in short critical sections.
type bucketUsage struct {
	slices                logicalSlices
	mu                    sync.Mutex
	valid                 bool
	bytes                 uint64
	reservedGrowth        uint64
	activeTickets         uint64
	activeAdmissions      uint64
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
func (u *bucketUsage) invalidate() { u.valid = false; u.slices = nil; u.changeSerial++ }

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
	return b.observedLogicalUsage()
}

// observedLogicalUsage is the normal request path. Reconstruction belongs to
// explicit recovery/bootstrap, never a capacity probe or quota admission.
func (b *Bucket) observedLogicalUsage() (uint64, error) {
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
	u.slices = nil
	u.valid, u.bytes, u.placement, u.generation = true, n, proof.placement, proof.revision
	u.scope, u.scopeKnown = proof.scope, true
	return n, nil
}

// Caller holds usage.mu. Exclusive callers have closed their Volume handle;
// parallel callers settle before Close while activeAdmissions prevents a cold
// reader from scanning volumes under this mutex. Cache hits never take a Volume
// lock, preventing an inversion or a refresh between publication and adjustment.
func (b *Bucket) updateUsage(key volume.ObjectID, old, next uint64, repeated bool, err error) {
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
	var row client.RangeEntry
	if placement != nil {
		row, _ = placement.lookup(client.ID(b.ID()), client.ObjectID(key))
	}
	u.adjustSlice(key, old, next, row)
	u.bytes = u.bytes - old + next
}

func (b *Bucket) pinnedLogicalUsageReady() (uint64, bool, error) {
	s := b.server
	inherited := false
	for _, edge := range b.storageDescription().ClonePeers {
		if edge.Direction != "child" {
			inherited = true
			break
		}
	}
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
	var primaryBytes uint64
	bound := true
	exact := true
	for _, entry := range entries {
		// HOLD has no active local quota owner. Its bytes are charged by
		// takeover validation before the restored range becomes writable.
		if entry.State == 4 {
			continue
		}
		if (entry.State != 0 && entry.State != 5) || len(entry.Locations) == 0 || entry.Locations[0].Role != 0 {
			return 0, false, nil
		}
		loc := entry.Locations[0]
		if loc.Node != s.control.ledger.node {
			continue
		}
		if loc.Volume == (client.ID{}) {
			if len(entry.Locations) > 1 {
				return 0, false, nil
			}
			bound = false
			continue
		}
		s.mu.RLock()
		v := s.volumes[loc.Volume.String()]
		s.mu.RUnlock()
		if v == nil {
			return 0, false, fail(503, "primary volume unavailable")
		}
		counts, known, err := v.store.TryQueryAccountingRange(volume.AccountingRange{Bucket: b.ID(), Start: volume.ObjectID(entry.Start), PrefixBits: entry.PrefixBits})
		if err != nil {
			return 0, false, foregroundUsageError(err)
		}
		if !known {
			exact = false
			continue
		}
		if inherited {
			// A whole-bucket clone cut applies to the sole primary only.
			// Private writes, including empty objects and tombstones, invalidate it.
			if len(entries) != 1 || entry.PrefixBits != 0 || counts.Ordinary.Records != 0 || counts.Imported.Records != 0 {
				return 0, false, nil
			}
			q := findQuota(s.currentSystem.Load(), client.ID(b.ID()))
			if q == nil || q.CloneBytes == nil {
				return 0, false, nil
			}
			return *q.CloneBytes, true, nil
		}
		for _, n := range []uint64{counts.Ordinary.Logical, counts.Imported.Logical} {
			if math.MaxUint64-primaryBytes < n {
				return 0, false, volume.ErrRange
			}
			primaryBytes += n
		}
	}
	if bound && exact {
		return primaryBytes, true, nil
	}
	if inherited {
		return 0, false, nil
	}
	// A boundary-only split preserves ownership but may leave a child
	// without an individual counter. Bound single-copy partitions can sum
	// authoritative per-volume counters, excluding staged and obsolete data.
	if !exact {
		if !bound || !stablePrimaryCoverage(entries, client.ID{}) {
			return 0, false, nil
		}
		for _, row := range entries {
			if len(row.Locations) != 1 || row.Locations[0].Volume == (client.ID{}) {
				return 0, false, nil
			}
		}
	}
	// Unbound placement may contain interrupted copies on multiple volumes.
	// Exact zero counters exclude candidates without reading object descriptors.
	// At most one nonempty candidate then proves there are no duplicate copies.
	stores := s.quotaVolumes()
	nonempty := 0
	stamp := inventoryStamp(entries, client.ID{})
	var total uint64
	for _, v := range stores {
		u, err := v.TryOwnedBucket(s.quotaOwnership(v), b.ID())
		if err != nil {
			return 0, true, foregroundUsageError(err)
		}
		// Records includes tombstones and empty objects.
		if u.Records != 0 || u.Logical != 0 || u.Objects != 0 || u.Metadata != 0 || u.Payload != 0 {
			nonempty++
		}
		if !bound && nonempty > 1 {
			return 0, false, nil
		}
		if u.Logical > math.MaxUint64-total {
			return 0, true, volume.ErrRange
		}
		total += u.Logical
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
