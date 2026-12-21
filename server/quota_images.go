// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"slices"
	"sync"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Storage callbacks run under a volume lock. The dedicated quota reservation
// mutex may be acquired here; it must never acquire volume/node/config/range
// locks. Configuration remains immutable while a mutation holds admission.
type quotaUsageImage struct {
	volumes map[volume.ID][]volume.BucketStorage
	all     map[volume.ID][]volume.BucketStorage
}

// Admission reads current under parallelQuota.mu. Statistics and management
// share an immutable copy, built only when they request a changed image.
type quotaUsageStore struct {
	mu                sync.Mutex
	current, snapshot *quotaUsageImage
	// Protected by parallelQuota.mu, like admission reads of current.
	reserves reserveSnapshot
	byDevice map[client.ID]uint64
}

func (image *quotaUsageImage) clone() *quotaUsageImage {
	if image == nil {
		return nil
	}
	dup := &quotaUsageImage{volumes: make(map[volume.ID][]volume.BucketStorage), all: make(map[volume.ID][]volume.BucketStorage)}
	for k, v := range image.volumes {
		dup.volumes[k] = slices.Clone(v)
	}
	for k, v := range image.all {
		dup.all[k] = slices.Clone(v)
	}
	return dup
}
func (q *quotaUsageStore) Load() *quotaUsageImage {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.snapshot == nil {
		q.snapshot = q.current.clone()
	}
	return q.snapshot
}
func changedStorage(rows []volume.BucketStorage, old, next volume.BucketStorage) (int, volume.BucketStorage) {
	i, found := storageIndex(rows, old.Bucket)
	if !found || rows[i].Physical < old.Physical {
		return -1, volume.BucketStorage{}
	}
	next.Physical += rows[i].Physical - old.Physical
	return i, next
}

type quotaPolicyImage struct {
	physical      map[volume.ID]BucketPolicy
	source        *systemView // identifies bulk control installs which bypass publishBucket
	descriptions  []BucketDescription
	prefixBuckets map[string][]volume.ID
	prefixDomains map[client.ID]client.ID
}

func (s *Server) publishQuotaUsageSnapshot(id volume.ID, snapshot volume.StorageSnapshot) {
	usage, all := snapshot.Owned, snapshot.All
	q := &s.parallelQuota
	q.mu.Lock()
	defer q.mu.Unlock()
	// Convert exactly this publication's reservations into committed usage in
	// one critical section. Other volumes cannot see both or neither charge.
	if t := q.slots[snapshot.AdmissionTag]; snapshot.AdmissionTag != 0 && t != nil && !t.finished && t.volume == id {
		q.releasePhysicalLocked(t)
	}
	if charges := q.quarantine[id]; charges != nil {
		for bucket, n := range charges {
			q.physical[bucket] -= n
			if q.physical[bucket] == 0 {
				delete(q.physical, bucket)
			}
		}
		delete(q.quarantine, id)
		q.releaseQuarantineMemoryLocked(id)
	}
	if snapshot.Unchanged {
		return
	}
	store := &s.quotaUsage
	store.mu.Lock()
	defer store.mu.Unlock()
	store.snapshot = nil
	delete(store.byDevice, client.ID(id))
	if store.current == nil {
		store.current = &quotaUsageImage{volumes: make(map[volume.ID][]volume.BucketStorage), all: make(map[volume.ID][]volume.BucketStorage)}
	}
	current := store.current
	if d := snapshot.Delta; d != nil {
		if i, row := changedStorage(current.all[id], d.Before, d.After); i >= 0 {
			current.all[id][i] = row
		}
		if i, row := changedStorage(current.volumes[id], d.BeforeOwned, d.AfterOwned); i >= 0 {
			current.volumes[id][i] = row
		}
		return
	}
	current.volumes[id] = usage
	current.all[id] = all
}

type quotaRangeDelta struct {
	bucket                      client.ID
	sequence, logical, physical uint64
	source                      bool
}
type quotaRangeImage struct {
	sequence uint64
	deltas   []quotaRangeDelta
	blocked  map[client.ID]bool
	held     map[client.ID]uint64
}

func (r *rangeManager) publishQuotaRangesLocked() {
	image := &quotaRangeImage{sequence: r.journal.currentSequence(), blocked: make(map[client.ID]bool), held: make(map[client.ID]uint64)}
	for _, t := range r.txns {
		if t.plan.ReplicaAdd || t.plan.ReplicaRemove || t.plan.ReplicaRelocate {
			continue
		}
		if t.plan.Source == r.node && t.plan.Source != t.plan.Target && t.sourceReady.RecordSequence != 0 && t.decision == nil && !t.aborted && !t.forceRetired {
			image.held[t.plan.Before.Bucket] = addCapacity(image.held[t.plan.Before.Bucket], t.quotaUsed)
		}
		if r.active(t) && t.plan.Source == r.node && t.plan.ram() && t.sourceBoot != r.server.boot && t.decision == nil {
			image.blocked[t.plan.Before.Bucket] = true
		}
		if t.decision == nil || t.plan.Source == t.plan.Target {
			continue
		}
		if t.plan.Source != r.node && t.plan.Target != r.node {
			continue
		}
		image.deltas = append(image.deltas, quotaRangeDelta{bucket: t.plan.Before.Bucket, sequence: t.commitProof.RecordSequence, logical: t.decision.LogicalUsed, physical: t.decision.QuotaUsed, source: t.plan.Source == r.node})
	}
	r.server.quotaRanges.Store(image)
}

func (s *Server) heldPhysicalQuota(id client.ID) uint64 {
	if image := s.quotaRanges.Load(); image != nil {
		return image.held[id]
	}
	return 0
}
