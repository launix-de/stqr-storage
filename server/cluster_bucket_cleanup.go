// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"errors"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"

	"sort"
	"time"
)

const peerBucketPurge uint16 = 0x1049

// A committed DELETING catalog entry is the durable cleanup intent. Peer
// requests only observe completion, never perform bulk work inside ALL/control.
// Empty claim is the new status-only form; old claim-bearing requests are also
// status-only, so mixed-version callers cannot pin cleanup inside a generation.
func (s *Server) purgeDeletedBucket(body []byte, actor client.ID) ([]byte, error) {
	d := client.Decoder{B: body}
	raw := d.Blob()
	bucket, revision := volume.ID(d.ID()), d.U64()
	var sequence uint64
	if len(d.B) > 0 {
		sequence = d.U64()
	}
	if d.Done() != nil || bucket == systemBucket || s.control == nil {
		return nil, fail(403, "invalid bucket cleanup status")
	}
	view := s.currentSystem.Load()
	if view == nil || !hasControlNode(membershipIDs(view.manifest.Membership), actor) {
		return nil, fail(403, "cleanup status requires a cluster member")
	}
	if len(raw) > 0 {
		claim, err := decodeControlClaim(raw)
		if err != nil || claim.Round.Initiator != actor {
			return nil, fail(403, "invalid legacy cleanup claim")
		}
	}
	b, err := s.Bucket(bucket)
	if err != nil {
		return nil, err
	}
	desc := b.Describe()
	if desc.State != BucketDeleting && (!desc.CloneDetach || len(desc.ClonePeers) == 0) || desc.Revision != revision {
		return nil, errControlConflict
	}
	if len(desc.ClonePeers) > 0 {
		c, release := s.scopes.pinPGCatalog()
		defer release()
		if c != nil && c.sequence == sequence && sequence == view.manifest.Sequence {
			if c.cloneProgress(bucket).done {
				return nil, nil
			}
		}
		return nil, fail(503, "clone preservation still in progress")
	}
	if sequence != 0 {
		return nil, errControlConflict
	}
	// Status must never wait for a physical cleanup fence while the caller
	// holds cluster-controller admission. Retry the observation next tick.
	if !s.cleanupMu.TryLock() {
		return nil, fail(503, "bucket cleanup status is busy")
	}
	job := s.cleanupJobs[bucket]
	done := job != nil && job.done
	s.cleanupMu.Unlock()
	if !done {
		return nil, fail(503, "bucket cleanup continues in idle cycles")
	}
	return nil, nil
}

// Cursors are advisory; the committed DELETING description remains the durable
// intent. A returned generation is confirmed before any cursor/completion moves.
type cleanupVolumeProgress struct {
	id                        volume.ID
	objectsDone, requestsDone bool
	scrubDone                 bool
	objectAfter               *volume.ObjectID
	receiptAfter              *volume.RequestRecord
	checkpoint                uint64
}
type bucketCleanupJob struct {
	volumes []cleanupVolumeProgress
	done    bool
}

// A sweep freezes its participant set. Newly deleting buckets join the next
// sweep, so receipts before the current cursor cannot be missed.
type cleanupReceiptSweep struct {
	after   *volume.ID
	buckets map[volume.ID]*cleanupVolumeProgress
}

const cleanupMaxWait = 250 * time.Millisecond

// A window limits time spent admitting pages, never the number of keys.
// A fence already in flight must finish even when the catalog changes.
const cleanupWindow = 50 * time.Millisecond

func (s *Server) continueReclamation(sequence uint64) <-chan time.Time {
	view := s.currentSystem.Load()
	if view == nil || view.manifest.Sequence != sequence || s.ctx.Err() != nil {
		return nil
	}
	worked := s.reclaimWindow(view, time.Now().Add(cleanupWindow))
	s.cleanupMu.Lock()
	defer s.cleanupMu.Unlock()
	if view != s.currentSystem.Load() {
		return nil
	}
	for _, job := range s.cleanupJobs {
		if !job.done {
			if !worked || s.ioPriority.users.Load() > 0 {
				return time.After(25 * time.Millisecond)
			}
			return time.After(0)
		}
	}
	if s.cleanupView != view {
		return time.After(25 * time.Millisecond)
	}
	return nil
}

func (s *Server) refreshCleanupJobs(view *systemView) {
	if s.cleanupJobs == nil {
		s.cleanupJobs = map[volume.ID]*bucketCleanupJob{}
	}
	if s.cleanupReceipts == nil {
		s.cleanupReceipts = map[volume.ID]*cleanupReceiptSweep{}
	}
	if s.cleanupView == view {
		return
	}
	pending := map[volume.ID]bool{}
	s.cleanupOrder = nil
	for _, desc := range view.descriptions {
		if desc.State != BucketDeleting || desc.DeletionComplete || len(desc.ClonePeers) > 0 {
			continue
		}
		id := newVolumeID(desc.ID)
		pending[id] = true
		s.cleanupOrder = append(s.cleanupOrder, id)
		if s.cleanupJobs[id] != nil {
			continue
		}
		job := &bucketCleanupJob{}
		s.mu.RLock()
		for _, v := range s.volumes {
			if !v.config.System {
				job.volumes = append(job.volumes, cleanupVolumeProgress{id: v.store.Identity().VolumeID})
			}
		}
		s.mu.RUnlock()
		sort.Slice(job.volumes, func(i, j int) bool { return job.volumes[i].id.String() < job.volumes[j].id.String() })
		s.cleanupJobs[id] = job
	}
	sort.Slice(s.cleanupOrder, func(i, j int) bool { return s.cleanupOrder[i].String() < s.cleanupOrder[j].String() })
	for id := range s.cleanupJobs {
		if !pending[id] {
			delete(s.cleanupJobs, id)
		}
	}
	for volumeID, sweep := range s.cleanupReceipts {
		for id := range sweep.buckets {
			if !pending[id] {
				delete(sweep.buckets, id)
			}
		}
		if len(sweep.buckets) == 0 {
			delete(s.cleanupReceipts, volumeID)
		}
	}
	// Keep existing sweeps/cursors across unrelated catalog edits. Removed
	// participants are revalidated against the current description before work.
	s.cleanupView = view
}

// DELETING is an irreversible committed fence: admin updates and clone creation
// reject that state. Physical cleanup therefore needs only the volume lock and
// a fresh description check, never node admission across I/O. Waiting for a
// starved volume happens without any node lock.
func (s *Server) openCleanupVolume(id volume.ID, overdue bool) (*volume.Handle, *volume.Volume) {
	s.mu.RLock()
	managed := s.volumes[id.String()]
	s.mu.RUnlock()
	if managed == nil {
		return nil, nil
	}
	var h *volume.Handle
	var err error
	if overdue {
		h, err = managed.store.Open(true)
	} else {
		h, _, err = managed.store.TryOpen(true)
	}
	if err != nil {
		return nil, managed.store
	}
	return h, managed.store
}
func (s *Server) cleanupBucketValid(id volume.ID) bool {
	b, err := s.Bucket(id)
	if err != nil {
		return false
	}
	d := b.Describe()
	if d.State != BucketDeleting || d.DeletionComplete || len(d.ClonePeers) != 0 {
		return false
	}
	if r := s.scopes; r != nil {
		r.mu.Lock()
		active := len(r.activeBucketLocked(id)) != 0
		r.mu.Unlock()
		if active {
			return false
		}
	}
	return true
}

func (s *Server) reclaimWindow(view *systemView, deadline time.Time) bool {
	if s.ioPriority.rebuilds.Load() > 0 {
		return false
	}
	s.cleanupMu.Lock()
	defer s.cleanupMu.Unlock()
	if view == nil || view != s.currentSystem.Load() {
		return false
	}
	if s.cleanupLast.IsZero() {
		s.cleanupLast = time.Now()
	}
	overdue := time.Since(s.cleanupLast) >= cleanupMaxWait
	if s.ioPriority.users.Load() > 0 && !overdue {
		return false
	}
	s.refreshCleanupJobs(view)
	defer func() { s.cleanupReceiptTurn = !s.cleanupReceiptTurn }()
	receiptFirst := s.cleanupReceiptTurn
	try := func(wait bool) bool {
		if receiptFirst && s.cleanupReceiptPage(wait, deadline) {
			return true
		}
		if s.cleanupObjectPage(wait, deadline) {
			return true
		}
		return !receiptFirst && s.cleanupReceiptPage(wait, deadline)
	}
	// Try every runnable candidate before allowing an overdue writer to queue.
	// Queueing once eventually excludes a continuous stream of readers as well.
	worked := try(false)
	if !worked && overdue {
		worked = try(true)
	}
	if worked {
		s.cleanupLast = time.Now()
	}
	for bucketID, job := range s.cleanupJobs {
		if job.done {
			continue
		}
		bucket, err := s.Bucket(bucketID)
		if err != nil {
			continue
		}
		confidential := bucket.storageDescription().ConfidentialDelete
		done := true
		for _, p := range job.volumes {
			if !p.objectsDone || !p.requestsDone || p.checkpoint != 0 || confidential && !p.scrubDone {
				done = false
				break
			}
		}
		if done {
			job.done = true
			s.notifyStats()
		}
	}
	return worked
}

// Even an empty index can be an accepted view of a previously durable record.
// Confirm the generation observed under this handle before recording absence.
// Later accepted writes do not change this captured durability obligation.
func checkpointCleanupView(h *volume.Handle, v *volume.Volume, progress ...*cleanupVolumeProgress) error {
	generation, err := h.Generation()
	if err == nil {
		for _, p := range progress {
			p.checkpoint = generation
		}
	}
	h.Close()
	if err != nil {
		return err
	}
	if err := v.CheckpointThrough(generation); err != nil {
		return err
	}
	for _, p := range progress {
		p.checkpoint = 0
	}
	return nil
}

func (s *Server) cleanupObjectPage(overdue bool, deadline time.Time) bool {
	for i := 0; i < len(s.cleanupOrder); i++ {
		s.cleanupCursor = (s.cleanupCursor + 1) % len(s.cleanupOrder)
		id := s.cleanupOrder[s.cleanupCursor]
		job := s.cleanupJobs[id]
		if job.done || !s.cleanupBucketValid(id) {
			continue
		}
		for j := range job.volumes {
			p := &job.volumes[j]
			if p.objectsDone && p.requestsDone && p.checkpoint == 0 && !p.scrubDone {
				bucket, err := s.Bucket(id)
				if err != nil {
					return false
				}
				if bucket.storageDescription().ConfidentialDelete {
					s.mu.RLock()
					managed := s.volumes[p.id.String()]
					s.mu.RUnlock()
					if managed == nil || managed.store.ScrubFreeSpace(s.ctx) != nil {
						return false
					}
				}
				p.scrubDone = true
				return true
			}
			if p.objectsDone && p.checkpoint == 0 {
				continue
			}
			s.mu.RLock()
			managed := s.volumes[p.id.String()]
			s.mu.RUnlock()
			if managed == nil {
				p.objectsDone = true
				p.requestsDone = true
				p.checkpoint = 0
				return true
			}
			if p.checkpoint != 0 {
				if err := managed.store.CheckpointThrough(p.checkpoint); err != nil {
					continue
				}
				p.checkpoint = 0
			}
			h, v := s.openCleanupVolume(p.id, overdue)
			if h == nil {
				continue
			}
			if !s.cleanupBucketValid(id) {
				h.Close()
				continue
			}
			usage, err := h.StorageUsage()
			if err != nil {
				h.Close()
				continue
			}
			found := false
			for _, u := range usage {
				if u.Bucket == id && u.Physical > 0 {
					found = true
					break
				}
			}
			if !found {
				if err := checkpointCleanupView(h, v, p); err != nil {
					return false
				}
				p.objectsDone = true
				p.requestsDone = true
				return true
			}
			return reclaimPages(s, h, v, deadline, &p.objectAfter, []*cleanupVolumeProgress{p},
				func(h *volume.Handle, after *volume.ObjectID) (*volume.ObjectID, uint64, error) {
					if !s.cleanupBucketValid(id) {
						return nil, 0, errControlConflict
					}
					records, err := h.ScanBucketObjects(id, after, 32)
					if err != nil || len(records) == 0 {
						return nil, 0, err
					}
					s.noteRecordUsagePublication(records)
					g, err := h.PurgeBatchAccepted(records)
					next := records[len(records)-1].Key.Object
					return &next, g, err
				}, func() { p.objectsDone = true })
		}
	}
	return false
}

func (s *Server) cleanupReceiptPage(overdue bool, deadline time.Time) bool {
	// One traversal serves all deleting buckets on the same volume, even while
	// their object pages are still being removed. Deleted namespaces cannot add
	// fresh client receipts. The participant set is fixed until end-of-index.
	volumes := map[volume.ID]bool{}
	for _, job := range s.cleanupJobs {
		for _, p := range job.volumes {
			if !p.requestsDone {
				volumes[p.id] = true
			}
		}
	}
	ids := make([]volume.ID, 0, len(volumes))
	for id := range volumes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i].String() < ids[j].String() })
	for i := 0; i < len(ids); i++ {
		s.cleanupVolumeCursor = (s.cleanupVolumeCursor + 1) % len(ids)
		vid := ids[s.cleanupVolumeCursor]
		sweep := s.cleanupReceipts[vid]
		if sweep == nil {
			sweep = &cleanupReceiptSweep{buckets: map[volume.ID]*cleanupVolumeProgress{}}
			for id, job := range s.cleanupJobs {
				if s.cleanupBucketValid(id) {
					for i := range job.volumes {
						p := &job.volumes[i]
						if p.id == vid && !p.requestsDone {
							sweep.buckets[id] = p
						}
					}
				}
			}
			s.cleanupReceipts[vid] = sweep
		}
		if len(sweep.buckets) == 0 {
			delete(s.cleanupReceipts, vid)
			continue
		}
		h, v := s.openCleanupVolume(vid, overdue)
		if v == nil {
			for _, p := range sweep.buckets {
				p.requestsDone = true
			}
			delete(s.cleanupReceipts, vid)
			return true
		}
		if h == nil {
			continue
		}
		// Maintained physical accounting includes receipts and tombstones. Empty
		// buckets on this volume need no traversal through unrelated retry records.
		if sweep.after == nil {
			usage, err := h.StorageUsage()
			if err != nil {
				h.Close()
				continue
			}
			present := map[volume.ID]bool{}
			for _, u := range usage {
				if u.Physical > 0 {
					present[u.Bucket] = true
				}
			}
			var absent []*cleanupVolumeProgress
			for id, p := range sweep.buckets {
				if !present[id] {
					absent = append(absent, p)
				}
			}
			if len(absent) > 0 {
				if err := checkpointCleanupView(h, v, absent...); err != nil {
					return false
				}
				for id, p := range sweep.buckets {
					if !present[id] {
						p.objectsDone = true
						p.requestsDone = true
						delete(sweep.buckets, id)
					}
				}
				if len(sweep.buckets) == 0 {
					delete(s.cleanupReceipts, vid)
				}
				return true
			}
		}
		// The outcome tree is keyed by bucket, object and request. Keep the
		// shared request-ID sweep only for volumes still awaiting backfill.
		if sb := v.Header(); sb.Format >= 8 && sb.OutcomeBackfill == 0 {
			for id, p := range sweep.buckets {
				if !s.cleanupBucketValid(id) {
					continue
				}
				return reclaimPages(s, h, v, deadline, &p.receiptAfter, []*cleanupVolumeProgress{p},
					func(h *volume.Handle, after *volume.RequestRecord) (*volume.RequestRecord, uint64, error) {
						if !s.cleanupBucketValid(id) {
							return nil, 0, errControlConflict
						}
						rows, err := h.ScanRequestRange(volume.AccountingRange{Bucket: id}, after, 128)
						if err != nil || len(rows) == 0 {
							return nil, 0, err
						}
						ids := make([]volume.ID, len(rows))
						for i := range rows {
							ids[i] = rows[i].ID
						}
						g, err := h.ForgetRequestsAccepted(ids)
						next := rows[len(rows)-1]
						return &next, g, err
					}, func() {
						p.requestsDone = true
						delete(sweep.buckets, id)
						if len(sweep.buckets) == 0 {
							delete(s.cleanupReceipts, vid)
						}
					})
			}
			h.Close()
			continue
		}
		var participants []*cleanupVolumeProgress
		for _, p := range sweep.buckets {
			participants = append(participants, p)
		}
		return reclaimPages(s, h, v, deadline, &sweep.after, participants,
			func(h *volume.Handle, after *volume.ID) (*volume.ID, uint64, error) {
				records, err := h.ScanRequestRecords(after, 128)
				if err != nil || len(records) == 0 {
					return nil, 0, err
				}
				var remove []volume.ID
				for _, record := range records {
					if _, ok := sweep.buckets[record.Key.Bucket]; ok && s.cleanupBucketValid(record.Key.Bucket) {
						remove = append(remove, record.ID)
					}
				}
				var g uint64
				if len(remove) > 0 {
					g, err = h.ForgetRequestsAccepted(remove)
				}
				next := records[len(records)-1].ID
				return &next, g, err
			}, func() {
				for _, p := range participants {
					p.requestsDone = true
				}
				delete(s.cleanupReceipts, vid)
			})
	}
	return false
}

// A page bounds one volume lock hold. Only advance the shared cursor after
// the whole window is durable. Restart can always rescan the deleting namespace.
func reclaimPages[K any](s *Server, h *volume.Handle, v *volume.Volume, deadline time.Time,
	cursor **K, progress []*cleanupVolumeProgress, page func(*volume.Handle, *K) (*K, uint64, error), complete func()) bool {
	after := *cursor
	var generation uint64
	for {
		next, g, err := page(h, after)
		if errors.Is(err, volume.ErrBusy) || errors.Is(err, volume.ErrFull) {
			// Drain a full accepted group outside the handle, then retry.
			if checkpointCleanupView(h, v, progress...) != nil {
				return false
			}
			*cursor = after
			return false
		}
		if err == nil && next == nil {
			if checkpointCleanupView(h, v, progress...) != nil {
				return false
			}
			complete()
			return true
		}
		if err != nil {
			break
		}
		generation = max(generation, g)
		after = next
		if !time.Now().Before(deadline) || s.currentSystem.Load() != s.cleanupView ||
			s.ioPriority.users.Load() != 0 || s.ioPriority.rebuilds.Load() != 0 || s.ctx.Err() != nil {
			break
		}
	}
	h.Close()
	if generation != 0 {
		for _, p := range progress {
			p.checkpoint = generation
		}
		if err := v.CheckpointThrough(generation); err != nil {
			return false
		}
		for _, p := range progress {
			p.checkpoint = 0
		}
	}
	worked := after != *cursor
	*cursor = after
	return worked
}
