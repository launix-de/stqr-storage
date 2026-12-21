// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"io"
	"math/big"
	"runtime"
	"sort"
	"strings"
	"time"
)

func (s *Server) bucketQuotaCapacity(id volume.ID, strategy uint8, selection ...BucketPolicy) (bucketQuotaCapacity, error) {
	return s.bucketQuotaCapacityMode(id, strategy, false, selection...)
}

func (b *Bucket) cowCopyTo(ctx context.Context, id volume.ObjectID, offset, length uint64, dst io.Writer, condition *volume.Options) (volume.Info, uint64, error) {
	// Preserve only the bytes this read can observe, under the volume's read
	// lock. Write preservation never sets this key and still captures all data.
	ranges := []volume.Extent{{Offset: offset, Length: length}}
	if condition != nil && len(condition.Compare) != 0 {
		ranges = append(ranges, volume.Extent{Offset: condition.CompareOffset, Length: uint64(len(condition.Compare))})
	}
	ctx = context.WithValue(ctx, cowCaptureRangesKey{}, ranges)
	snapshot, err := b.server.cowLogicalSnapshot(ctx, b.ID(), id, false)
	if err != nil {
		return volume.Info{}, 0, err
	}
	defer snapshot.close()
	if snapshot == nil || snapshot.Info.Deleted {
		return volume.Info{}, 0, volume.ErrNotFound
	}
	info := snapshot.Info
	if condition != nil {
		if condition.ExpectedLength != nil && *condition.ExpectedLength != info.Length {
			return info, 0, volume.ErrPrecondition
		}
		if condition.Compare != nil {
			off := condition.CompareOffset
			if off > info.Length || uint64(len(condition.Compare)) > info.Length-off {
				return info, 0, volume.ErrPrecondition
			}
			actual := make([]byte, len(condition.Compare))
			if len(actual) > 0 {
				_, err = snapshot.Data.ReadAt(actual, int64(off))
				if err != nil {
					return info, 0, err
				}
			}
			if !bytes.Equal(actual, condition.Compare) {
				return info, 0, volume.ErrPrecondition
			}
		}
	}
	if offset > info.Length {
		return info, 0, volume.ErrRange
	}
	length = min(length, info.Length-offset)
	n, err := io.CopyN(bucketContextWriter{ctx: ctx, w: dst}, io.NewSectionReader(snapshot.Data, int64(offset), int64(length)), int64(length))
	return info, uint64(n), err
}

func (s *Server) versionsView() map[string]nodeVersionStatus {
	view, _ := s.versionsViewMetadata(nil)
	return view
}

// admitClientMessage reserves the request budget before connection admission.
// Peer sockets are duplex: their workers may wait for replies read by this same
// receiver, so authenticated cluster nodes are not budgeted as clients.
func (ws *wsSession) admitClientMessage(m client.Message) bool {
	return ws.admitClientMessageMode(m, true)
}

func (b *connectionBudget) usage() (count, bytes int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.count, b.bytes
}

func (ws *wsSession) connectionHeaderReady(id client.ID) {
	ws.fenceMu.Lock()
	job := ws.connectionJobs[id]
	ws.fenceMu.Unlock()
	if job != nil {
		job.headerOnce.Do(func() { close(job.headerReady) })
	}
}

func (c *controlCoordinator) beginWithExclusion(ctx context.Context, kind uint16, required []client.ID, exclusion *controlExclusion) (controlClaim, error) {
	return c.beginScoped(ctx, kind, required, exclusion, nil)
}

// begin persists the requester before contacting even the first participant.
// Claim.Required is canonical/sorted and remains fixed throughout the request.
// Partial reservation failure leaves a recoverable cancellation, not an
// implicit timeout-based release at any participant.
func (c *controlCoordinator) begin(ctx context.Context, kind uint16, required []client.ID, frozen ...client.ID) (controlClaim, error) {
	return c.beginScoped(ctx, kind, required, nil, nil, frozen...)
}

func (l *controlLedger) abort(round client.RoundID) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed[round] {
		if _, ok := l.aborted[round]; ok {
			return nil
		}
		return errControlConflict
	}
	if l.slot == nil || l.slot.Claim.Round != round || l.slot.Committed.RecordSequence != 0 || l.slot.ConstructionStarted && (l.slot.Claim.Exclusion == nil || l.slot.Claim.Exclusion.Restore == nil || l.slot.Proposal != nil) {
		return errControlConflict
	}
	_, err := l.persist(controlAbort, l.slot.Claim)
	return err
}

func (l *controlLedger) beginRequest(kind uint16, required []client.ID, frozen ...client.ID) (controlClaim, error) {
	return l.beginRequestWithExclusion(kind, required, nil, nil, frozen...)
}

func (s *Server) dashboardBucketUsage() dashboardBucketUsage {
	view, _ := s.dashboardBucketUsageMetadata(nil)
	return view
}

// This unlocked preflight chooses an optimization, never routing authority.
// Full-probe reads need no additional admission: introducing it would queue a
// pinned read behind an unrelated exclusive writer waiting on another Volume.
// If absence hints look useful, acquire guards and rebuild the actual proof.
func (b *Bucket) membershipReadCouldSkip(key volume.Key) bool {
	_, _, cohort := b.probeCohort(b.storageDescription(), key)
	if len(cohort) < 2 {
		return false
	}
	for _, v := range cohort {
		if !v.MayContainObject(key) && !v.MayContainPending(key) {
			return true
		}
	}
	return false
}

func objectUploadHeader(m client.Message) bool {
	accepted := m.Opcode == client.ObjectAccepted
	if m.Opcode == client.ObjectAccepted {
		if len(m.Body) < 82 {
			return false
		}
		inner := client.Decoder{B: m.Body[80:82]}
		m.Opcode = inner.U16()
	}
	if m.Opcode < 0x0102 || m.Opcode > 0x0104 {
		return false
	}
	d := client.Decoder{B: m.Body}
	d.Take(80) // bucket, object, map revision, owner epoch, runtime
	if accepted {
		d.Take(2)
	}
	if m.Opcode == 0x0103 {
		d.U64()
	}
	decodeObjectOptions(&d, m.ID)
	mode := d.U8()
	return d.Err == nil && (mode == 1)
}

// nextPush is the caller-owned compatibility adapter. Daemon consumers use
// nextPushOwned and deterministically release the source after copying it.
func (p *peerConnection) nextPush(ctx context.Context) (client.Message, error) {
	m, release, err := p.nextPushOwned(ctx)
	if err != nil {
		return client.Message{}, err
	}
	if len(m.Body) == 0 {
		release()
	} else {
		runtime.AddCleanup(&m.Body[0], releasePeerFrame, release)
	}
	return m, nil
}

func (s *Server) statsSnapshots(f client.StatsFilter) []client.StatsSnapshot {
	var snapshots []client.StatsSnapshot
	s.withStatsSnapshots(f, func(snapshot client.StatsSnapshot) {
		copy := snapshot
		copy.Volumes = append([]client.VolumeStats(nil), snapshot.Volumes...)
		for i := range copy.Volumes {
			copy.Volumes[i].Path = strings.Clone(copy.Volumes[i].Path)
		}
		copy.Buckets = append([]client.BucketStats(nil), snapshot.Buckets...)
		copy.Ranges = append([]client.RangeStats(nil), snapshot.Ranges...)
		snapshots = append(snapshots, copy)
	})
	sort.Slice(snapshots, func(i, j int) bool { return snapshots[i].Node.String() < snapshots[j].Node.String() })
	return snapshots
}

// Local quota images originate in volume.usage and are sorted by bucket. Keep
// this fast path separate from storagePhysical's externally supplied slices.
func sortedStoragePhysical(rows []volume.BucketStorage, bucket volume.ID) uint64 {
	i := sort.Search(len(rows), func(i int) bool {
		return bytes.Compare(rows[i].Bucket[:], bucket[:]) >= 0
	})
	if i < len(rows) && rows[i].Bucket == bucket {
		return rows[i].Physical
	}
	return 0
}

// Software contract: the periodic planner uses RAM aggregates exclusively,
// even for expired samples, invalid placements, pressure and policy changes.
// Missing statistics mean unknown, not an empty range. No cache miss or timer
// is permission to census object, request or replica indexes. Exact inventory
// belongs to execution of a selected map difference, not optimization scoring.
func (r *rangeManager) measuredPlacement(shape placementShape, entry client.RangeEntry) (placementMeasurement, bool) {
	return r.measuredPlacementWithGrowth(shape, entry, nil)
}

func (r *rangeManager) placementBackgroundKnown(destinations []rangeDestination) ([]float64, []float64, bool) {
	read, write, _, known := r.placementBackgroundForecastKnown(destinations)
	return read, write, known
}

func (s *Server) publishQuotaUsage(id volume.ID, usage []volume.BucketStorage, all []volume.BucketStorage) {
	s.publishQuotaUsageSnapshot(id, volume.StorageSnapshot{Owned: usage, All: all})
}

// debit receives the current locally spendable allowance from admission, not a
// stale heartbeat. The donor retains the coherent ledger cut through append.
func (l *quotaLedger) debit(g quotaGrant, available uint64) (quotaGrant, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.debitLocked(g, available)
}

func (l *quotaLedger) balanceLocked(bucket, epoch client.ID, checkpoint, base uint64) (uint64, error) {
	if checkpoint > l.sequence {
		return 0, volume.ErrCorrupt
	}
	delta, err := l.deltaLocked(bucket, epoch, checkpoint)
	if err != nil {
		return 0, err
	}
	value := new(big.Int).Add(new(big.Int).SetUint64(base), delta)
	if value.Sign() < 0 {
		return 0, volume.ErrCorrupt
	}
	if !value.IsUint64() {
		return 0, volume.ErrRange
	}
	return value.Uint64(), nil
}

// balance applies only events after the node's committed checkpoint. The caller
// adds ownership-handoff deltas separately and serializes admission with opMu.
// Returning an error on underflow is essential: saturating arithmetic would
// disguise a corrupt checkpoint and could authorize excess bucket growth.
func (l *quotaLedger) balance(bucket, epoch client.ID, checkpoint, base uint64) (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.balanceLocked(bucket, epoch, checkpoint, base)
}

// Inventory cursors are not a volume-wide snapshot. Callers needing a closed
// write set retain their range/control fence. Release the volume between pages
// and before callbacks so background measurement cannot pin readers behind a
// queued writer for an entire volume scan.
func scanRangeRequests(ctx context.Context, store *volume.Volume, visit func(volume.RequestRecord) error) error {
	var after *volume.ID
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		h, err := store.Open(false)
		if err != nil {
			return err
		}
		records, err := h.ScanRequestRecords(after, 128)
		h.Close()
		if err != nil || len(records) == 0 {
			return err
		}
		for _, record := range records {
			if err := visit(record); err != nil {
				return err
			}
		}
		last := records[len(records)-1].ID
		after = &last
	}
}

func (r *rangeManager) rangeCost(before client.MapPatch, moving client.RangeEntry) (uint64, uint64, error) {
	costOf, closeCosts := r.rangeCosts(before)
	defer closeCosts()
	return costOf(moving, nil)
}

func (r *rangeManager) nextPressure() (rangePlan, bool) { return r.nextPressureGroup("*") }

func (r *rangeManager) collectRangeTelemetry(snap *client.StatsSnapshot) {
	_ = r.collectRangeTelemetryMetadata(nil, snap)
}

func (b *statisticsBook) volumeForecast(node, boot, id client.ID, now time.Time) (read, write float64) {
	frame := b.volumeSample(node, boot, id, now)
	return frame.Read.Average, frame.Write.Average
}

// Each round selects notices after its carried replies were removed from the
// response queue. Their publications therefore precede that notice selection.
// Replies discovered while draining this round's finite queue cut wait for the
// next selection; a new notice may have arrived just after the current take.
// At most one queue cut and the previous cut are retained, without recursion.
func (ws *wsSession) writeSubscriptionResyncBefore(write func([]byte) bool, carried [][]byte) bool {
	for {
		next, ok := ws.writeSubscriptionResyncStep(write, carried)
		if !ok {
			return false
		}
		if len(next) == 0 {
			return true
		}
		carried = next
	}
}

func (ws *wsSession) writeSubscriptionResync(write func([]byte) bool) bool {
	return ws.writeSubscriptionResyncBefore(write, nil)
}

func (q *statsSendQueue) clear() {
	q.mu.Lock()
	defer q.mu.Unlock()
	clear(q.pending)
	q.order = nil
	q.bytes = 0
}

func (q *statsSendQueue) put(source client.ID, batch [][]byte) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	old, exists := q.pending[source]
	size := q.bytes - batchBytes(old) + batchBytes(batch)
	if len(batch) == 0 || size > maxQueuedTelemetry || (!exists && len(q.pending) >= 10000) {
		return false
	}
	if !exists {
		q.order = append(q.order, source)
	}
	q.pending[source] = batch
	q.bytes = size
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return true
}

// Reserve before enqueueing, so waiting callbacks and the receive queue share
// one budget. Only upload frame admission waits; storage calls keep independent
// goroutines. The receiver holds at most one additional decoded frame.
func (ws *wsSession) reserveUploadFrame(n int) bool {
	return ws.uploadFrames.reserve(ws.done, n, maxPendingUploadFrames, maxPendingUploadFrameBytes)
}

func (s *Server) parallelUserQuotaReady(owner string) bool {
	members, u, err := s.parallelUserQuotaMembers(owner)
	if err != nil {
		return false
	}
	if u.PrefixQuota < 0 {
		return true
	}
	q := &s.parallelQuota
	q.mu.Lock()
	_, err = s.parallelUserQuotaUsedLocked(members)
	q.mu.Unlock()
	return err == nil
}

func (s *Server) stageUserQuotaUsage(round client.RoundID, view *systemView, d BucketDescription, n uint64) error {
	if round == (client.RoundID{}) {
		return nil
	} // Standalone has no future ALL cut.
	id, err := bucketID(d.ID)
	if err != nil {
		return err
	}
	g := buildCowTopology(view.descriptions)
	if g.err != nil {
		return g.err
	}
	proof, err := g.logicalReadProof(id)
	if err != nil {
		return err
	}
	scope, err := s.logicalUsageScope(d, view.placement, proof, view.manifest.VolumeRecoveries)
	if err != nil {
		return err
	}
	return s.stageUserQuotaUsageCut(round, id, scope, n)
}

func writeVolumeAuthorityBudget(store *volume.Volume, record volumeAuthorityRecord, budget uint64, compact ...bool) error {
	h, err := store.Open(true)
	if err != nil {
		return err
	}
	defer h.Close()
	current, err := h.LocalMetadata()
	if err != nil {
		return err
	}
	useCompact := len(compact) > 0 && compact[0] || len(current) >= 4 && string(current[:4]) == "STVA"
	raw, err := marshalStableVolumeAuthority(record, useCompact, current)
	if err != nil {
		return err
	}
	return h.SetLocalMetadataWithOptions(raw, volume.Options{InFlightAllowance: budget})
}

func writeVolumeAuthority(store *volume.Volume, record volumeAuthorityRecord) error {
	return writeVolumeAuthorityBudget(store, record, 0)
}

func (s *Server) configView() map[string]any { view, _ := s.configViewMetadata(nil); return view }
