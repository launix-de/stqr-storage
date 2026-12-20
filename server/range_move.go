// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func (r *rangeManager) move(ctx context.Context, p rangePlan) error {
	return r.executeMove(ctx, p, false)
}

func (r *rangeManager) moveSerial(ctx context.Context, p rangePlan) (retErr error) {
	defer r.pruneAccountingHints()
	defer func() {
		if retErr != nil {
			cleanup, cancel := context.WithTimeout(r.server.ctx, 3*time.Second)
			defer cancel()
			_ = r.abortPG(cleanup, p)
		}
	}()

	if err := r.beginPG(ctx, p); err != nil {
		return err
	}
	if err := r.server.waitForUserIO(ctx); err != nil {
		return err
	}
	stage := "source reservation"
	defer func() {
		if retErr != nil {
			retErr = fmt.Errorf("range handoff %s: %w", stage, retErr)
		}
	}()
	if p.Source != r.node {
		return errControlConflict
	}
	// Persist the source's requester role before asking even the first target.
	if err := r.reserve(p); err != nil {
		return err
	}
	id := p.id()
	r.mu.Lock()
	t := r.txns[id]
	finished := t.sourceDone.RecordSequence != 0
	r.mu.Unlock()
	if finished {
		return r.finishPG(ctx, p)
	}
	if p.PolicyOnly {
		return r.movePGPolicyUpdate(ctx, p)
	}
	stage = "history transfer"
	if err := r.sendHistory(ctx, p.Target, id); err != nil {
		return r.cancelBeforeFence(ctx, p, err)
	}
	stage = "target reservation"
	if _, err := r.call(ctx, p.Target, peerRangeReserve, mustRangeWire(p)); err != nil {
		return r.cancelBeforeFence(ctx, p, err)
	}
	r.mu.Lock()
	committed := t.decision != nil
	fenced := t.fenced
	r.mu.Unlock()
	if !committed && (p.ReplicaRemove || p.ReplicaPromote) {
		stage = "replica topology agreement"
		if err := r.fence(id); err != nil {
			return err
		}
		used := uint64(0)
		if p.ReplicaPromote {
			for _, store := range r.sourceVolumes(p) {
				n, err := r.replicaLogicalUsage(p, store)
				if err != nil {
					return err
				}
				used = addCapacity(used, n)
			}
		}
		if p.ReplicaPromote {
			var err error
			used, err = r.handoffLogicalUsage(ctx, p, used)
			if err != nil {
				return err
			}
		}
		if err := r.sendReplicaAbortHistory(ctx, p); err != nil {
			return err
		}
		digest := replicaTopologyDigest(p, used)
		e := rangeMessage(peerReplicaTopologyReady, id)
		body, err := r.call(ctx, p.Target, peerReplicaTopologyReady, e.B)
		if err != nil {
			return err
		}
		if p.ReplicaPromote {
			d := client.Decoder{B: body}
			body = d.Take(56)
			if d.U64() != used || d.Done() != nil {
				return errControlConflict
			}
		}
		target, err := client.DecodeProof(body)
		if err != nil {
			return err
		}
		source, err := r.ready(id, digest, true, used, 0)
		if err != nil {
			return err
		}
		if _, err = r.commit(rangeCommit{ID: id, Digest: digest, LogicalUsed: used, Source: source, Target: target}); err != nil {
			return err
		}
		committed = true
	}
	stage = "RAM handoff recovery"
	ramHandled, err := r.prepareRAMRecovery(ctx, p, t, committed)
	if err != nil {
		return err
	}
	if !committed && !ramHandled {
		// Online inventory validates its source observation before publication.
		// A second pass is only needed for a fenced transfer or to preflight
		// physical credits before the old owner can relinquish authority.
		online := !fenced && !p.ReplicaRelocate && (p.Source == p.Target || len(r.sourceVolumes(p)) > 0)
		b, err := r.server.Bucket(volume.ID(p.Before.Bucket))
		if err != nil {
			return err
		}
		limits := quotaPolicy(b.storageDescription()).Limits
		if !fenced && (!online || limits.Accounting == "physical" && !limits.Unlimited) {
			stage = "bulk copy"
			if _, _, err := r.sendSnapshot(ctx, p, false); err != nil {
				if statusOf(err) == 507 {
					return r.cancelBeforeFence(ctx, p, err)
				}
				return err
			}
		}
		if !online {
			stage = "source fence"
			if err := r.fence(id); err != nil {
				return err
			}
		}
		stage = "abort history"
		if err := r.sendReplicaAbortHistory(ctx, p); err != nil {
			return err
		}
		stage = "final snapshot"
		digest, target, err := r.transferSnapshot(ctx, p, true, online)
		if err != nil {
			if statusOf(err) == 507 {
				return r.cancelBeforeFence(ctx, p, err)
			}
			return err
		}
		if target.Node != p.Target {
			return client.ErrProtocol
		}
		stage = "source READY"
		source, err := r.ready(id, digest, true)
		if err != nil {
			return err
		}
		stage = "source commit"
		if _, err := r.commit(rangeCommit{ID: id, Digest: digest, LogicalUsed: t.logicalUsed, QuotaUsed: t.quotaUsed, Source: source, Target: target}); err != nil {
			return err
		}
	}
	r.mu.Lock()
	decision := *t.decision
	r.mu.Unlock()
	wire, err := decision.marshal()
	if err != nil {
		return err
	}
	stage = "target commit"
	body, err := r.call(ctx, p.Target, peerRangeCommit, wire)
	if err != nil {
		return err
	}
	proof, err := client.DecodeProof(body)
	if err != nil || proof.Node != p.Target {
		return client.ErrProtocol
	}
	stage = "source cleanup"
	if p.ReplicaAdd || p.ReplicaRemove || p.ReplicaPromote || p.ReplicaRelocate {
		for _, loc := range p.Before.Entries[0].Locations {
			if loc.Node != p.Source && loc.Node != p.Target {
				if err := r.sendHistory(ctx, loc.Node, [32]byte{}); err != nil {
					return err
				}
			}
		}
	}
	if err := r.cleanup(ctx, p); err != nil {
		return err
	}
	if p.ReplicaRemove || p.ReplicaRelocate {
		e := rangeMessage(peerReplicaTopologyCleanup, id)
		if _, err = r.call(ctx, p.Target, peerReplicaTopologyCleanup, e.B); err != nil {
			return err
		}
	}
	stage = "target DONE"
	e := rangeMessage(peerRangeDone, id)
	body, err = r.call(ctx, p.Target, peerRangeDone, e.B)
	if err != nil {
		return err
	}
	targetDone, err := client.DecodeProof(body)
	if err != nil || targetDone.Node != p.Target {
		return client.ErrProtocol
	}

	stage = "source DONE"
	if _, err := r.done(id, &targetDone); err != nil {
		return err
	}
	r.announce(p, decision)
	return r.finishPG(ctx, p)
}

func (r *rangeManager) sendHistory(ctx context.Context, node client.ID, skip [32]byte) error {
	if node == r.node {
		return nil
	}
	r.mu.Lock()
	type record struct {
		p rangePlan
		c rangeCommit
	}
	var records []record
	for _, id := range r.order {
		if id == skip {
			continue
		}
		t := r.txns[id]
		if t.decision != nil {
			records = append(records, record{t.plan, *t.decision})
		}
	}
	r.mu.Unlock()
	for _, record := range records {
		e := client.Encoder{}
		e.Blob(mustRangeWire(record.p))
		wire, err := record.c.marshal()
		if err != nil {
			return err
		}
		e.Blob(wire)
		if _, err := r.call(ctx, node, peerRangeObserve, e.B); err != nil {
			return err
		}
	}
	return nil
}

func (r *rangeManager) announce(p rangePlan, c rangeCommit) {
	e := client.Encoder{}
	e.Blob(mustRangeWire(p))
	wire, err := c.marshal()
	if err != nil {
		return
	}
	e.Blob(wire)
	s := r.server
	s.peerStatsMu.RLock()
	defer s.peerStatsMu.RUnlock()
	for node, observation := range s.peerStats {
		if node == p.Target || node == p.Source || !observation.online {
			continue
		}
		peer := observation.connection
		peer.tryQueueMessage(client.Message{Kind: client.FireAndForget, Opcode: peerRangeObserve, Body: e.B})
	}
}

// Reclamation is background work. Scan bounded index pages and publish one
// batch per lock hold; wait for its durability outside node and volume locks.
func (r *rangeManager) cleanup(ctx context.Context, p rangePlan) error {
	if p.ReplicaAdd || p.ReplicaRemove || p.ReplicaPromote || p.ReplicaRelocate {
		return nil
	}
	const pageSize = 32
	for _, v := range r.sourceVolumes(p) {
		var after *volume.ObjectID
		for {
			if err := r.server.waitForUserIO(ctx); err != nil {
				return err
			}
			h, err := v.Open(false)
			if err != nil {
				return err
			}
			records, err := p.scanObjects(h, after, pageSize)
			h.Close()
			if err != nil {
				return err
			}
			if len(records) == 0 {
				break
			}
			var obsolete []volume.ObjectRecord
			for _, record := range records {
				if p.contains(record.Key.Object) {
					obsolete = append(obsolete, record)
				}
			}
			if len(obsolete) > 0 {
				if err := r.cleanupBatch(ctx, p, v, obsolete, nil); err != nil {
					return err
				}
			}
			last := records[len(records)-1].Key.Object
			after = &last
		}
		var cursor *volume.ID
		for {
			if err := r.server.waitForUserIO(ctx); err != nil {
				return err
			}
			h, err := v.Open(false)
			if err != nil {
				return err
			}
			records, err := h.ScanRequestRecords(cursor, 128)
			h.Close()
			if err != nil {
				return err
			}
			if len(records) == 0 {
				break
			}
			var ids []volume.ID
			for _, record := range records {
				if record.Key.Bucket == volume.ID(p.Before.Bucket) && p.contains(record.Key.Object) {
					ids = append(ids, record.ID)
				}
			}
			if len(ids) > 0 {
				if err := r.cleanupBatch(ctx, p, v, nil, ids); err != nil {
					return err
				}
			}
			last := records[len(records)-1].ID
			cursor = &last
		}
	}
	return nil
}

// Scope rebuild priority to one bounded page and revalidate authority under
// opMu before every deletion, but checkpoint only after releasing both locks.
func (r *rangeManager) cleanupBatch(ctx context.Context, p rangePlan, v *volume.Volume, objects []volume.ObjectRecord, ids []volume.ID) error {
	// Give unfinished bucket deletions a bounded turn between cleanup pages.
	defer r.server.reclaimBucketStep(true)
	if err := ctx.Err(); err != nil {
		return err
	}
	end, err := r.server.beginRebuildIO(ctx)
	if err != nil {
		return err
	}
	defer end()
	for {
		if err := r.server.waitForUserIO(ctx); err != nil {
			return err
		}
		r.server.opMu.Lock()
		if err := r.cleanupAllowed(p); err != nil {
			r.server.opMu.Unlock()
			return err
		}
		if generation, pending := v.PendingCheckpoint(true, 0); pending {
			r.server.opMu.Unlock()
			if err := v.CheckpointThrough(generation); err != nil {
				return err
			}
			continue
		}
		h, acquired, err := v.TryOpenBuffered()
		if err != nil {
			r.server.opMu.Unlock()
			return err
		}
		if !acquired {
			r.server.opMu.Unlock()
			// This is metadata contention, not a persistence prerequisite. The
			// next loop rechecks cancellation, priority and cleanup authority,
			// then distinguishes any actual checkpoint before trying admission.
			v.WaitForMetadata()
			continue
		}
		var generation uint64
		if len(objects) > 0 {
			r.server.noteRecordUsagePublication(objects)
			generation, err = h.PurgeBatchAccepted(objects)
		} else {
			generation, err = h.ForgetRequestsAccepted(ids)
		}
		h.Close()
		r.server.opMu.Unlock()
		if errors.Is(err, volume.ErrBusy) || errors.Is(err, volume.ErrFull) {
			// Flush an earlier buffer outside node admission. If no buffer can
			// fit (tiny/full volume), bounded cleanup uses the existing WAL.
			generation, _ := v.PendingCheckpoint(false, 0)
			if !v.IsDurableThrough(generation) {
				if err := v.CheckpointThrough(generation); err != nil {
					return err
				}
				continue
			}
			r.server.opMu.Lock()
			if err := r.cleanupAllowed(p); err != nil {
				r.server.opMu.Unlock()
				return err
			}
			h, err := v.Open(true)
			if err == nil {
				if len(objects) > 0 {
					r.server.noteRecordUsagePublication(objects)
					err = h.PurgeBatch(objects)
				} else {
					err = h.ForgetRequests(ids)
				}
				h.Close()
			}
			r.server.opMu.Unlock()
			return err
		}
		if err != nil {
			return err
		}
		return v.CheckpointThrough(generation)
	}
}

// The scan is advisory. Recheck authority under opMu immediately before each
// destructive write: an exclusion may have cancelled this worker meanwhile.
func (r *rangeManager) cleanupAllowed(p rangePlan) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.server.scopedTransition(nil); err != nil {
		return err
	}
	t := r.txns[p.id()]
	if t == nil || t.aborted || t.forceRetired || t.decision == nil {
		return errControlConflict
	}
	return nil
}

// closeTransient releases native reservations only after all request and range
// workers have stopped. It does not change durable transaction outcomes.
// Volumes must remain open until these owners have released their pins.
func (r *rangeManager) closeTransient() {
	r.learnedMu.Lock()
	hints := r.learned
	r.learned = nil
	r.publishAccountingHintsLocked()
	r.learnedMu.Unlock()
	for _, hint := range hints {
		_ = hint.store.ReleaseAccountingRange(hint.token)
	}
	r.mu.Lock()
	var snapshots []*rangeSnapshot
	for _, t := range r.txns {
		if t.snapshot != nil {
			snapshots = append(snapshots, t.snapshot)
		}
	}
	r.mu.Unlock()
	for _, snapshot := range snapshots {
		snapshot.mu.Lock()
		if snapshot.object != nil {
			snapshot.object.close()
			snapshot.object = nil
		}
		snapshot.mu.Unlock()
	}
}

func (r *rangeManager) close() error {
	r.closeTransient()
	return r.journal.close()
}
