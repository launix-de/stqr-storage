// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func (r *rangeManager) moveSerial(ctx context.Context, p rangePlan) (retErr error) {
	if err := r.validatePublishedMove(p); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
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
	stage = "prior range decisions"
	if err := r.sendPredecessors(ctx, p); err != nil {
		return r.cancelBeforeFence(ctx, p, err)
	}
	stage = "target reservation"
	if _, err := r.call(ctx, p.Target, peerRangeReserve, mustRangeWire(p)); err != nil {
		return r.cancelBeforeFence(ctx, p, err)
	}
	r.mu.Lock()
	committed := t.decision != nil
	r.mu.Unlock()
	handled, err := r.prepareRAMRecovery(ctx, p, t, committed)
	if err != nil {
		return err
	}
	if !handled && !committed {
		// NEXT is binding. Only future optional plans observe the rest
		// interval; concurrent required transfers remain independent.
		started := time.Now()
		r.beginBalanceStep(started, false)
		defer func() { r.finishBalanceStep(time.Now(), time.Since(started), retErr == nil) }()
		stage = "execute published placement diff"
		if err := r.executePlacementDiff(ctx, p, t); err != nil {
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
	// Every surviving replica checks the epoch and set hash on writes.
	// Publish the decision to those peers before retiring any prior copy.
	stage = "replica publication"
	if err := r.announce(ctx, p, wire); err != nil {
		return err
	}
	stage = "source cleanup"
	if err := r.cleanup(ctx, p); err != nil {
		return err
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
	return r.finishPG(ctx, p)
}

// Publication already includes all decisions through CUR. Only the
// overlapping steps committed since then can be missing on a new owner.
func (r *rangeManager) sendPredecessors(ctx context.Context, p rangePlan) error {
	if p.Target == r.node {
		return nil
	}
	base, ok := r.server.currentSystem.Load().placement.lookup(p.Before.Bucket, p.Moving.Start)
	if !ok {
		return errControlConflict
	}
	if base.OwnerEpoch == p.Before.Entries[0].OwnerEpoch {
		return nil
	}
	r.mu.Lock()
	type record struct {
		p rangePlan
		c rangeCommit
	}
	var records []record
	for _, id := range r.order {
		t := r.txns[id]
		if t.decision != nil && t.plan.Before.Generation == p.Before.Generation && t.plan.Before.Revision == p.Before.Revision && rangePlansOverlap(p, t.plan) && t.plan.Before.Entries[0].OwnerEpoch >= base.OwnerEpoch && t.plan.Before.Entries[0].OwnerEpoch < p.Before.Entries[0].OwnerEpoch {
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
		if _, err := r.call(ctx, p.Target, peerRangeObserve, e.B); err != nil {
			return err
		}
	}
	return nil
}

func (r *rangeManager) announce(ctx context.Context, p rangePlan, wire []byte) error {
	e := client.Encoder{}
	e.Blob(mustRangeWire(p))
	e.Blob(wire)
	// Scoped promotion requires every bound participant to observe CUR,
	// even one that owns no bytes of this particular range.
	var members []client.ID
	if v, ok := r.scopeBuckets.Load(p.Before.Bucket); ok {
		members = v.(*scopeDecision).Members
		for _, node := range members {
			if node != p.Source && node != p.Target {
				if _, err := r.call(ctx, node, peerRangeObserve, e.B); err != nil {
					return err
				}
			}
		}
	}
	for _, loc := range p.destinationEntry().Locations {
		if loc.Node == p.Source || loc.Node == p.Target || hasControlNode(members, loc.Node) {
			continue
		}
		if _, err := r.call(ctx, loc.Node, peerRangeObserve, e.B); err != nil {
			return err
		}
	}
	s := r.server
	s.peerStatsMu.RLock()
	defer s.peerStatsMu.RUnlock()
	for node, observation := range s.peerStats {
		if node == p.Target || node == p.Source || hasControlNode(members, node) || !observation.online || slices.ContainsFunc(p.destinationEntry().Locations, func(l client.Location) bool { return l.Node == node }) {
			continue
		}
		peer := observation.connection
		peer.tryQueueMessage(client.Message{Kind: client.FireAndForget, Opcode: peerRangeObserve, Body: e.B})
	}
	return nil
}

// Reclamation is background work. Scan bounded index pages and publish one
// batch per lock hold; wait for its durability outside node and volume locks.
func (r *rangeManager) cleanup(ctx context.Context, p rangePlan) error {
	// Replication can retire a secondary on the receiving node. Select
	// obsolete stores by physical identity, independently of role changes.
	var stores []*volume.Volume
	for _, old := range p.Before.Entries[0].Locations {
		if old.Node != r.node {
			continue
		}
		if old.Volume == (client.ID{}) {
			stores = r.sourceVolumes(p)
			break
		}
		row := p.destinationEntry()
		if len(row.Locations) == 0 {
			return errControlConflict
		}
		for _, next := range row.Locations {
			if next.Node == old.Node && next.Volume == old.Volume {
				return nil
			}
		}
		r.server.mu.RLock()
		disk := r.server.volumes[old.Volume.String()]
		r.server.mu.RUnlock()
		if disk == nil || disk.store == nil || disk.store.Identity().VolumeID != volume.ID(old.Volume) {
			return errControlConflict
		}
		stores = append(stores, disk.store)
	}
	const pageSize = 32
	for _, v := range stores {
		// The first fence also covers a previous attempt that published its
		// last purge but failed before confirming the empty range.
		window := purgeWindow{through: v.Header().Generation, until: time.Now().Add(cleanupWindow)}
		var after *volume.ObjectID
		for {
			if err := r.server.waitForUserIO(ctx, v); err != nil {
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
				if err := r.cleanupBatch(ctx, p, v, obsolete, nil, &window); err != nil {
					return err
				}
			}
			last := records[len(records)-1].Key.Object
			after = &last
		}
		if err := r.retireMovedReceipts(ctx, p, v, &window); err != nil {
			return err
		}
		if err := v.CheckpointThrough(window.through); err != nil {
			return err
		}
	}
	return nil
}

type purgeWindow struct {
	through uint64
	until   time.Time
}

// Scope rebuild priority to one bounded page and revalidate authority under
// opMu before every deletion, but checkpoint only after releasing both locks.
func (r *rangeManager) cleanupBatch(ctx context.Context, p rangePlan, v *volume.Volume, objects []volume.ObjectRecord, ids []volume.ID, window *purgeWindow) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.server.ioPriority.rebuilds.Add(1)
	defer r.server.ioPriority.rebuilds.Add(-1)
	for {
		if err := r.server.waitForUserIO(ctx, v); err != nil {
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
		window.through = max(window.through, generation)
		if time.Now().Before(window.until) && v.ForegroundDemand() == 0 {
			return nil
		}
		if err := v.CheckpointThrough(window.through); err != nil {
			return err
		}
		window.until = time.Now().Add(cleanupWindow)
		return nil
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
	if t == nil || !r.active(t) || t.decision == nil {
		return errControlConflict
	}
	return nil
}

// closeTransient releases native reservations only after all request and range
// workers have stopped. It does not change durable transaction outcomes.
// Volumes must remain open until these owners have released their pins.
func (r *rangeManager) closeTransient() {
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
