// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"log"
	"runtime"
	"sync"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type pgRebuildWorker struct{ wake, resume, stop chan struct{} }

type pgRebuildCatalog struct {
	sequence  uint64
	plans     sync.Map
	memory    *pgCatalogMemory
	groups    map[string][]BucketDescription
	captured  time.Time
	snapshots []client.StatsSnapshot
	seen      map[client.ID]time.Time
}

// Collect catalog/telemetry once per requested pass. PG workers never enumerate the
// full bucket catalog. There is no global network wait in this dispatcher.
func (r *rangeManager) startPGWorkers() {
	s := r.server
	s.workers.Add(1)
	go func() {
		defer s.workers.Done()
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-r.rebuildWake:
			}
			if !r.needRebuild.Swap(false) {
				continue
			}
			if s.joinPending() || s.shortStopping.Load() || s.clusterPaused() || s.forceFrozen() {
				r.needRebuild.Store(true)
				continue
			}
			catalog, policyPools, knownVolumes, err := r.preparePGCatalog(time.Now())
			if err != nil {
				// Retry only a requested pass whose catalog could not be built.
				select {
				case <-s.ctx.Done():
					return
				case <-time.After(time.Second):
					r.requestRebuild()
				}
				continue
			}
			r.mu.Lock()
			for group := range r.pgOffers {
				if _, ok := catalog.groups[group.String()]; !ok {
					catalog.groups[group.String()] = nil
				}
			}
			for group, state := range r.pgStates {
				if state.Active != nil {
					if _, ok := catalog.groups[group.String()]; !ok {
						catalog.groups[group.String()] = nil
					}
				}
			}
			r.pruneCapacityGoalsLocked(policyPools, knownVolumes)
			for group := range r.balanceGroups {
				if _, ok := catalog.groups[group]; !ok {
					delete(r.balanceGroups, group)
				}
			}
			r.mu.Unlock()
			r.replacePGCatalog(catalog)
			r.pgRuntime.workersMu.Lock()
			if r.pgRuntime.workers == nil {
				r.pgRuntime.workers = map[string]pgRebuildWorker{}
			}
			for group, worker := range r.pgRuntime.workers {
				if _, exists := catalog.groups[group]; !exists {
					close(worker.stop)
					delete(r.pgRuntime.workers, group)
				}
			}
			for group := range catalog.groups {
				worker, exists := r.pgRuntime.workers[group]
				if !exists {
					worker = pgRebuildWorker{wake: make(chan struct{}, 1), resume: make(chan struct{}, 1), stop: make(chan struct{})}
					r.pgRuntime.workers[group] = worker
					s.mu.Lock()
					if !s.closed {
						s.workers.Add(1)
						go r.runPGWorker(group, worker)
					}
					s.mu.Unlock()
				}
				select {
				case worker.wake <- struct{}{}:
				default:
				}
			}
			r.pgRuntime.workersMu.Unlock()
		}
	}()
}

// The promoted owner inherits any remaining replica removal.
func (r *rangeManager) resumePG(group string) {
	r.pgRuntime.workersMu.Lock()
	worker := r.pgRuntime.workers[group]
	r.pgRuntime.workersMu.Unlock()
	select {
	case worker.resume <- struct{}{}:
	default:
	}
}

func (r *rangeManager) runPGWorker(group string, worker pgRebuildWorker) {
	defer r.server.workers.Done()
	s := r.server
	var reported string
	var reportedAt time.Time
	var targets *placementTargetMap
	var planned time.Time
	var retry <-chan time.Time
	var drainOnly bool
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-worker.stop:
			return
		case <-worker.wake:
			drainOnly = false
		case <-worker.resume:
			drainOnly = false
			planned = time.Time{}
		case <-retry:
		}
		retry = nil
		if s.joinPending() || s.shortStopping.Load() || s.clusterPaused() || s.forceFrozen() {
			continue
		}
		if drainOnly {
			// A pending detach or leave needs only completion checks.
			retry = r.continueDrain()
			continue
		}
		catalog, releaseCatalog := r.pinPGCatalog()
		if catalog == nil {
			releaseCatalog()
			continue
		}
		// Continuations consume the existing targets. Only publication of a
		// new catalog after needRebuild may invoke the solver again.
		if planned != catalog.captured {
			targets = nil
		}
		descriptions := catalog.groups[group]
		// Keep the immutable catalog pinned while exchanging PG aggregates.
		// No journal or storage lock spans the calls.
		optional := false
		plan, ok := r.pendingPGPlan(group)
		if !ok {
			plan, ok = r.nextPressureGroup(group)
		}
		if !ok {
			if planned != catalog.captured {
				var err error
				targets, err = r.coordinatedTargets(catalog, group)
				if err != nil {
					releaseCatalog()
					retry = time.After(time.Second)
					continue
				}
				planned = catalog.captured
			}
			plan, ok = r.nextPlacementTarget(targets)
			optional = ok && targets.optional
			if !ok && targets != nil && targets.cursor < len(targets.targets) {
				releaseCatalog()
				retry = time.After(time.Second)
				continue
			}
		}
		if !ok {
			// RAM recovery and bounded capacity splits retain their existing
			// specialized paths. Infeasible whole ranges can require a split.
			plan, ok = r.planNextGroup(group, descriptions)
		}
		releaseCatalog()
		var err error
		if ok {
			if optional && !r.beginOptionalBalance(time.Now()) {
				targets = nil
				continue
			}
			ctx, cancel := context.WithCancel(s.ctx)
			started := time.Now()
			err = r.move(ctx, plan)
			cancel()
			if errors.Is(err, ErrBucketNotFound) {
				// A committed bucket deletion may also strand a started PG round
				// before its range fences. Complete the ordinary, proof-backed
				// abort handshake before considering an unaccepted offer.
				cleanup, stop := context.WithTimeout(s.ctx, 3*time.Second)
				cancelled, cancelErr := r.cancelDeletedBucketRound(cleanup, plan)
				stop()
				if cancelErr != nil {
					err = cancelErr
				} else if cancelled {
					targets = nil
					select {
					case worker.wake <- struct{}{}:
					default:
					}
					continue
				}
				// An offer can outlive a committed bucket tombstone if deletion
				// wins before the PG round is accepted. Retire only that unaccepted
				// scheduling shell; accepted rounds need the proof-based handshake.
				retired, retireErr := r.retireDeletedBucketOffer(plan)
				if retireErr != nil {
					err = retireErr
				} else if retired {
					targets = nil
					select {
					case worker.wake <- struct{}{}:
					default:
					}
					continue
				}
			}
			elapsed := time.Since(started)
			if optional || err == nil {
				r.finishBalanceStep(time.Now(), elapsed, optional)
			}
			if optional {
				targets = nil
			}
			if err == nil {
				s.statistics.recordMove(elapsed)
				select {
				case worker.wake <- struct{}{}:
				default:
				}
			}
		} else if group == "" {
			if s.cleanupIdle() {
				_ = r.collectMemos()
				_ = r.collectAbortedImports()
			}
			retry = r.continueDrain()
			drainOnly = retry != nil
		}
		if err != nil {
			retry = time.After(time.Second)
		}
		runtime.Gosched()
		if err != nil && (err.Error() != reported || time.Since(reportedAt) > 30*time.Second) {
			log.Printf("STQR rebuild node=%s pg=%q: %v", r.node, group, err)
			reported, reportedAt = err.Error(), time.Now()
		}
	}
}

func (r *rangeManager) continueDrain() <-chan time.Time {
	s := r.server
	if !s.drainPending() {
		return nil
	}
	if s.cleanupIdle() {
		if err := r.finishEmptyDrains(); err == nil {
			_ = r.finishNodeDrain(s.ctx)
		}
	}
	if s.drainPending() {
		return time.After(time.Second)
	}
	return nil
}

// Only an unfenced, undecided source transaction may be cancelled after its
// bucket is durably deleted. The target rejects late reserves before the source
// records its abort; the PG coordinator then closes the accepted generation.
func (r *rangeManager) cancelDeletedBucketRound(ctx context.Context, p rangePlan) (bool, error) {
	if p.Source != r.node {
		return false, nil
	}
	r.mu.Lock()
	round, found := r.retainedPGRoundLocked(p.id())
	state := r.pgStates[round.Group]
	t := r.txns[p.id()]
	active := found && state != nil && state.Active != nil && state.Active.Round.ID == p.id()
	unsafe := t != nil && (t.pending != nil || t.cut != nil || t.fenced || t.fencing || t.decision != nil || t.sourceReady.RecordSequence != 0 || t.targetReady.RecordSequence != 0)
	needsRangeAbort := t != nil && !t.aborted
	r.mu.Unlock()
	if !active || unsafe {
		return false, nil
	}
	r.server.bucketMu.RLock()
	bucket := r.server.bucketsByID[volume.ID(p.Before.Bucket)]
	r.server.bucketMu.RUnlock()
	if bucket == nil || !bucket.storageDescription().DeletionComplete {
		return false, nil
	}
	if needsRangeAbort {
		if _, err := r.call(ctx, p.Target, peerRangeAbort, mustRangeWire(p)); err != nil {
			return false, err
		}
		if err := r.abort(p); err != nil {
			return false, err
		}
	}
	if err := r.abortPG(ctx, p); err != nil {
		return false, err
	}
	return true, nil
}

// A committed tombstone proves that the bucket cannot start a new PG round.
// Preserve any accepted round or range transaction for its normal recovery.
// The retirement record removes only an unaccepted offer and replays after a
// crash, so the stale offer cannot indefinitely block a global barrier.
func (r *rangeManager) retireDeletedBucketOffer(p rangePlan) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for group, offered := range r.pgOffers {
		if offered.id() != p.id() || offered.Before.Bucket != p.Before.Bucket {
			continue
		}
		if state := r.pgStates[group]; state != nil && state.Active != nil {
			return false, nil
		}
		if r.txns[p.id()] != nil {
			return false, nil
		}
		r.server.bucketMu.RLock()
		bucket := r.server.bucketsByID[volume.ID(p.Before.Bucket)]
		r.server.bucketMu.RUnlock()
		if bucket == nil || !bucket.storageDescription().DeletionComplete {
			return false, nil
		}
		_, err := r.persist(rangePGOfferRetired, rangeEvent{PGGroup: group, Plan: mustRangeWire(offered)})
		return err == nil, err
	}
	return false, nil
}
func (r *rangeManager) pendingPGPlan(group string) (rangePlan, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	// Accepted work must resume before an older, unaccepted local proposal.
	// A competing source may have won while that proposal was in flight.
	for id, state := range r.pgStates {
		if id.String() != group || state.Active == nil {
			continue
		}
		p, err := decodeRangePlan(state.Active.Round.Plan)
		if err == nil && p.Source == r.node {
			return p, true
		}
		return rangePlan{}, false
	}
	for id, p := range r.pgOffers {
		if id.String() == group && p.Source == r.node {
			return p, true
		}
	}
	for _, id := range r.order {
		t := r.txns[id]
		if t.plan.Source != r.node || !r.active(t) {
			continue
		}
		b, err := r.server.Bucket(newVolumeID(t.plan.Before.Bucket.String()))
		if err == nil && b.Describe().Policy.PlacementGroup == group {
			return t.plan, true
		}
	}
	return rangePlan{}, false
}

// A global slot only fences scopes it actually changes. PG payload work is not
// a completion condition for an unrelated global administrative generation.
func (r *rangeManager) blocksGlobalLocked(claim controlClaim) bool {
	if claim.GlobalBarrier {
		if r.busyLocked() || len(r.pgOffers) > 0 {
			return true
		}
		for _, state := range r.pgStates {
			if state.Active != nil {
				return true
			}
		}
	}
	for _, p := range r.pgOffers {
		if claim.Exclusion != nil || r.server.blocksPlacement(claim, p.Before.Bucket) {
			return true
		}
	}
	for _, t := range r.txns {
		if !r.active(t) {
			continue
		}
		if claim.Exclusion != nil || r.server.blocksPlacement(claim, t.plan.Before.Bucket) {
			return true
		}
	}
	for _, state := range r.pgStates {
		if state.Active == nil {
			continue
		}
		p, _ := decodeRangePlan(state.Active.Round.Plan)
		if claim.Exclusion != nil || r.server.blocksPlacement(claim, p.Before.Bucket) {
			return true
		}
	}
	return false
}
