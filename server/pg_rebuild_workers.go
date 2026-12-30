// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"sync"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type pgRebuildWorker struct{ wake, resume, stop chan struct{} }

type pgRebuildCatalog struct {
	reclaim   bool
	preserved sync.Map
	sequence  uint64
	plans     sync.Map
	memory    *pgCatalogMemory
	groups    map[string][]BucketDescription
	captured  time.Time
	snapshots []client.StatsSnapshot
	seen      map[client.ID]time.Time
}

func (r *rangeManager) unfinished(c *pgRebuildCatalog, group string, view *systemView) bool {
	if r.scoped(group) != nil {
		return true
	}
	for _, d := range c.groups[group] {
		if d.State == BucketDeleting {
			return true
		}
		if view != nil && view.next != nil {
			if _, ok := view.next.bounds[client.ID(newVolumeID(d.ID))]; ok {
				return true
			}
		}
	}
	// A restart can leave an offer to retire or an accepted round to
	// finish even when the scope no longer has a NEXT map.
	_, pending := r.interruptedSource(client.ID(newVolumeID(group)))
	return pending
}

// Collect catalog/telemetry once per requested pass. PG workers never enumerate the
// full bucket catalog. There is no global network wait in this dispatcher.
func (r *rangeManager) startPGWorkers() {
	s := r.server
	// Drain completion may wait on membership RPCs. Keep it off the solver
	// dispatcher. Only an outstanding drain arms the continuation timer.
	drain := make(chan struct{}, 1)
	s.workers.Add(2)
	go func() {
		defer s.workers.Done()
		var retry <-chan time.Time
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-drain:
			case <-retry:
			}
			retry = r.continueDrain()
		}
	}()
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
			all := r.allGroups.Swap(false)
			catalog, policyPools, knownVolumes, err := r.preparePGCatalog(time.Now())
			if err != nil {
				// Retry only a requested pass whose catalog could not be built.
				select {
				case <-s.ctx.Done():
					return
				case <-time.After(time.Second):
					if all {
						r.allGroups.Store(true)
					}
					r.needRebuild.Store(true)
					r.signalRebuild()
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
			r.prunePressureLocked(s.placement.Load())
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
				_, loaded := r.loads.Load(group)
				_, continued := r.continueSolve.LoadAndDelete(group)
				solve := all || continued || loaded || r.hasPressure(catalog.groups[group])
				if !solve && !exists && !(group == "" && catalog.reclaim) && !r.unfinished(catalog, group, s.currentSystem.Load()) {
					continue
				}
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
				signal := worker.resume
				if solve {
					signal = worker.wake
				}
				select {
				case signal <- struct{}{}:
				default:
				}
			}
			r.pgRuntime.workersMu.Unlock()
			if s.drainPending() {
				select {
				case drain <- struct{}{}:
				default:
				}
			}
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

func (r *rangeManager) continueDrain() <-chan time.Time {
	s := r.server
	if !s.drainPending() {
		return nil
	}
	// The drain checks its own placement and active transfers. An unrelated
	// stream of requests must not keep an empty disk draining forever.
	if err := r.finishEmptyDrains(); err == nil {
		_ = r.finishNodeDrain(s.ctx)
	}
	if s.drainPending() {
		return time.After(time.Second)
	}
	return nil
}

// Only an unfenced, undecided source transaction may be cancelled after its
// bucket enters the committed deleting state. The target rejects late reserves before the source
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
	unsafe := t != nil && (t.pending != nil || t.cut != nil || t.fenced || t.decision != nil || t.sourceReady.RecordSequence != 0 || t.targetReady.RecordSequence != 0)
	needsRangeAbort := t != nil && !t.aborted
	r.mu.Unlock()
	if !active || unsafe {
		return false, nil
	}
	r.server.bucketMu.RLock()
	bucket := r.server.bucketsByID[volume.ID(p.Before.Bucket)]
	r.server.bucketMu.RUnlock()
	if bucket == nil || bucket.storageDescription().State != BucketDeleting {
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

// A proposal never granted authority. On recovery discard it only if there
// is no accepted round or transaction that could already be using its ID.
func (r *rangeManager) retireOffer(group client.ID) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.pgOffers[group]
	state := r.pgStates[group]
	if !ok || state != nil && state.Active != nil || r.txns[p.id()] != nil {
		return nil
	}
	_, err := r.persist(rangePGOfferRetired, rangeEvent{PGGroup: group, Plan: mustRangeWire(p)})
	return err
}

// A global slot only fences scopes it actually changes. PG payload work is not
// a completion condition for an unrelated global administrative generation.
func (r *rangeManager) blocksGlobalLocked(claim controlClaim) bool {
	if r.hasScoped(&claim) {
		return true
	}
	if claim.GlobalBarrier || claim.addsMembers() {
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

// Only journal recovery consults pre-publication work. An unaccepted offer
// can never initiate a new transfer.
func (r *rangeManager) interruptedSource(group client.ID) (rangePlan, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if state := r.pgStates[group]; state != nil && state.Active != nil {
		p := mustDecodePGPlan(state.Active.Round.Plan)
		return p, p.Source == r.node
	}
	p, ok := r.pgOffers[group]
	return p, ok
}
