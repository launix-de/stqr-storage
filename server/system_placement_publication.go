// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"reflect"
	"slices"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

// System installation prepares journal retirement outside identity stripes.
// Once the full identity mask is held it may only TRY the range manager. A
// second retirement check closes a race with a round started during planning.
type systemPlacementWait struct {
	r      *rangeManager
	view   *systemView
	retire bool
}

func (w *systemPlacementWait) Error() string {
	return "range publication changed; retry system installation"
}
func (w *systemPlacementWait) wait(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if w.retire {
		return w.r.retirePGMembershipFor(w.view)
	}
	timer := time.NewTicker(time.Millisecond)
	defer timer.Stop()
	for {
		if w.r.mu.TryLock() {
			w.r.mu.Unlock()
			return ctx.Err()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
}

type systemPlacementGuard struct {
	r           *rangeManager
	publication *rangePlacementPublication
	closed      bool
}

func (g *systemPlacementGuard) Close() {
	if g != nil && !g.closed {
		g.closed = true
		g.r.mu.Unlock()
	}
}
func (g *systemPlacementGuard) Publish() {
	if g == nil || g.closed {
		panic("server: placement guard is not active")
	}
	g.r.publishPlacementLocked(g.publication)
}

// All validation and allocation that can fail happens before publishing any
// account/bucket/head pointer. Publish is RAM-only and cannot fail afterward.
func (r *rangeManager) trySystemPlacement(view *systemView) (*systemPlacementGuard, error) {
	if !r.mu.TryLock() {
		return nil, &systemPlacementWait{r: r, view: view}
	}
	epoch := view.manifest.Membership.Epoch
	if r.staleScope(epoch) != nil {
		r.mu.Unlock()
		return nil, &systemPlacementWait{r: r, view: view, retire: true}
	}
	for _, state := range r.pgStates {
		if state.Active != nil && state.Active.Round.Membership < epoch {
			r.mu.Unlock()
			return nil, &systemPlacementWait{r: r, view: view, retire: true}
		}
	}
	for _, offer := range r.pgOffers {
		if offer.Before.Membership < epoch {
			r.mu.Unlock()
			return nil, &systemPlacementWait{r: r, view: view, retire: true}
		}
	}
	publication, err := r.preparePublishedGenerationLocked(view)
	if err != nil {
		r.mu.Unlock()
		return nil, err
	}
	return &systemPlacementGuard{r: r, publication: publication}, nil
}

// Control publication carries both images. Disjoint decisions installed since
// its reservation must never be replaced with a stale catalog pointer.
func (r *rangeManager) preparePublishedGenerationLocked(view *systemView) (*rangePlacementPublication, error) {
	if view == nil || view.placement == nil {
		return nil, errControlConflict
	}
	// Compare routing on both sides of installation. A committed move may
	// already be visible while its cleanup is still active and CUR unchanged.
	publication, err := r.preparePlacementLocked(view)
	if err != nil {
		return nil, err
	}
	for _, txn := range r.txns {
		if !r.active(txn) {
			continue
		}
		p := txn.plan
		for _, e := range p.Before.Entries {
			old, ok := publication.before.lookup(p.Before.Bucket, e.Start)
			next, known := publication.image.lookup(p.Before.Bucket, e.Start)
			if ok && (!known || !reflect.DeepEqual(old, next)) {
				return nil, errControlConflict
			}
		}
	}
	return publication, nil
}

// A decision may cover several keys. Publish an updated range table only
// after a whole range is committed, never during an individual key cut.
func (r *rangeManager) publishGenerationProgressLocked() error {
	if r.server.currentSystem.Load() == nil && len(r.order) == 0 {
		return nil
	}
	view := r.server.currentSystem.Load()
	if view == nil {
		return errControlConflict
	}
	before := r.server.placement.Load()
	if before == nil || r.activity.Load() == nil {
		restored, err := r.preparePlacementLocked(view)
		if err != nil {
			return err
		}
		r.publishPlacementLocked(restored)
		return nil
	}
	batch := &rangePlacementPublication{before: before}
	byBucket := map[client.ID][]client.RangeEntry{}
	for _, id := range r.order {
		t := r.txns[id]
		if t.decision == nil || t.usageApplied || t.forceRetired {
			continue
		}
		p := t.plan
		rows := byBucket[p.Before.Bucket]
		if rows == nil {
			rows = before.bucketEntries(p.Before.Bucket)
		}
		i := slices.IndexFunc(rows, func(row client.RangeEntry) bool { return reflect.DeepEqual(row, p.Before.Entries[0]) })
		if i < 0 {
			continue
		}
		byBucket[p.Before.Bucket] = slices.Replace(rows, i, i+1, p.After.Entries...)
		batch.applied = append(batch.applied, t)
		batch.cuts = append(batch.cuts, userQuotaHandoffCut{Plan: p, LogicalUsed: t.decision.LogicalUsed, Sequence: t.commitProof.RecordSequence})
	}
	if len(batch.applied) == 0 {
		return nil
	}
	var err error
	batch.image, err = before.withProgress(view, byBucket)
	if err != nil {
		return err
	}
	r.publishPlacementLocked(batch)
	return nil
}
