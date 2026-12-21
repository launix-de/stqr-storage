// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"time"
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
