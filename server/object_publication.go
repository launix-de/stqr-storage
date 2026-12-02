// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"

	"github.com/launix-de/stqr-storage/volume"
)

// Administrative/import workers have already validated their semantic range or
// control claim. Their local native publication still joins the same identity,
// inventory, object and request cut as ordinary client operations. apply must
// contain ONE accepted atomic native mutation: retries are allowed only before
// publish. Each invocation must create fresh input readers or rewind inputs it
// exclusively owns; a prepublication admission check may consume prepared input.
// Failures after that mutation must be marked as PublicationError. The callback
// must not wait on peers or acquire a range/manager mutex.
func (s *Server) publishObjectLocally(ctx context.Context, store *volume.Volume, key volume.Key, request volume.ID, apply func(*volume.Handle) error) error {
	b, err := s.Bucket(key.Bucket)
	if err != nil {
		return err
	}
	var retry objectAdmissionRetry
	for {
		admission, err := acquireObjectAdmission(ctx, b, principal{cowInternal: true}, key.Object, request, true, &retry)
		if err != nil {
			return err
		}
		err = func() error {
			defer admission.Close()
			s.mu.RLock()
			managed := s.volumes[store.Identity().VolumeID.String()]
			current := managed != nil && managed.store == store
			s.mu.RUnlock()
			if !current {
				return fail(503, "local publication volume was detached; retry")
			}
			h, acquired, e := store.TryOpenBufferedGuarded(admission.guard)
			if e != nil {
				return e
			}
			if !acquired {
				return &metadataAdmissionWait{volume: store}
			}
			defer h.Close()
			return apply(h)
		}()
		// A certificate describes just one native invocation. A later error must
		// never replay an operation whose outcome may already be visible.
		var publication interface{ MayHavePublished() bool }
		if errors.Is(err, volume.ErrRecovery) || (errors.As(err, &publication) && publication.MayHavePublished()) {
			return err
		}
		if retry.include(err) {
			continue
		}
		var ledgerWait *quotaLedgerWait
		if errors.As(err, &ledgerWait) {
			// This resource is independent of native metadata admission. In
			// particular a ledger writer can itself be waiting on our stripe.
			if e := ledgerWait.wait(ctx); e != nil {
				return e
			}
			continue
		}
		var wait *metadataAdmissionWait
		var nativeWait *volume.AdmissionBusyError
		if (errors.As(err, &wait) && wait.volume == store) ||
			(errors.As(err, &nativeWait) && nativeWait.Volume() == store) {
			// Both certificates guarantee the native publication never ran.
			// The closure has dropped its handle and all object/range admission
			// before waiting. Buffered readiness permits accepted writes while
			// an earlier, unrelated physical checkpoint remains in flight.
			if e := s.waitQuotaProtection(ctx, store); e != nil {
				return e
			}
			continue
		}
		return err
	}
}
