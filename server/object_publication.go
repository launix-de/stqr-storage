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
// contain ONE atomic native mutation: retries are allowed only before publish.
// It must not wait on peers or acquire a range/manager mutex.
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
			h, acquired, e := store.TryOpenGuarded(true, admission.guard)
			if e != nil {
				return e
			}
			if !acquired {
				return &metadataAdmissionWait{volume: store}
			}
			defer h.Close()
			return apply(h)
		}()
		if retry.include(err) {
			continue
		}
		var wait *metadataAdmissionWait
		if !errors.As(err, &wait) {
			return err
		}
		ready, e := s.waitUserMetadata(ctx, wait.volume)
		if e != nil {
			return e
		}
		ready.Close()
	}
}
