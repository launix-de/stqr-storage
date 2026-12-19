// SPDX-License-Identifier: GPL-3.0-only
package server

import "github.com/launix-de/stqr-storage/volume"

// Volume hook installation is administrative, while foreground admission only
// reads this immutable index. Publishing a recovered volume before its callback
// is installed returns retryable unavailability, never a racy map lookup or an
// unprotected write. The index contains volumes, not objects or request history.
type quotaHookImage struct{ stores map[volume.ID]*volume.Volume }

func (s *Server) quotaVolumeHooked(id volume.ID, store *volume.Volume) bool {
	image := s.quotaHooked.Load()
	return image != nil && image.stores[id] == store
}
func (s *Server) publishQuotaVolumeHook(store *volume.Volume) {
	identity := store.Identity()
	id := identity.VolumeID
	if s.scopes != nil && store != s.system {
		// The solver rechecks the relative watermark for the eligible pool.
		start, _ := lazyFreeWatermarks(identity.Size, 0, identity.Size, identity.Size)
		store.OnLowSpace(start, s.scopes.requestRebuild)
	}
	for {
		before := s.quotaHooked.Load()
		if before != nil && before.stores[id] == store {
			return
		}
		next := &quotaHookImage{stores: make(map[volume.ID]*volume.Volume)}
		if before != nil {
			for key, value := range before.stores {
				next.stores[key] = value
			}
		}
		// Install AFTER copying: an old same-ID native handle must not
		// overwrite the replacement whose callback has just been installed.
		next.stores[id] = store
		if s.quotaHooked.CompareAndSwap(before, next) {
			return
		}
	}
}
