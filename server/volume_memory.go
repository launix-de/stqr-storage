// SPDX-License-Identifier: GPL-3.0-only
package server

import "github.com/launix-de/stqr-storage/volume"

// Every node-owned native store uses the same byte broker. The page ceiling is
// only a secondary local guard; separate volumes cannot each consume maxram.
func (s *Server) configureVolumeMemory(store *volume.Volume) error {
	if err := store.SetMemoryBudget(s.memoryBudgetPool()); err != nil {
		return err
	}
	_, limit, _ := s.memoryLimits()
	store.SetRetainedPageLimit(int(min(max(uint64(1), limit/volume.PageSize), uint64(^uint(0)>>1))))
	return nil
}

func (s *Server) resizeVolumeMemoryLimits() {
	_, limit, _ := s.memoryLimits()
	pages := int(min(max(uint64(1), limit/volume.PageSize), uint64(^uint(0)>>1)))
	s.mu.RLock()
	stores := make([]*volume.Volume, 0, len(s.volumes)+len(s.recoveryVolumes)+1)
	for _, managed := range s.volumes {
		stores = append(stores, managed.store)
	}
	for _, managed := range s.recoveryVolumes {
		stores = append(stores, managed.store)
	}
	s.mu.RUnlock()
	if s.control != nil && s.control.ledger != nil {
		stores = append(stores, s.control.ledger.journal.store)
	}
	for _, store := range stores {
		store.SetRetainedPageLimit(pages)
	}
}
