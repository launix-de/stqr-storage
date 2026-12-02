// SPDX-License-Identifier: GPL-3.0-only
package server

import "github.com/launix-de/stqr-storage/volume"

func (s *Server) storageHealth() error {
	s.mu.RLock()
	stores := make([]*volume.Volume, 0, len(s.volumes)+1)
	stores = append(stores, s.system)
	for _, m := range s.volumes {
		stores = append(stores, m.store)
	}
	s.mu.RUnlock()
	for _, store := range stores {
		if store != nil {
			if err := store.Health(); err != nil {
				return err
			}
		}
	}
	return nil
}
