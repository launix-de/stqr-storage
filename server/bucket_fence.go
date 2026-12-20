// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func (s *Server) bucketFrozen(bucket volume.ID) bool {
	if s.clusterPaused() {
		return true
	}
	if s.control == nil {
		return false
	}
	if frozen, active := s.control.admissionWrites(client.ID(bucket)); active {
		return frozen
	}
	l := s.control.ledger
	l.mu.Lock()
	defer l.mu.Unlock()
	return s.controlSlotWrites(l.slot, client.ID(bucket))
}
