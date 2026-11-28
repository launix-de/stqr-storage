// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"time"

	"github.com/launix-de/stqr-storage/internal/decay"
)

const defaultPlacementStatsHalfLife = decay.DefaultLongHalfLife

func (s *Server) placementStatsHalfLife() time.Duration {
	s.mu.RLock()
	halfLife := s.cfg.PlacementStatsHalfLife
	s.mu.RUnlock()
	if halfLife <= 0 {
		return defaultPlacementStatsHalfLife
	}
	return halfLife
}
