// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func (s *Server) bucketFrozen(bucket volume.ID) bool {
	return s.clusterPaused() || s.controlBusy(client.ID(bucket), s.controlClaimWrites)
}
