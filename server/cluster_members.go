// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"sort"

	"github.com/launix-de/stqr-storage/client"
)

func (s *Server) clusterMembers() ([]client.ID, error) {
	view := s.currentSystem.Load()
	if view == nil || s.control == nil {
		return nil, fail(503, "membership unavailable")
	}
	ids := membershipIDs(view.manifest.Membership)
	sort.Slice(ids, func(i, j int) bool { return bytes.Compare(ids[i][:], ids[j][:]) < 0 })
	if len(ids) == 0 {
		return nil, fail(503, "empty membership")
	}
	return ids, nil
}
