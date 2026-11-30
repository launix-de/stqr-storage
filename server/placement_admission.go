// SPDX-License-Identifier: GPL-3.0-only
package server

import "github.com/launix-de/stqr-storage/client"

// Only metadata admission consults this snapshot. Liveness does not change
// committed membership, ownership, or an already accepted replica target.
func (s *Server) admitPlacementReplication(mask PlacementMask) error {
	if mask.Storage == nil || mask.Storage.PlacementMode == "everywhere" || mask.Storage.Redundancy.Mode != "replication" || mask.Storage.Redundancy.Replicas < 2 {
		return nil
	}
	var members []client.Member
	if view := s.currentSystem.Load(); view != nil {
		members = view.manifest.Membership.Members
	} else if s.admissionMembers != nil {
		members = s.admissionMembers.Members
	} else if id, e := parseID(s.cfg.Node.ID); e == nil {
		members = []client.Member{{ID: client.ID(id)}}
	}
	eligible := 0
	for _, member := range members {
		if mask.NodeSelection == "all" {
			eligible++
			continue
		}
		for _, node := range mask.Nodes {
			if node.NodeID == member.ID.String() && (node.Mode != VolumesWhitelist || len(node.Volumes) > 0) {
				eligible++
				break
			}
		}
	}
	if eligible < 2 {
		return fail(409, "replication requires at least two distinct nodes selected by the placement group; local volumes provide striping, not node replicas")
	}
	return nil
}
