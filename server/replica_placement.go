// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
)

func (s *Server) requiredReplicas(p BucketPolicy, membership client.Membership) int {
	return requiredReplicas(p, membership, s.placementGroups.Load())
}

func requiredReplicas(p BucketPolicy, membership client.Membership, groups *placementGroupImage) int {
	if p.Redundancy.Mode != "replication" {
		return 1
	}
	if p.PlacementMode != "everywhere" {
		return int(p.Redundancy.Replicas)
	}
	_, ok := groups.mask(p.PlacementGroup, p.PlacementMaskVersion)
	if !ok {
		return len(membership.Members)
	}
	n := 0
	for _, member := range membership.Members {
		if groups.allowsNodeVersion(p.PlacementGroup, p.PlacementMaskVersion, member.ID.String()) {
			n++
		}
	}
	return n
}
