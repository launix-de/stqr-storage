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

// A new PG version can keep an already valid set. Placement then runs
// on every required copy under the bucket's control fence; no data handoff is
// needed merely because the central mask/version number changed.
func (s *Server) replicaPolicyInPlace(d BucketDescription) bool {
	if d.DesiredPolicy == nil || d.Policy.ReadAcceleration != d.DesiredPolicy.ReadAcceleration {
		return false
	}
	view := s.currentSystem.Load()
	if view == nil {
		return false
	}
	goal := *d.DesiredPolicy
	need := s.requiredReplicas(goal, view.manifest.Membership)
	if need < 2 {
		return false
	}
	id, err := bucketID(d.ID)
	if err != nil {
		return false
	}
	entries := s.placement.Load().bucketEntries(client.ID(id))
	if len(entries) == 0 {
		return false
	}
	for _, entry := range entries {
		if entry.State != 0 || len(entry.Locations) < 2 || len(entry.Locations) > need {
			return false
		}
		if !s.replicaLocationsSatisfy(goal, entry.Locations) {
			return false
		}
	}
	return true
}
