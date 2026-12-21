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

// A policy version alone never transfers ownership. A concrete location
// must satisfy the new mask, class and replica count before publication.
func (s *Server) replicaPolicyInPlace(d BucketDescription) bool {
	if d.DesiredPolicy == nil {
		return false
	}
	id, err := bucketID(d.ID)
	image := s.placement.Load()
	if err != nil || image == nil {
		return false
	}
	goal := *d.DesiredPolicy
	view := s.currentSystem.Load()
	if view == nil {
		return false
	}
	// A partial generation publishes the full demand. The missing copies
	// remain visible until eligible nodes join and the next rebuild fills them.
	need := s.requiredReplicas(goal, view.manifest.Membership)
	if goal.PlacementGroup != "" {
		d.Policy = goal
		members, _, err := pgMembersFrom(d, view, s.placementGroups.Load())
		if err != nil {
			return false
		}
		need = min(need, len(members))
	}
	entries := image.bucketEntries(client.ID(id))
	for _, entry := range entries {
		if entry.State != 0 || len(entry.Locations) != need || !s.replicaLocationsSatisfy(goal, entry.Locations) {
			return false
		}
	}
	return len(entries) > 0
}
