// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
)

func (s *Server) validateBucketReplicaRequest(p BucketPolicy, copies uint16) error {
	if copies == 0 {
		return nil
	}
	mask, ok := s.placementGroups.Load().mask(p.PlacementGroup, p.PlacementMaskVersion)
	if !ok || mask.Storage == nil {
		return fail(409, "placement group storage policy is unavailable")
	}
	if mask.Storage.PlacementMode != "count" {
		return fail(409, "fixed bucket copy counts require count placement")
	}
	if copies < mask.Storage.Redundancy.Replicas {
		return fail(409, "bucket copies must not be below the placement group minimum")
	}
	if p.StorageStrategy == "ram" && copies > 1 {
		return fail(501, "RAM replication is not implemented")
	}
	if copies > 1 && s.controller == nil && !s.metadataPreview {
		return fail(501, "bucket replication requires the cluster controller")
	}
	return nil
}

// Only the coordinator checks a prospective increase against all owners.
// PREPARE is admission, not a reservation for a future transfer.
func (s *Server) requireBucketReplicaIncreases(candidate *systemView) error {
	for _, d := range candidate.descriptions {
		goal := quotaPolicy(d)
		if d.DeletionComplete || goal.ReplicaOverride == 0 {
			continue
		}
		old, err := s.Bucket(mustBucketID(d.ID))
		if err != nil && err != ErrBucketNotFound {
			return err
		}
		if old != nil {
			prior := quotaPolicy(old.Describe())
			if prior.ReplicaOverride == goal.ReplicaOverride || prior.Redundancy.Replicas >= goal.Redundancy.Replicas {
				continue
			}
		}
		if s.scopes == nil {
			return fail(503, "placement admission is not ready")
		}
		probe := d
		probe.Policy, probe.DesiredPolicy = goal, nil
		destinations, _ := s.scopes.destinations(probe, true)
		eligible := make(map[client.ID]bool)
		for _, v := range destinations {
			if old != nil || v.free > 0 {
				eligible[v.node] = true
			}
		}
		if len(eligible) < s.requiredReplicas(goal, candidate.manifest.Membership) {
			return fail(409, "bucket copy count exceeds the eligible nodes with available space")
		}
		if old == nil {
			continue
		}
		probe = old.Describe()
		members, err := s.scopes.placementMembers(probe)
		if err != nil {
			return err
		}
		if members[0] != s.scopes.node {
			continue
		}
		probe.DesiredPolicy = &goal
		targets, err := s.scopes.solveGroup("*", []BucketDescription{probe}, true)
		if err != nil {
			return err
		}
		if targets == nil || targets.pending != 0 {
			return fail(507, "insufficient placement capacity for the requested bucket copies")
		}
	}
	return nil
}
