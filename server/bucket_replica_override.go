// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"time"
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

// READY is already an ALL-member, bucket-fenced part of metadata publication.
// Each primary validates its own maintained range aggregates with the native
// solver. This neither chooses a second placement map nor starts transfers.
// Actual handoffs still reserve and validate space when they run; measurements
// at administrative admission cannot promise future capacity.
func (s *Server) requireBucketReplicaIncreases(candidate *systemView) error {
	for _, d := range candidate.descriptions {
		goal := d.Policy
		if d.DesiredPolicy != nil {
			goal = *d.DesiredPolicy
		}
		if d.DeletionComplete || goal.ReplicaOverride == 0 {
			continue
		}
		old, err := s.Bucket(mustBucketID(d.ID))
		if err != nil && err != ErrBucketNotFound {
			return err
		}
		if old != nil {
			previous := old.Describe()
			prior := previous.Policy
			if desired := previous.DesiredPolicy; desired != nil {
				prior = *desired
			}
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
		resources := make([]placementResource, len(destinations))
		options := make([]placementOption, len(destinations))
		for i, v := range destinations {
			resources[i] = placementResource{Node: v.node, Capacity: v.capacity, Free: v.free}
			allocation := uint64(0)
			if old == nil {
				allocation = 1
			}
			options[i] = placementOption{Range: 0, Volume: i, Allocate: allocation}
		}
		// An empty new namespace still needs eligible space on distinct nodes.
		copies := s.requiredReplicas(goal, candidate.manifest.Membership)
		solution := solvePlacement([]placementDemand{{Bucket: client.ID(newVolumeID(d.ID)), Copies: copies, Bytes: 1}}, resources, options, nil)
		if len(solution.Pending) != 0 {
			return fail(409, "bucket copy count exceeds the eligible nodes with available space")
		}
		if old == nil {
			continue
		}
		probe = old.Describe()
		probe.DesiredPolicy = &goal
		targets := s.scopes.buildPlacementTargetsAt("*", []BucketDescription{probe}, time.Now(), true)
		if targets == nil || targets.pending != 0 {
			return fail(507, "insufficient placement capacity for the requested bucket copies")
		}
	}
	return nil
}
