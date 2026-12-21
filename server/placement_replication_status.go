// SPDX-License-Identifier: GPL-3.0-only
package server

import "github.com/launix-de/stqr-storage/client"

// Prepared with the immutable placement image, never reconstructed by a status
// reader. Counts describe committed copies, not a promise of node reachability.
type bucketReplicationStatus struct {
	RequiredCopies        uint64 `json:"required_copies"`
	MinimumCopies         uint64 `json:"minimum_copies"`
	Ranges                uint64 `json:"ranges"`
	UnderreplicatedRanges uint64 `json:"underreplicated_ranges"`
	MissingCopies         uint64 `json:"missing_copies"`
	FailedRanges          uint64 `json:"failed_ranges"`
}

type placementBucketCounters struct {
	copies  map[int]uint64
	states  [6]uint64
	unbound bool
}

type groupReplicationStatus struct {
	UnderreplicatedBuckets uint64 `json:"underreplicated_buckets"`
	MissingCopies          uint64 `json:"missing_copies"`
	FailedRanges           uint64 `json:"failed_ranges"`
}

func (image *placementImage) prepareReplicationStatus(view *systemView) {
	image.underreplicatedBuckets, image.failedRanges = 0, 0
	image.replication = make(map[client.ID]bucketReplicationStatus, len(image.counters))
	image.replicationGroups = make(map[string]groupReplicationStatus)
	if view == nil {
		return
	}
	for _, d := range view.descriptions {
		if d.DeletionComplete {
			continue
		}
		id := client.ID(newVolumeID(d.ID))
		goal := d.Policy
		if d.DesiredPolicy != nil {
			goal = *d.DesiredPolicy
		}
		required := requiredReplicas(goal, view.manifest.Membership, view.groupImage)
		status := bucketReplicationStatus{RequiredCopies: uint64(max(1, required))}
		if counters, ok := image.counters[id]; ok {
			status.MinimumCopies = ^uint64(0)
			for copies, count := range counters.copies {
				status.Ranges += count
				status.MinimumCopies = min(status.MinimumCopies, uint64(copies))
				if uint64(copies) < status.RequiredCopies {
					status.UnderreplicatedRanges += count
					status.MissingCopies = addCapacity(status.MissingCopies, saturatingProduct(status.RequiredCopies-uint64(copies), count))
				}
			}
			status.FailedRanges = addCapacity(counters.states[4], counters.states[5])
		}
		if status.Ranges == 0 && id != client.ID(systemBucket) {
			status.MissingCopies = status.RequiredCopies
			status.UnderreplicatedRanges = 1
		}
		image.replication[id] = status
		if status.UnderreplicatedRanges > 0 {
			image.underreplicatedBuckets++
		}
		image.failedRanges += status.FailedRanges
		groups := []string{d.Policy.PlacementGroup}
		if goal.PlacementGroup != d.Policy.PlacementGroup {
			groups = append(groups, goal.PlacementGroup)
		}
		for _, group := range groups {
			g := image.replicationGroups[group]
			if status.UnderreplicatedRanges > 0 {
				g.UnderreplicatedBuckets++
			}
			g.MissingCopies = addCapacity(g.MissingCopies, status.MissingCopies)
			g.FailedRanges = addCapacity(g.FailedRanges, status.FailedRanges)
			image.replicationGroups[group] = g
		}
	}
}

func (s *Server) bucketReplicationStatus(id client.ID) *bucketReplicationStatus {
	image := s.placement.Load()
	if image == nil {
		return nil
	}
	status, known := image.replication[id]
	if !known {
		return nil
	}
	return &status
}
