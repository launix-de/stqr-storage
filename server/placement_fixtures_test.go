// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func (s *Server) pgForPlan(p rangePlan) (client.ID, []client.ID, uint64, error) {
	b, err := s.Bucket(volume.ID(p.Before.Bucket))
	if err != nil {
		return client.ID{}, nil, 0, err
	}
	d := b.Describe()
	if d.Policy.PlacementGroup == "" {
		return client.ID{}, nil, 0, nil
	}
	group, err := bucketID(d.Policy.PlacementGroup)
	if err != nil || group == systemPlacementGroup {
		return client.ID{}, nil, 0, errControlConflict
	}
	members, mask, err := s.pgMembers(d)
	return client.ID(group), members, mask, err
}

func (r *rangeManager) capacityNeed(v rangeDestination, destinations []rangeDestination, policies ...BucketPolicy) uint64 {
	return r.capacityNeeds(destinations, policies...)[v.volume.ID]
}

func (r *rangeManager) destinations(d BucketDescription, fresh ...bool) ([]rangeDestination, map[client.ID]uint64) {
	return r.eligibleDestinations(d, r.server.placementGroups.Load(), fresh...)
}

// Offline observations cannot justify a replacement. A handoff already bound
// while online must resume its exact durable decision after disconnect/restart.
func (r *rangeManager) replicaLocationState(loc client.Location) (online, draining bool) {
	s := r.server
	var snapshot *client.StatsSnapshot
	if loc.Node == r.node {
		s.mu.RLock()
		managed := s.volumes[loc.Volume.String()]
		if managed != nil {
			online = !s.closed && (managed.config.State == "active" || managed.config.State == "draining")
			draining = s.cfg.Node.Draining || managed.config.State == "draining"
		}
		s.mu.RUnlock()
		return online, draining
	} else {
		s.peerStatsMu.RLock()
		o := s.peerStats[loc.Node]
		if o != nil && o.online && o.snapshot != nil && o.connection.Capabilities&client.CapabilityReplicaTopology != 0 {
			copy := *o.snapshot
			snapshot = &copy
		}
		s.peerStatsMu.RUnlock()
	}
	if snapshot == nil || snapshot.NodeState > 1 {
		return false, false
	}
	for _, v := range snapshot.Volumes {
		if v.ID == loc.Volume {
			return v.State == 1 || v.State == 2, snapshot.NodeState == 1 || v.State == 2
		}
	}
	return false, false
}

// Completed moves are events in the common measurement stream. A ratio of
// equally weighted duration/count rates gives mean duration per move, including
// idle decay, without a private moving average in the rebuild worker.
func (b *statisticsBook) recordMove(elapsed time.Duration) {
	if elapsed <= 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.moveNS.Add(int64(elapsed))
	b.moveCount.Add(1)
}
