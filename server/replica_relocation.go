// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"crypto/sha256"
	"reflect"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Role changes retain every copy. Volume relocation replaces exactly one
// pinned location on the same node; a node replacement uses add then remove.
func (p rangePlan) validateReplicaTransition(old client.RangeEntry) error {
	if len(old.Locations) < 2 || old.Locations[0].Role != 0 || old.Locations[0].Node != p.Source || old.State != 0 || old.Runtime != (client.ID{}) || len(p.After.Entries) != 1 || old.OwnerEpoch == ^uint64(0) || p.Moving.Start != old.Start || p.Moving.PrefixBits != old.PrefixBits {
		return client.ErrProtocol
	}
	next := p.After.Entries[0]
	if next.Start != old.Start || next.PrefixBits != old.PrefixBits || next.State != old.State || next.Runtime != old.Runtime || next.OwnerEpoch != old.OwnerEpoch+1 || next.PolicyVersion < old.PolicyVersion || len(next.Locations) != len(old.Locations) {
		return client.ErrProtocol
	}
	index := -1
	seen := make(map[client.ID]bool)
	for i, loc := range old.Locations {
		if loc.Volume == (client.ID{}) || loc.Role > 1 || seen[loc.Node] || loc.Class > uint8(volume.SSD) {
			return client.ErrProtocol
		}
		seen[loc.Node] = true
		if loc.Node == p.Target {
			index = i
		}
	}
	if index < 0 {
		return client.ErrProtocol
	}
	expected := append([]client.Location(nil), old.Locations...)
	if p.ReplicaPromote {
		if index == 0 || old.Locations[index].Volume != client.ID(p.Volume) {
			return client.ErrProtocol
		}
		expected[0], expected[index] = expected[index], expected[0]
		expected[0].Role, expected[index].Role = 0, 1
	} else {
		if old.Locations[index].Volume == client.ID(p.Volume) || next.Locations[index].Class > uint8(volume.SSD) {
			return client.ErrProtocol
		}
		expected[index].Volume = client.ID(p.Volume)
		expected[index].Class = next.Locations[index].Class
	}
	if !reflect.DeepEqual(next.Locations, expected) {
		return client.ErrProtocol
	}
	return nil
}

func replicaTopologyDigest(p rangePlan, used uint64) [32]byte {
	e := client.Encoder{B: mustRangeWire(p)}
	if p.ReplicaPromote {
		e.U64(used)
	}
	return sha256.Sum256(e.B)
}

func (r *rangeManager) replicaLogicalUsage(p rangePlan, store *volume.Volume) (uint64, error) {
	totals, known, err := store.QueryAccountingRange(accountingPrefix(p))
	if err != nil {
		return 0, err
	}
	if !known {
		return 0, fail(503, "replica range accounting is not yet established")
	}
	return addCapacity(totals.Ordinary.Logical, totals.Imported.Logical), nil
}

func (s *Server) replicaLocationAllowed(goal BucketPolicy, loc client.Location) bool {
	return loc.Role <= 1 && loc.Volume != (client.ID{}) && bucketClass(goal).Allows(volume.Class(loc.Class)) && s.placementGroups.Load().allowsVersion(goal.PlacementGroup, goal.PlacementMaskVersion, loc.Node.String(), loc.Volume.String())
}

func (s *Server) replicaSetSatisfies(goal BucketPolicy, locations []client.Location) bool {
	view := s.currentSystem.Load()
	if view == nil || len(locations) != s.requiredReplicas(goal, view.manifest.Membership) {
		return false
	}
	return s.replicaLocationsSatisfy(goal, locations)
}

// Placement validity is independent of the requested target count. Partial
// generations must retain one primary and distinct replica nodes.
func (s *Server) replicaLocationsSatisfy(goal BucketPolicy, locations []client.Location) bool {
	if len(locations) == 0 || locations[0].Role != 0 {
		return false
	}
	seen := make(map[client.ID]bool, len(locations))
	for i, loc := range locations {
		if !s.replicaLocationAllowed(goal, loc) || seen[loc.Node] || i > 0 && loc.Role != 1 {
			return false
		}
		seen[loc.Node] = true
	}
	return true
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

func (r *rangeManager) replicaSetOnline(entry client.RangeEntry) bool {
	for _, loc := range entry.Locations {
		if online, _ := r.replicaLocationState(loc); !online {
			return false
		}
	}
	return true
}

// EVERYWHERE shrinks only as part of an explicitly requested membership leave.
// Each removal commits a smaller active set through the existing fenced
// handoff. Writes still require the mapped primary and every active replica.
func (r *rangeManager) replicaRemovalCount(goal BucketPolicy) int {
	s := r.server
	view := s.currentSystem.Load()
	need := s.requiredReplicas(goal, view.manifest.Membership)
	if goal.PlacementMode != "everywhere" || goal.Redundancy.Mode != "replication" || view.manifest.ReplicationProtocol < 2 {
		return need
	}
	mask, ok := s.placementGroups.Load().mask(goal.PlacementGroup, goal.PlacementMaskVersion)
	if !ok {
		return need
	}
	draining := 0
	for _, member := range view.manifest.Membership.Members {
		admitted := mask.NodeSelection == "all"
		for _, node := range mask.Nodes {
			if node.NodeID == member.ID.String() {
				admitted = true
			}
		}
		if member.ID == r.node {
			s.mu.RLock()
			leaving := s.cfg.Node.Draining
			s.mu.RUnlock()
			if admitted && leaving {
				draining++
			}
			continue
		}
		s.peerStatsMu.RLock()
		o := s.peerStats[member.ID]
		online := o != nil && o.online && o.snapshot != nil && o.connection.Capabilities&client.CapabilityReplicaTopology != 0
		leaving := online && o.snapshot.NodeState == 1
		s.peerStatsMu.RUnlock()
		// The membership leave will require this member even outside the PG.
		if !online {
			return need
		}
		if admitted && leaving {
			draining++
		}
	}
	if need-draining < 1 {
		return need
	}
	return need - draining
}
