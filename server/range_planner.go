// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"reflect"
	"sort"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type rangeDestination struct {
	node           client.ID
	boot           client.ID
	volume         client.VolumeStats
	capacity, free uint64
	observed       time.Time
}

func (s *Server) drainPending() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.cfg.Node.Draining && !s.cfg.Node.DrainComplete {
		return true
	}
	for _, v := range s.volumes {
		if v.config.State == "draining" && !v.config.System {
			return true
		}
	}
	return false
}

func (r *rangeManager) start() {
	r.resumePublishedGeneration()
	r.startPGWorkers()
}

func (r *rangeManager) destinations(d BucketDescription, fresh ...bool) ([]rangeDestination, map[client.ID]uint64) {
	return r.eligibleDestinations(d, r.server.placementGroups.Load(), fresh...)
}
func (r *rangeManager) eligibleDestinations(d BucketDescription, groups *placementGroupImage, fresh ...bool) ([]rangeDestination, map[client.ID]uint64) {
	s := r.server
	var snapshots []client.StatsSnapshot
	seen := map[client.ID]time.Time{}
	catalog, releaseCatalog := r.pinPGCatalog()
	defer releaseCatalog()
	if catalog != nil && len(fresh) == 0 && time.Since(catalog.captured) < 1500*time.Millisecond {
		snapshots = catalog.snapshots
		seen = catalog.seen
	} else {
		statsCtx, cleanupStats, err := s.withNodeMemory(s.ctx)
		if err != nil {
			return nil, nil
		}
		defer cleanupStats()
		local, err := s.collectStatsMetadata(statsCtx, client.StatsFilter{})
		if err != nil {
			return nil, nil
		}
		s.peerStatsMu.RLock()
		// Fresh images are borrowed only during scalar projection/sorting;
		// no network or native payload operation occurs under this read pin.
		defer s.peerStatsMu.RUnlock()
		if err := s.metadataProjection(statsCtx, uint64(len(s.peerStats)+1)*(uint64(reflect.TypeFor[client.StatsSnapshot]().Size())+128)); err != nil {
			return nil, nil
		}
		snapshots = make([]client.StatsSnapshot, 1, len(s.peerStats)+1)
		snapshots[0] = local
		seen[local.Node] = time.Now()
		for _, observation := range s.peerStats {
			if observation.online && observation.snapshot != nil && observation.snapshot.BootID == observation.connection.Boot && observation.connection.Capabilities&client.CapabilityRangeHandoff != 0 {
				snapshots = append(snapshots, *observation.snapshot)
				seen[observation.snapshot.Node] = observation.lastSeen
			}
		}
	}
	view := s.currentSystem.Load()
	if view == nil {
		return nil, nil
	}
	members := membershipIDs(view.manifest.Membership)

	var out []rangeDestination
	capacity := make(map[client.ID]uint64)
	for _, snapshot := range snapshots {
		if !hasControlNode(members, snapshot.Node) || snapshot.NodeState != 0 {
			continue
		}
		for _, v := range snapshot.Volumes {
			if recoveredVolume(view, v.ID) {
				continue
			}
			if v.State != 1 || !bucketClass(d.Policy).Allows(volume.Class(v.Class)) || !groups.allowsVersion(d.Policy.PlacementGroup, d.Policy.PlacementMaskVersion, snapshot.Node.String(), v.ID.String()) {
				continue
			}
			if d.Policy.PlacementGroup == "" && groups.allows(systemPlacementGroup.String(), snapshot.Node.String(), v.ID.String()) {
				continue
			}
			capacity[snapshot.Node] = addCapacity(capacity[snapshot.Node], v.CapacityPhysical)
			own := uint64(0)
			for _, reserve := range view.manifest.QuotaReserves {
				if reserve.Bucket.String() == d.ID && reserve.Node == snapshot.Node && reserve.Volume == v.ID {
					own = addCapacity(own, reserve.Backing)
				}
			}
			out = append(out, rangeDestination{node: snapshot.Node, boot: snapshot.BootID, volume: v, capacity: v.CapacityPhysical, free: addCapacity(v.AdmissionFreePhysical, min(own, v.GuaranteedRemainingPhysical)), observed: seen[snapshot.Node]})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.volume.Class != b.volume.Class {
			return a.volume.Class < b.volume.Class
		}
		if a.free != b.free {
			return a.free > b.free
		}
		if a.node != b.node {
			return bytes.Compare(a.node[:], b.node[:]) < 0
		}
		return bytes.Compare(a.volume.ID[:], b.volume.ID[:]) < 0
	})
	return out, capacity
}

func newVolumeID(raw string) volume.ID { id, _ := bucketID(raw); return id }
