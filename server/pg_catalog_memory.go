// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"reflect"
	"sync/atomic"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// A planner borrows one immutable catalog, including its retained telemetry
// owners. Publication retires only the publisher's reference; a slow planner
// cannot make its snapshot uncharged simply by surviving a newer tick.
type pgCatalogMemory struct {
	refs    atomic.Int64
	cleanup func()
}

func (c *pgRebuildCatalog) retain() bool {
	if c.memory == nil {
		return true
	} // caller-owned fixtures
	for {
		n := c.memory.refs.Load()
		if n == 0 {
			return false
		}
		if c.memory.refs.CompareAndSwap(n, n+1) {
			return true
		}
	}
}
func (c *pgRebuildCatalog) release() {
	if c != nil && c.memory != nil && c.memory.refs.Add(-1) == 0 {
		c.memory.cleanup()
	}
}
func (r *rangeManager) pinPGCatalog() (*pgRebuildCatalog, func()) {
	for {
		c := r.pgCatalog.Load()
		if c == nil {
			return nil, func() {}
		}
		if c.retain() {
			return c, c.release
		}
	}
}
func (r *rangeManager) replacePGCatalog(c *pgRebuildCatalog) {
	if old := r.pgCatalog.Swap(c); old != nil {
		old.release()
	}
}

func (r *rangeManager) preparePGCatalog(now time.Time) (*pgRebuildCatalog, map[capacityPolicyPool]bool, map[volume.ID]bool, error) {
	s := r.server
	ctx, closeScope, err := s.withNodeMemory(s.ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	var retained []func()
	success := false
	defer func() {
		if !success {
			for _, release := range retained {
				release()
			}
			closeScope()
		}
	}()
	// All owned maps/slices and borrow-release closures are paid before make.
	view := s.currentSystem.Load()
	descriptions, releaseDescriptions, err := s.metadataBucketSnapshots(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	defer releaseDescriptions()
	s.peerStatsMu.RLock()
	peers := len(s.peerStats)
	if err = s.metadataProjection(ctx, uint64(peers+1)*(uint64(reflect.TypeFor[client.StatsSnapshot]().Size())+256)+uint64(len(descriptions)+1)*(uint64(reflect.TypeFor[BucketDescription]().Size())*2+512)+512); err != nil {
		s.peerStatsMu.RUnlock()
		return nil, nil, nil, err
	}
	catalog := &pgRebuildCatalog{groups: make(map[string][]BucketDescription), captured: now, seen: make(map[client.ID]time.Time, peers+1), snapshots: make([]client.StatsSnapshot, 0, peers+1)}
	if view != nil {
		catalog.sequence = view.manifest.Sequence
	}
	retained = make([]func(), 0, peers)
	for _, p := range s.peerStats {
		if p.online && p.snapshot != nil && p.snapshot.BootID == p.connection.Boot && p.connection.Capabilities&client.CapabilityRangeHandoff != 0 {
			retained = append(retained, p.retainSnapshot())
			catalog.snapshots = append(catalog.snapshots, *p.snapshot)
			catalog.seen[p.snapshot.Node] = p.lastSeen
		}
	}
	s.peerStatsMu.RUnlock()
	local, err := s.collectStatsMetadata(ctx, client.StatsFilter{})
	if err != nil {
		return nil, nil, nil, err
	}
	catalog.snapshots = append(catalog.snapshots, local)
	catalog.seen[r.node] = now
	catalog.groups[""] = nil
	policyPools := make(map[capacityPolicyPool]bool)
	for _, d := range descriptions {
		if d.ID == systemBucket.String() || d.DeletionComplete {
			continue
		}
		// Every member must retire old copies, even outside the current PG.
		if d.State == BucketDeleting && len(d.ClonePeers) == 0 {
			catalog.reclaim = true
		}
		group := d.Policy.PlacementGroup
		if group != "" {
			members, _, err := s.pgMembers(d)
			if err != nil || !hasControlNode(members, r.node) {
				continue
			}
		}
		catalog.groups[group] = append(catalog.groups[group], d)
		policyPools[capacityPoolForPolicy(d.Policy)] = true
		if d.DesiredPolicy != nil {
			policyPools[capacityPoolForPolicy(*d.DesiredPolicy)] = true
		}
	}
	var volumes uint64
	for _, snapshot := range catalog.snapshots {
		volumes += uint64(len(snapshot.Volumes))
	}
	if err = s.metadataProjection(ctx, volumes*64+128); err != nil {
		return nil, nil, nil, err
	}
	knownVolumes := make(map[volume.ID]bool)
	for _, snapshot := range catalog.snapshots {
		for _, disk := range snapshot.Volumes {
			knownVolumes[volume.ID(disk.ID)] = true
		}
	}
	catalog.memory = &pgCatalogMemory{cleanup: func() {
		for _, release := range retained {
			release()
		}
		closeScope()
	}}
	catalog.memory.refs.Store(1)
	success = true
	return catalog, policyPools, knownVolumes, nil
}

// Keep the borrowed peer snapshots alive throughout a fresh destination read.
// This helper has no network wait and never manufactures offline measurements.
func (s *Server) retainPeerImages(ctx context.Context, onlyOnline bool) (map[client.ID]client.StatsSnapshot, func(), error) {
	s.peerStatsMu.RLock()
	defer s.peerStatsMu.RUnlock()
	n := len(s.peerStats)
	release, err := s.metadataScratch(ctx, uint64(n+1)*(uint64(reflect.TypeFor[client.StatsSnapshot]().Size())+256)+128)
	if err != nil {
		return nil, nil, err
	}
	images := make(map[client.ID]client.StatsSnapshot, n+1)
	owners := make([]func(), 0, n)
	for node, p := range s.peerStats {
		if p.snapshot != nil && (!onlyOnline || p.online) {
			owners = append(owners, p.retainSnapshot())
			images[node] = *p.snapshot
		}
	}
	return images, func() {
		for _, done := range owners {
			done()
		}
		release()
	}, nil
}
