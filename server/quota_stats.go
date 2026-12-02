// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"reflect"
)

// Existing heartbeat BucketStats carry maintained counters, not an additional
// dashboard poll or a scan of every object's index. No node/config lock is
// required: images are atomically published and immutable; traffic reads use
// bucketMu plus atomic counters. Never acquire a Volume lock on this path.
func (s *Server) collectQuotaStats(snap *client.StatsSnapshot, filter client.StatsFilter) {
	_ = s.collectQuotaStatsMetadata(nil, snap, filter)
}
func (s *Server) collectQuotaStatsMetadata(ctx context.Context, snap *client.StatsSnapshot, filter client.StatsFilter) error {
	// Cold usage is unknown, never an empty bucket or spendable allowance.
	if s.storageWarming.Load() {
		return nil
	}
	image := s.quotaUsage.Load()
	view := s.currentSystem.Load()
	policies := s.quotaPolicies.Load()
	if policies == nil {
		return nil
	}
	if image == nil {
		image = &quotaUsageImage{}
	}
	var count uint64
	for _, values := range image.volumes {
		count += uint64(len(values))
	}
	reservedCount := 0
	if view != nil {
		reservedCount = len(view.manifest.QuotaReserves)
	}
	mapRelease, err := s.metadataScratch(ctx, count*160+uint64(reservedCount)*96+256)
	if err != nil {
		return err
	}
	defer mapRelease()
	capacity := len(snap.Buckets) + len(policies.descriptions)
	if cap(snap.Buckets) < capacity {
		if err := s.metadataProjection(ctx, uint64(capacity)*uint64(reflect.TypeFor[client.BucketStats]().Size())+128); err != nil {
			return err
		}
		next := make([]client.BucketStats, len(snap.Buckets), capacity)
		copy(next, snap.Buckets)
		snap.Buckets = next
	}
	usage := make(map[volume.ID]volume.BucketStorage)
	for _, values := range image.volumes {
		for _, v := range values {
			u := usage[v.Bucket]
			u.Logical = addCapacity(u.Logical, v.Logical)
			u.Physical = addCapacity(u.Physical, v.Physical)
			u.Objects = addCapacity(u.Objects, v.Objects)
			usage[v.Bucket] = u
		}
	}
	reserved := make(map[client.ID]uint64)
	if view != nil {
		for _, r := range view.manifest.QuotaReserves {
			if r.Node == s.quotaNode {
				remaining := subtractCapacity(r.Backing, storagePhysical(image.all[volume.ID(r.Volume)], volume.ID(r.Bucket)))
				reserved[r.Bucket] = addCapacity(reserved[r.Bucket], remaining)
			}
		}
	}
	for _, d := range policies.descriptions {
		id, _ := bucketID(d.ID)
		if d.DeletionComplete || d.ID == systemBucket.String() || !matches(filter.Buckets, client.ID(id)) {
			continue
		}
		p := d.Policy
		u := usage[id]
		accounting := uint8(0)
		if p.Limits.Accounting == "physical" {
			accounting = 1
		}
		var traffic client.IOStats
		s.bucketMu.RLock()
		if b := s.bucketsByID[id]; b != nil {
			traffic = b.ioSnapshot()
		}
		s.bucketMu.RUnlock()
		snap.Buckets = append(snap.Buckets, client.BucketStats{ID: client.ID(id), IO: traffic, Accounting: accounting, Strategy: uint8(bucketClass(p)), LogicalBytes: u.Logical, AttributedPhysical: u.Physical, ObjectCount: u.Objects, Guaranteed: p.Limits.Guaranteed, Absolute: p.Limits.Absolute, AbsoluteUnlimited: p.Limits.Unlimited, GuaranteedReservedPhysical: reserved[client.ID(id)]})
	}
	return nil
}

// A missing/stale member image is unknown, never a fabricated zero. These are
// advisory diagnostics; READY and mutation admission always use local proofs.
func (s *Server) addQuotaDiagnostics(entry *bucketListEntry) {
	s.withLatestStats(func(local *client.StatsSnapshot) { s.addQuotaDiagnosticsFrom(entry, local) })
}
func (s *Server) addQuotaDiagnosticsFrom(entry *bucketListEntry, local *client.StatsSnapshot) {
	p := entry.Policy
	if p.Limits.Guaranteed == 0 {
		return
	}
	view := s.currentSystem.Load()
	if view == nil || local == nil {
		return
	}
	s.peerStatsMu.RLock()
	defer s.peerStatsMu.RUnlock()
	var logical, reserved uint64
	for _, m := range view.manifest.Membership.Members {
		var image *client.StatsSnapshot
		if m.ID == local.Node {
			image = local
		}
		if peer := s.peerStats[m.ID]; peer != nil && peer.snapshot != nil {
			image = peer.snapshot
		}
		if image == nil || image.MembershipEpoch != view.manifest.Membership.Epoch {
			return
		}
		found := false
		for _, b := range image.Buckets {
			if b.ID.String() != entry.ID {
				continue
			}
			if b.Guaranteed != p.Limits.Guaranteed || b.Absolute != p.Limits.Absolute || b.AbsoluteUnlimited != p.Limits.Unlimited {
				return
			}
			logical = addCapacity(logical, b.LogicalBytes)
			reserved = addCapacity(reserved, b.GuaranteedReservedPhysical)
			found = true
			break
		}
		if !found {
			return
		}
	}
	shortfall := uint64(0)
	if p.Limits.Accounting == "logical" {
		shortfall = subtractCapacity(unusedGuarantee(p, logical), reserved)
	}
	entry.GuaranteedRemainingPhysical = &reserved
	entry.GuaranteeEstimateShortfall = &shortfall
}
