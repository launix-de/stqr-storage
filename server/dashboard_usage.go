// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Dashboard gauges use the already maintained counters, never payload/index
// scans or per-bucket peer RPCs. One page shares one immutable telemetry image.
// Missing/stale owners remain unknown; they are not zero bytes of usage.
type dashboardBucketUsage struct {
	controller     bool
	placement      *placementImage
	values         map[client.ID]map[client.ID]client.BucketStats
	local          client.ID
	system         volume.Stats
	localLogical   map[client.ID]uint64
	localAmbiguous bool
	ownerVolumes   map[client.ID]map[client.ID]bool
}

func (s *Server) dashboardBucketUsage() dashboardBucketUsage {
	view, _ := s.dashboardBucketUsageMetadata(nil)
	return view
}
func (s *Server) dashboardBucketUsageMetadata(ctx context.Context) (dashboardBucketUsage, error) {
	local, err := s.collectStatsMetadata(ctx, client.StatsFilter{})
	if err != nil {
		return dashboardBucketUsage{}, err
	}
	if err = s.metadataProjection(ctx, 512); err != nil {
		return dashboardBucketUsage{}, err
	}
	image := dashboardBucketUsage{controller: s.controller != nil, placement: s.placement.Load(), values: make(map[client.ID]map[client.ID]client.BucketStats), local: local.Node, system: s.system.Stats()}
	image.ownerVolumes = make(map[client.ID]map[client.ID]bool)
	image.localLogical = make(map[client.ID]uint64)
	s.mu.RLock()
	count := 0
	for _, v := range s.volumes {
		if v.store != s.system {
			count++
		}
	}
	s.mu.RUnlock()
	image.localAmbiguous = count > 1
	var list []BucketDescription
	if ctx == nil {
		list = s.bucketSnapshots()
	} else {
		var release func()
		list, release, err = s.metadataBucketSnapshots(ctx)
		if err != nil {
			return dashboardBucketUsage{}, err
		}
		defer release()
	}
	if err = s.metadataProjection(ctx, uint64(len(list))*96+128); err != nil {
		return dashboardBucketUsage{}, err
	}
	for _, b := range list {
		bucket, err := s.Bucket(mustBucketID(b.ID))
		if err != nil {
			continue
		}
		if n, err := bucket.observedCOWLogicalUsage(); err == nil {
			image.localLogical[client.ID(bucket.ID())] = n
		}
	}
	add := func(snapshot client.StatsSnapshot) error {
		if snapshot.MembershipEpoch != local.MembershipEpoch || snapshot.Generation != local.Generation || snapshot.MapRevision != local.MapRevision {
			return nil
		}
		if err := s.metadataProjection(ctx, uint64(len(snapshot.Buckets))*768+uint64(len(snapshot.Volumes))*96+256); err != nil {
			return err
		}
		entries := make(map[client.ID]client.BucketStats, len(snapshot.Buckets))
		for _, b := range snapshot.Buckets {
			entries[b.ID] = b
		}
		volumes := make(map[client.ID]bool, len(snapshot.Volumes))
		for _, v := range snapshot.Volumes {
			volumes[v.ID] = true
		}
		image.ownerVolumes[snapshot.Node] = volumes
		image.values[snapshot.Node] = entries
		return nil
	}
	// Legacy telemetry represents unavailable local quota accounting as zero
	// counters. Do not promote those placeholders to known dashboard usage.
	usage := s.quotaUsage.Load()
	localKnown := usage != nil
	if localKnown {
		system := s.system.Identity().VolumeID
		for _, v := range local.Volumes {
			id := volume.ID(v.ID)
			if id == system {
				continue
			}
			if _, ok := usage.volumes[id]; !ok {
				localKnown = false
				break
			}
		}
	}
	if localKnown {
		if err := add(local); err != nil {
			return dashboardBucketUsage{}, err
		}
	}
	s.peerStatsMu.RLock()
	for _, peer := range s.peerStats {
		if peer.online && peer.snapshot != nil && peer.connection != nil &&
			peer.snapshot.Node == peer.connection.Node && peer.snapshot.BootID == peer.connection.Boot &&
			time.Since(peer.lastSeen) < 10*time.Second {
			if err := add(*peer.snapshot); err != nil {
				s.peerStatsMu.RUnlock()
				return dashboardBucketUsage{}, err
			}
		}
	}
	s.peerStatsMu.RUnlock()
	return image, nil
}

func (image dashboardBucketUsage) used(d BucketDescription) (uint64, error) {
	id, err := bucketID(d.ID)
	if err != nil {
		return 0, err
	}
	if id == systemBucket {
		if d.Policy.Limits.Accounting == "physical" {
			return image.system.AllocatedPhysical, nil
		}
		return image.system.LogicalBytes, nil
	}
	if len(d.ClonePeers) > 0 && d.Policy.Limits.Accounting == "logical" {
		return 0, errors.New("Belegung des COW-Verbunds noch nicht als Statistik verfügbar")
	}
	owners := map[client.ID]bool{image.local: true}
	unbound := !image.controller && image.localAmbiguous
	if image.controller {
		owners = map[client.ID]bool{}
		replicated := false
		if image.placement == nil {
			return 0, errors.New("Placement-Statistik noch nicht verfügbar")
		}
		entries := image.placement.bucketEntries(client.ID(id))
		if len(entries) == 0 {
			return 0, errors.New("Placement-Statistik des Buckets noch nicht verfügbar")
		}
		for _, entry := range entries {
			if entry.State != 0 || entry.Runtime != (client.ID{}) {
				return 0, errors.New("Belegung während des Placement-Wechsels noch nicht verfügbar")
			}
			primaries := 0
			for _, location := range entry.Locations {
				counted := location.Role == 0 || d.Policy.Limits.Accounting == "physical" && location.Role == 1
				if counted && location.Volume != (client.ID{}) && image.ownerVolumes != nil && !image.ownerVolumes[location.Node][location.Volume] {
					return 0, errors.New("Statistik eines zuständigen Volumes nicht verfügbar")
				}
				if location.Role == 0 {
					unbound = unbound || location.Volume == (client.ID{})
					primaries++
					owners[location.Node] = true
				}
				if location.Role == 1 {
					replicated = true
					if d.Policy.Limits.Accounting == "physical" {
						owners[location.Node] = true
					}
				}
			}
			if primaries != 1 {
				return 0, errors.New("Primäre Placement-Statistik nicht verfügbar")
			}
		}
		// Per-node logical counters contain every owned replica. A node which is a
		// primary for one range and replica for another cannot be deduplicated by
		// adding whole-bucket counters. Do not silently overstate logical usage.
		if replicated && d.Policy.Limits.Accounting == "logical" && len(owners) > 1 {
			return 0, errors.New("Logische Belegung benötigt getrennte Range-Statistiken")
		}
	}
	if unbound && d.Policy.Limits.Accounting == "logical" {
		if len(owners) == 1 && owners[image.local] {
			if n, known := image.localLogical[client.ID(id)]; known {
				return n, nil
			}
		}
		// Exact maintained zero on every owner is also a deduplicated zero:
		// repeated zero-length records cannot hide positive logical bytes.
		allZero := true
		for node := range owners {
			value, known := image.values[node][client.ID(id)]
			if !known || value.LogicalBytes != 0 {
				allZero = false
				break
			}
		}
		if allZero {
			return 0, nil
		}
		return 0, errors.New("Logische Belegung ungepinnter Kopien noch nicht verfügbar")
	}
	var total uint64
	for node := range owners {
		values, ok := image.values[node]
		if !ok {
			return 0, errors.New("Belegung einer zuständigen Node nicht verfügbar")
		}
		value, ok := values[client.ID(id)]
		if !ok {
			return 0, errors.New("Bucket-Statistik einer zuständigen Node fehlt")
		}
		if d.Policy.Limits.Accounting == "physical" {
			total = addCapacity(total, value.AttributedPhysical)
		} else {
			total = addCapacity(total, value.LogicalBytes)
		}
	}
	return total, nil
}

func (image dashboardBucketUsage) annotate(entry *bucketListEntry) {
	used, err := image.used(entry.BucketDescription)
	if err != nil {
		entry.UsageError = err.Error()
	} else {
		entry.UsedBytes = &used
	}
	physical := entry.BucketDescription
	physical.Policy.Limits.Accounting = "physical"
	if occupied, err := image.used(physical); err == nil {
		entry.OccupiedPhysicalBytes = &occupied
	}
}
