// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"testing"
)

// All planning strategies must consume the same maintained occupancy. A stale
// quota projection cannot override current range facts or start a private rate
// history; no strategy may compensate by enumerating native object records.
func TestPlacementStrategiesShareMaintainedRangeAccounting(t *testing.T) {
	r, v, _, p, d := placementInventoryFixture(t)
	vid := v.Identity().VolumeID
	// This deliberately differs from the authoritative volume. Before unifying
	// the cost paths, policy/periodic placement trusted this separate snapshot.
	r.server.quotaUsage.Store(&quotaUsageImage{volumes: map[volume.ID][]volume.BucketStorage{vid: {{Bucket: volume.ID(p.Bucket), Physical: 1 << 30, Logical: 1 << 30, Objects: 1 << 20}}}})
	before := v.IOStats()
	scope := volume.AccountingRange{Bucket: volume.ID(p.Bucket)}
	expected, logical, records, err := planningRangeEstimate(v, scope)
	if err != nil || expected == 0 || records == 0 {
		t.Fatal(expected, logical, records, err)
	}
	weights := r.placementWeights(r.server.placement.Load(), map[client.ID]BucketDescription{p.Bucket: d})
	for i := 0; i < 16; i++ {
		physical, l, count, err := r.placementCostTotals(p, p.Entries[0])
		if err != nil || physical != expected || l != logical || count != records {
			t.Fatal("policy did not use exact volume accounting", physical, l, count, err)
		}
		measured, ok := r.measuredPlacement(placementShape{bucket: p.Bucket}, p.Entries[0], d, weights)
		if !ok || measured.cost != expected || measured.retained[vid] != expected {
			t.Fatal("periodic placement used another occupancy source", measured, ok)
		}
		estimate, closeEstimate := r.rangeCosts(p)
		cost, n, err := estimate(p.Entries[0], nil)
		closeEstimate()
		policyCost, policyN, policyErr := r.policyPlacementCost(p, p.Entries[0], client.ID{}, volume.ID{}, volume.Raw)
		if err != nil || policyErr != nil || cost != policyCost || n != policyN {
			t.Fatal("pressure and policy costs diverged", cost, n, err, policyCost, policyN, policyErr)
		}
	}
	after := v.IOStats()
	if testStorageReadOps(after) != testStorageReadOps(before) || after.WriteOps != before.WriteOps || after.SyncOps != before.SyncOps {
		t.Fatal("planning touched storage", before, after)
	}
}
