// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"errors"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"testing"
)

func TestQuotaWholeBucketOwnershipClassification(t *testing.T) {
	node, disk, bucket := client.ID{1}, client.ID{2}, client.ID{3}
	entry := client.RangeEntry{OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: node, Volume: disk}}}
	stampFor := func(entries ...client.RangeEntry) quotaOwnershipStamp {
		t.Helper()
		p := client.MapPatch{Membership: 1, Generation: 1, Revision: 1, Bucket: bucket, ToEnd: true, Entries: entries, Addresses: []client.NodeAddress{{Node: node, Addresses: []string{"http://one:7419"}}, {Node: client.ID{9}, Addresses: []string{"http://other:7419"}}}}
		image, err := buildPlacement([]client.MapPatch{p})
		if err != nil {
			t.Fatal(err)
		}
		return quotaOwnershipStamp{node: volume.ID(node), volume: volume.ID(disk), placement: image, general: true}
	}
	check := func(label string, stamp quotaOwnershipStamp, own, known bool) {
		t.Helper()
		got, exact := stamp.OwnershipForEntireBucket(volume.ID(bucket))
		if got != own || exact != known {
			t.Fatal(label, got, exact, "want", own, known)
		}
	}
	check("pinned primary", stampFor(entry), true, true)
	next := entry
	next.Locations = []client.Location{{Node: client.ID{9}, Volume: disk}}
	check("remote", stampFor(next), false, true)
	next.Locations = []client.Location{{Node: node, Volume: client.ID{8}}}
	check("other volume", stampFor(next), false, true)
	next.Locations = []client.Location{{Node: node}}
	check("unbound imports", stampFor(next), false, false)
	next = entry
	next.State = 4
	check("lost", stampFor(next), false, true)
	next = entry
	next.Locations = []client.Location{{Node: client.ID{9}, Volume: client.ID{8}}, {Node: node, Volume: disk, Role: 1}}
	check("replica", stampFor(next), true, true)
	left, right, err := client.SplitRange(entry)
	if err != nil {
		t.Fatal(err)
	}
	check("all local split", stampFor(left, right), true, true)
	right.Locations = []client.Location{{Node: client.ID{9}, Volume: disk}}
	check("mixed split", stampFor(left, right), false, false)
}

func TestQuotaWholeBucketTransitionKeepsExistingAccounting(t *testing.T) {
	r, v, _, patch, _ := placementInventoryFixture(t)
	s := r.server
	s.cfg.Node.ID = r.node.String()
	s.controller = &clusterController{}
	if err := s.refreshQuotaOwnership(v); err != nil {
		t.Fatal(err)
	}
	bid, vid := volume.ID(patch.Bucket), v.Identity().VolumeID
	if storagePhysical(s.quotaUsage.Load().volumes[vid], bid) == 0 {
		t.Fatal("initial physical ownership missing")
	}
	publish := func(p client.MapPatch) {
		t.Helper()
		p.Addresses = append(p.Addresses, client.NodeAddress{Node: client.ID{9}, Addresses: []string{"http://other:7419"}})
		image, err := buildPlacement([]client.MapPatch{p})
		if err != nil {
			t.Fatal(err)
		}
		s.placement.Store(image)
	}
	for i, own := range []bool{false, true} {
		next := patch
		next.Revision = uint64(i + 2)
		next.Entries = append([]client.RangeEntry(nil), patch.Entries...)
		next.Entries[0].OwnerEpoch = uint64(i + 2)
		loc := next.Entries[0].Locations[0]
		if !own {
			loc.Node = client.ID{9}
		}
		next.Entries[0].Locations = []client.Location{loc}
		publish(next)
		before := v.IOStats()
		if err := s.refreshQuotaOwnership(v); err != nil {
			t.Fatal(err)
		}
		if after := v.IOStats(); testStorageReadOps(after) != testStorageReadOps(before) || after.WriteOps != before.WriteOps {
			t.Fatal("whole-bucket server transition scanned storage", before, after)
		}
		if got := storagePhysical(s.quotaUsage.Load().volumes[vid], bid) > 0; got != own {
			t.Fatal("quota observer retained obsolete ownership", got, own)
		}
	}
	// A mixed-owner change cannot silently launch a metadata census. Without
	// transfer coverage it fails closed; the existing transfer inventory then
	// supplies the exact child baseline before ownership can be updated.
	next := patch
	next.Revision = 4
	left, right, err := client.SplitRange(patch.Entries[0])
	if err != nil {
		t.Fatal(err)
	}
	left.OwnerEpoch = 4
	left.Locations = []client.Location{{Node: client.ID{9}, Volume: client.ID(vid)}}
	right.OwnerEpoch = 4
	next.Entries = []client.RangeEntry{left, right}
	publish(next)
	before := v.IOStats()
	if err := s.refreshQuotaOwnership(v); !errors.Is(err, volume.ErrRangeAccountingUnknown) {
		t.Fatal("unknown range did not fail closed", err)
	}
	if testStorageReadOps(v.IOStats()) != testStorageReadOps(before) {
		t.Fatal("unknown range launched a census")
	}
	token, err := v.ObserveAccountingRange(volume.AccountingRange{Bucket: bid, Start: volume.ObjectID(left.Start), PrefixBits: left.PrefixBits})
	if err != nil {
		t.Fatal(err)
	}
	defer v.ReleaseAccountingRange(token)
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	// This fixture's selected bucket has exactly this one object and no retry
	// records; the unrelated bucket's 2048 receipts must never be enumerated.
	record, err := h.AccountingForObject(volume.Key{Bucket: bid, Object: volume.ObjectID{1}})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	counts := volume.AccountingRangeTotals{Ordinary: record.Totals}
	if err = v.SeedAccountingRange(token, counts); err != nil {
		t.Fatal(err)
	}
	before = v.IOStats()
	if err = s.refreshQuotaOwnership(v); err != nil {
		t.Fatal(err)
	}
	if testStorageReadOps(v.IOStats()) != testStorageReadOps(before) || storagePhysical(s.quotaUsage.Load().volumes[vid], bid) != 0 {
		t.Fatal("seeded ownership recounted storage or retained obsolete bytes")
	}

}

func TestQuotaOwnershipPredicateIgnoresEpochLabelsAndSameOwnerSplits(t *testing.T) {
	node, disk, bucket := client.ID{1}, client.ID{2}, client.ID{3}
	entry := client.RangeEntry{OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: node, Volume: disk}}}
	patch := client.MapPatch{Membership: 1, Generation: 1, Revision: 1, Bucket: bucket, ToEnd: true, Entries: []client.RangeEntry{entry}, Addresses: []client.NodeAddress{{Node: node, Addresses: []string{"http://one:7419"}}}}
	stampFor := func(p client.MapPatch) quotaOwnershipStamp {
		t.Helper()
		image, err := buildPlacement([]client.MapPatch{p})
		if err != nil {
			t.Fatal(err)
		}
		return quotaOwnershipStamp{node: volume.ID(node), volume: volume.ID(disk), placement: image, view: &systemView{}, general: true}
	}
	assertDelta := func(before, after quotaOwnershipStamp, want bool) {
		t.Helper()
		ids, known := after.ChangedOwnershipBuckets(before)
		if !known || (len(ids) > 0) != want || len(ids) > 1 || len(ids) == 1 && ids[0] != volume.ID(bucket) {
			t.Fatal("wrong predicate delta", ids, known, want)
		}
	}
	before := stampFor(patch)
	next := patch
	next.Revision = 2
	left, right, err := client.SplitRange(entry)
	if err != nil {
		t.Fatal(err)
	}
	left.OwnerEpoch, left.PolicyVersion = 2, 3
	right.OwnerEpoch, right.PolicyVersion = 4, 5
	next.Entries = []client.RangeEntry{left, right}
	assertDelta(before, stampFor(next), false)
	// An unbound ordinary owner can also change labels without changing who
	// owns its records; imported records remain excluded in both images.
	entry.Locations = []client.Location{{Node: node}}
	patch.Entries = []client.RangeEntry{entry}
	before = stampFor(patch)
	changed := entry
	changed.OwnerEpoch, changed.PolicyVersion = 2, 3
	next.Entries = []client.RangeEntry{changed}
	after := stampFor(next)
	assertDelta(before, after, false)
	// Recovery cohorts really can change this predicate. Evaluate the same
	// ownership rule instead of blindly discarding the epoch comparison.
	origin := volumeRecoveryOrigin{Complete: true, Before: patch, After: entry, Volumes: []client.ID{{8}}}
	recovered := before
	recovered.view = &systemView{manifest: systemManifest{VolumeRecoveries: []volumeRecoveryOrigin{origin}}}
	assertDelta(before, recovered, true)
	after.view = recovered.view
	assertDelta(recovered, after, true) // old origin no longer matches epoch 2
}

func TestQuotaOwnershipUnboundEpochChangeDoesNotReadStorage(t *testing.T) {
	r, v, _, patch, _ := placementInventoryFixture(t)
	s := r.server
	s.cfg.Node.ID = r.node.String()
	s.controller = &clusterController{}
	patch.Entries[0].Locations = []client.Location{{Node: r.node}}
	image, err := buildPlacement([]client.MapPatch{patch})
	if err != nil {
		t.Fatal(err)
	}
	s.placement.Store(image)
	if err = s.refreshQuotaOwnership(v); err != nil {
		t.Fatal(err)
	}
	vid, bid := v.Identity().VolumeID, volume.ID(patch.Bucket)
	used := storagePhysical(s.quotaUsage.Load().volumes[vid], bid)
	if used == 0 {
		t.Fatal("initial unbound ownership missing")
	}
	left, right, err := client.SplitRange(patch.Entries[0])
	if err != nil {
		t.Fatal(err)
	}
	left.OwnerEpoch, left.PolicyVersion = 2, 2
	right.OwnerEpoch, right.PolicyVersion = 3, 3
	patch.Revision = 2
	patch.Entries = []client.RangeEntry{left, right}
	image, err = buildPlacement([]client.MapPatch{patch})
	if err != nil {
		t.Fatal(err)
	}
	s.placement.Store(image)
	before := v.IOStats()
	if err = s.refreshQuotaOwnership(v); err != nil {
		t.Fatal(err)
	}
	after := v.IOStats()
	if testStorageReadOps(after) != testStorageReadOps(before) || after.WriteOps != before.WriteOps {
		t.Fatal("unbound metadata change scanned storage", before, after)
	}
	if got := storagePhysical(s.quotaUsage.Load().volumes[vid], bid); got != used {
		t.Fatal("metadata change altered physical quota", used, got)
	}
}
