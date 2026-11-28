// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"testing"
)

func TestQuotaOwnershipRangeChangesAreExactAndCoalesced(t *testing.T) {
	node, disk, bucket := client.ID{1}, client.ID{2}, client.ID{3}
	root := client.RangeEntry{OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: node, Volume: disk}}}
	build := func(rows ...client.RangeEntry) quotaOwnershipStamp {
		t.Helper()
		image, err := buildPlacement([]client.MapPatch{{Membership: 1, Generation: 1, Revision: 1, Bucket: bucket, ToEnd: true, Entries: rows, Addresses: []client.NodeAddress{{Node: node, Addresses: []string{"http://one:7419"}}, {Node: client.ID{9}, Addresses: []string{"http://other:7419"}}}}})
		if err != nil {
			t.Fatal(err)
		}
		return quotaOwnershipStamp{node: volume.ID(node), volume: volume.ID(disk), placement: image, general: true}
	}
	before := build(root)
	left, right, err := client.SplitRange(root)
	if err != nil {
		t.Fatal(err)
	}
	if changes, known := build(left, right).ChangedOwnershipRanges(before); !known || len(changes) != 0 {
		t.Fatal("split changed ownership", changes, known)
	}
	right.Locations = []client.Location{{Node: client.ID{9}, Volume: disk}}
	after := build(left, right)
	changes, known := after.ChangedOwnershipRanges(before)
	if !known || len(changes) != 1 || changes[0].Range.Start != volume.ObjectID(right.Start) || changes[0].Range.PrefixBits != 1 || !changes[0].BeforeOrdinary || !changes[0].BeforeImported || changes[0].AfterOrdinary || changes[0].AfterImported {
		t.Fatal(changes, known)
	}
	// Both finer pieces leave together: the parent's seeded aggregate suffices.
	rl, rr, err := client.SplitRange(right)
	if err != nil {
		t.Fatal(err)
	}
	changes, known = build(left, rl, rr).ChangedOwnershipRanges(before)
	if !known || len(changes) != 1 || changes[0].Range.PrefixBits != 1 {
		t.Fatal("did not merge siblings", changes, known)
	}
	// Reverse promotion returns the identical range with inverse predicates.
	inverse, known := before.ChangedOwnershipRanges(after)
	if !known || len(inverse) != 1 || inverse[0].BeforeOrdinary || !inverse[0].AfterOrdinary || inverse[0].Range != changes[0].Range {
		t.Fatal(inverse, known)
	}
	if ordinary, imported, known := after.OwnershipForRange(changes[0].Range); !known || ordinary || imported {
		t.Fatal(ordinary, imported, known)
	}
	if _, _, known := after.OwnershipForRange(volume.AccountingRange{Bucket: volume.ID(bucket)}); known {
		t.Fatal("mixed root reported uniform")
	}
	if len(after.AccountingRanges()) != 2 {
		t.Fatal(after.AccountingRanges())
	}
}

func TestQuotaOwnershipRangeChangesDistinguishImportAndRecovery(t *testing.T) {
	node, disk, bucket := client.ID{1}, client.ID{2}, client.ID{3}
	entry := client.RangeEntry{OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: node}}}
	image, err := buildPlacement([]client.MapPatch{{Membership: 1, Generation: 1, Revision: 1, Bucket: bucket, ToEnd: true, Entries: []client.RangeEntry{entry}, Addresses: []client.NodeAddress{{Node: node, Addresses: []string{"http://one:7419"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	before := quotaOwnershipStamp{node: volume.ID(node), volume: volume.ID(disk), placement: image, general: true, view: &systemView{}}
	after := before
	// Rescued-origin metadata can remove ordinary authority while imports
	// remain excluded. Pointer identity alone cannot identify this delta.
	after.view = &systemView{manifest: systemManifest{VolumeRecoveries: []volumeRecoveryOrigin{{Complete: true, Before: client.MapPatch{Bucket: bucket}, After: entry, Volumes: []client.ID{{8}}}}}}
	changes, known := after.ChangedOwnershipRanges(before)
	if !known || len(changes) != 1 || !changes[0].BeforeOrdinary || changes[0].AfterOrdinary || changes[0].BeforeImported || changes[0].AfterImported {
		t.Fatal(changes, known)
	}
	after.general = false
	if _, known = after.ChangedOwnershipRanges(before); known {
		t.Fatal("changed admission class accepted as immutable delta")
	}
}

func TestQuotaOwnershipRangePartitionKeepsActiveTransferScopes(t *testing.T) {
	r := volume.AccountingRange{Bucket: volume.ID{1}, Start: volume.ObjectID{0x80}, PrefixBits: 1}
	stamp := quotaOwnershipStamp{activity: &rangeActivity{Accounting: []volume.AccountingRange{r, r}}}
	got := stamp.AccountingRanges()
	if len(got) != 1 || got[0] != r {
		t.Fatal("lost or duplicated active transfer scope", got)
	}
}
