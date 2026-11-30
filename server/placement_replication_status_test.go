// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"testing"
)

func TestReplicationStatusPreparedOnPublicationAndReadWithoutScan(t *testing.T) {
	id := client.ID{1}
	primary := client.ID{2}
	replica := client.ID{3}
	entry := client.RangeEntry{OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: primary, Volume: client.ID{4}, Role: 0}, {Node: replica, Volume: client.ID{5}, Role: 1}}}
	left, right, err := client.SplitRange(entry)
	if err != nil {
		t.Fatal(err)
	}
	patch := client.MapPatch{Membership: 1, Generation: 1, Revision: 1, Bucket: id, ToEnd: true, Entries: []client.RangeEntry{left, right}, Addresses: []client.NodeAddress{{Node: primary, Addresses: []string{"http://primary:7419"}}, {Node: replica, Addresses: []string{"http://replica:7419"}}}}
	image, err := buildPlacement([]client.MapPatch{patch})
	if err != nil {
		t.Fatal(err)
	}
	p := DefaultBucketPolicy()
	p.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 3, ACK: "all"}
	view := &systemView{descriptions: []BucketDescription{{ID: id.String(), Policy: p}}}
	image.prepareReplicationStatus(view)
	s := &Server{}
	s.placement.Store(image)
	status := s.bucketReplicationStatus(id)
	if status == nil || status.RequiredCopies != 3 || status.MinimumCopies != 2 || status.Ranges != 2 || status.UnderreplicatedRanges != 2 || status.MissingCopies != 2 {
		t.Fatal("incorrect prepared counts", status)
	}
	// A query-time range scan now panics; neither packed rows nor even the
	// publication histogram is needed by the read path.
	image.data = nil
	image.counters = nil
	for i := 0; i < 100; i++ {
		if got := s.bucketReplicationStatus(id); got == nil || *got != *status {
			t.Fatal("read reconstructed or changed cached counts", got, status)
		}
	}
	if group := image.replicationGroups[p.PlacementGroup]; group.UnderreplicatedBuckets != 1 || group.MissingCopies != 2 {
		t.Fatal(group)
	}
}

func TestBucketGroupCountsAdvanceOnMetadataPublication(t *testing.T) {
	s := testServer(t)
	b, _ := createProtocolBucket(t, s, "counter-fixture")
	group := b.Describe().Policy.PlacementGroup
	before := s.cachedBucketGroupCount(group)
	d := b.Describe()
	goal := d.Policy
	goal.Version++
	d.DesiredPolicy = &goal
	if _, err := s.buckets.Save(d, d.Revision); err != nil {
		t.Fatal(err)
	}
	after := s.cachedBucketGroupCount(group)
	if after.Buckets != before.Buckets || after.Pending != before.Pending+1 {
		t.Fatal(before, after)
	}
	d = b.Describe()
	d.Policy = *d.DesiredPolicy
	d.DesiredPolicy = nil
	if _, err := s.buckets.Save(d, d.Revision); err != nil {
		t.Fatal(err)
	}
	if got := s.cachedBucketGroupCount(group); got != before {
		t.Fatal("completed policy did not decrement prepared counter", got, before)
	}
}

func TestFailStateCountsFollowPublicationWithoutQueryScan(t *testing.T) {
	id, node := client.ID{1}, client.ID{2}
	p := DefaultBucketPolicy()
	view := &systemView{descriptions: []BucketDescription{{ID: id.String(), Policy: p}}}
	s := &Server{}
	for _, state := range []uint8{0, 4, 5, 0} {
		patch := client.MapPatch{Membership: 1, Generation: 1, Revision: 1, Bucket: id, ToEnd: true,
			Entries:   []client.RangeEntry{{PolicyVersion: 1, OwnerEpoch: 1, State: state, Locations: []client.Location{{Node: node, Volume: client.ID{3}}}}},
			Addresses: []client.NodeAddress{{Node: node, Addresses: []string{"http://node:7419"}}}}
		image, err := buildPlacement([]client.MapPatch{patch})
		if err != nil {
			t.Fatal(err)
		}
		image.prepareReplicationStatus(view)
		s.placement.Store(image)
		image.data, image.counters = nil, nil
		want := uint64(0)
		if state == 4 || state == 5 {
			want = 1
		}
		status := s.bucketReplicationStatus(id)
		if status == nil || status.FailedRanges != want || image.failedRanges != want || image.replicationGroups[p.PlacementGroup].FailedRanges != want {
			t.Fatalf("state=%d bucket=%+v global=%d group=%+v", state, status, image.failedRanges, image.replicationGroups[p.PlacementGroup])
		}
	}
}

func TestPlacementAdmissionCountsDistinctSelectedNodes(t *testing.T) {
	first, second := client.ID{1}, client.ID{2}
	s := &Server{admissionMembers: &client.Membership{Members: []client.Member{{ID: first}, {ID: second}}}}
	storage := storagePolicy(DefaultBucketPolicy())
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 3, ACK: "all"}
	for _, tc := range []struct {
		name  string
		nodes []PlacementNode
		ok    bool
	}{
		{"one-node-many-volumes", []PlacementNode{{NodeID: first.String(), Mode: VolumesWhitelist, Volumes: []string{client.ID{3}.String(), client.ID{4}.String()}}}, false},
		{"two-nodes", []PlacementNode{{NodeID: first.String(), Mode: VolumesAll}, {NodeID: second.String(), Mode: VolumesAll}}, true},
		{"empty-whitelist", []PlacementNode{{NodeID: first.String(), Mode: VolumesAll}, {NodeID: second.String(), Mode: VolumesWhitelist}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := s.admitPlacementReplication(PlacementMask{Storage: &storage, NodeSelection: "list", Nodes: tc.nodes})
			if (err == nil) != tc.ok {
				t.Fatal(err)
			}
		})
	}
}
