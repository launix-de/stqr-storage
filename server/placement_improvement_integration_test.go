// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestPlacementImproveTelemetryBound(t *testing.T) {
	s := &Server{}
	r := &rangeManager{server: s, node: client.ID{1}}
	s.scopes = r
	bucket, disk := client.ID{2}, client.ID{3}
	entries := make([]client.RangeEntry, 8192)
	for i := range entries {
		entry := &entries[i]
		binary.BigEndian.PutUint16(entry.Start[:2], uint16(i<<3))
		entry.PrefixBits, entry.OwnerEpoch, entry.PolicyVersion = 13, 1, 1
		entry.Locations = []client.Location{{Node: r.node, Volume: disk}}
		meter := &rangeMetric{}
		meter.read.Store(1)
		meter.active.Store(time.Now().UnixNano())
		r.metrics.Store(rangeMetricKey{bucket, entry.Start, 13}, meter)
		r.activeMetrics.Store(rangeMetricKey{bucket, entry.Start, 13}, meter)
	}
	image, err := buildPlacement([]client.MapPatch{{Membership: 1, Generation: 1, Revision: 1, Bucket: bucket, ToEnd: true, Entries: entries, Addresses: []client.NodeAddress{{Node: r.node, Addresses: []string{"http://node:7419"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	s.placement.Store(image)
	snapshot := client.StatsSnapshot{Schema: 1, Node: r.node, BootID: client.ID{4}, Sequence: 1}
	r.collectRangeTelemetry(&snapshot)
	if len(snapshot.Ranges) != maxRangeTelemetry {
		t.Fatal("unbounded telemetry", len(snapshot.Ranges))
	}
	if _, err := client.DecodeStats(client.EncodeStats(snapshot)); err != nil {
		t.Fatal("invalid bounded snapshot", err)
	}
	count := 0
	r.metrics.Range(func(_, _ any) bool { count++; return true })
	if count != len(entries) {
		t.Fatal("sampling discarded local optimization counters", count)
	}
}

func TestPlacementImproveRangeTraffic(t *testing.T) {
	node := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false)
	s := node.node
	store := addReplicaDataVolume(t, s, "data", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, s, "range-traffic")
	before, _ := s.routingPatch(b.ID(), volume.ObjectID{})
	plan, err := planRangeMove(before, before.Entries[0], s.scopes.node, store.Identity().VolumeID, uint8(volume.HDD), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.scopes.move(context.Background(), plan); err != nil {
		t.Fatal(err)
	}
	p := userPrincipal(t, s)
	ctx := context.Background()
	object := volume.ObjectID{3}
	if _, err := b.Put(ctx, p, object, make([]byte, 128), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.GetRange(ctx, p, object, 0, 64); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Append(ctx, p, object, make([]byte, 8), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if _, _, err := b.copyToChecked(ctx, p, object, 0, 136, &out, nil); err != nil {
		t.Fatal(err)
	}
	stats := s.CollectStats(client.StatsFilter{IncludeRanges: true})
	if _, err := client.DecodeStats(client.EncodeStats(stats)); err != nil {
		t.Fatal("invalid wire telemetry", err)
	}
	found := false
	for _, row := range stats.Ranges {
		if row.Bucket == client.ID(b.ID()) {
			found = true
			if row.IO.LogicalReadBytes != 200 || row.IO.LogicalWriteBytes != 136 {
				t.Fatal("range payload counters", row.IO)
			}
		}
	}
	if !found {
		t.Fatal("range telemetry was not published")
	}
}

func TestPlacementImproveUnboundTelemetryEncoding(t *testing.T) {
	node := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false)
	s := node.node
	addTestVolume(t, s, "data", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, s, "cohort-telemetry")
	object := volume.ObjectID{1}
	if _, err := b.Put(context.Background(), userPrincipal(t, s), object, []byte("actual traffic"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	key, ok := s.placement.Load().metricKey(client.ID(b.ID()), client.ObjectID(object))
	if !ok {
		t.Fatal("missing cohort map")
	}
	value, ok := s.scopes.metrics.Load(key)
	if !ok || value.(*rangeMetric).write.Load() != 14 {
		t.Fatal("cohort traffic was not retained for local optimization")
	}
	stats := s.CollectStats(client.StatsFilter{IncludeRanges: true})
	if _, err := client.DecodeStats(client.EncodeStats(stats)); err != nil {
		t.Fatal("cohort telemetry breaks existing peers", err)
	}
}

func TestDaemonPlacementImprovement(t *testing.T) {
	source, peer := startAutomaticDaemonPair(t, false)
	hot := addReplicaDataVolume(t, source.node, "hot", "hdd", 16<<20)
	cold := addReplicaDataVolume(t, source.node, "cold", "hdd", 16<<20)
	addTestVolume(t, peer.node, "not-in-pg", "ssd", 32<<20)
	s := source.node
	storage := storagePolicy(DefaultBucketPolicy())
	group, foreign := volume.ID(client.NewRequestID()), volume.ID(client.NewRequestID())
	centralPGRequest(t, s, group, 0, PlacementMask{Storage: &storage, Nodes: []PlacementNode{{NodeID: s.cfg.Node.ID, Mode: VolumesWhitelist, Volumes: []string{hot.Identity().VolumeID.String(), cold.Identity().VolumeID.String()}}}})
	centralPGRequest(t, s, foreign, 0, PlacementMask{Storage: &storage, Nodes: []PlacementNode{{NodeID: s.cfg.Node.ID, Mode: VolumesWhitelist, Volumes: []string{hot.Identity().VolumeID.String()}}}})
	b := replicaTestBucket(t, s, group, "pressure-relief")
	fixed := replicaTestBucket(t, s, foreign, "fixed-other-pg")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pin := func(bucket *Bucket) {
		t.Helper()
		before, _ := s.routingPatch(bucket.ID(), volume.ObjectID{})
		plan, err := planRangeMove(before, before.Entries[0], s.scopes.node, hot.Identity().VolumeID, uint8(volume.HDD), 64<<10)
		if err != nil {
			t.Fatal(err)
		}
		if err = s.scopes.move(ctx, plan); err != nil {
			t.Fatal("initial pin", err)
		}
	}
	pin(b)
	pin(fixed)
	actor := userPrincipal(t, s)
	object := volume.ObjectID{1}
	payload := bytes.Repeat([]byte{0x59}, 1<<20)
	request := volume.Options{RequestID: volume.ID(client.NewRequestID())}
	first, err := b.Put(ctx, actor, object, payload, request)
	if err != nil {
		t.Fatal(err)
	}
	// Initially both disks are healthy. Merely discovering an empty volume must
	// not move the old valid placement, and the desired policy is unchanged.
	m := s.scopes.buildPlacementTargets(group.String(), s.bucketSnapshots())
	if p, ok := s.scopes.nextPlacementTarget(m); ok {
		t.Fatal("idle cluster moved data", p)
	}
	beforePolicy := b.Describe().Policy
	for i := byte(0); i < 11; i++ {
		if _, err := fixed.Put(ctx, actor, volume.ObjectID{i}, payload, volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal("foreign workload", err)
		}
	}
	fixedBefore, _ := s.placement.Load().lookup(client.ID(fixed.ID()), client.ObjectID{})
	// Unequal occupancy alone must not trigger a move.
	available, _ := s.scopes.destinations(b.Describe(), true)
	for _, destination := range available {
		if destination.volume.ID == client.ID(hot.Identity().VolumeID) && s.scopes.capacityNeed(destination, available) != 0 {
			t.Fatal("fixture already requires emergency rebalancing")
		}
	}
	s.scopes.start()
	peer.node.scopes.start()
	before := entryForObject(t, s, b.ID(), object)
	time.Sleep(placementBalanceDwell + dashboardRateInterval)
	if after := entryForObject(t, s, b.ID(), object); !reflect.DeepEqual(before, after) {
		t.Fatal("healthy range moved without a rebuild reason", before, after)
	}
	s.scopes.mu.Lock()
	previousRest := s.scopes.balanceRestUntil
	s.scopes.mu.Unlock()
	// Cross the real watermark on the shared disk. Only the movable PG
	// can relieve the pressure, and it must wake without an admin request.
	for i := byte(11); i < 14; i++ {
		if _, err := fixed.Put(ctx, actor, volume.ObjectID{i}, payload, volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal("pressure workload", err)
		}
	}
	for {
		// Publishing the target map precedes the asynchronous authority cut.
		// Wait for automatic handoff completion and its confirmed header before
		// checking payloads and receipts directly through Bucket below.
		s.opMu.RLock()
		entry, _ := s.placement.Load().lookup(client.ID(b.ID()), client.ObjectID(object))
		ready := !s.authorityPending(b.ID(), object)
		if a := s.authority; a != nil {
			ready = ready && a.wanted != nil && a.wantedRevision == a.revision.Load()
		}
		s.scopes.mu.Lock()
		// The authority cut precedes worker completion and its rest accounting.
		ready = ready && s.scopes.balanceActive == 0
		for _, txn := range s.scopes.activeBucketLocked(b.ID()) {
			if s.scopes.active(txn) && txn.plan.contains(object) {
				ready = false
				break
			}
		}
		// Pressure moves can bypass balanceBusy. The worker publishes the
		// new rest deadline only after move returns, after the handoff retires.
		ready = ready && s.scopes.balanceRestUntil.After(previousRest)
		s.scopes.mu.Unlock()
		s.opMu.RUnlock()
		if len(entry.Locations) == 1 && entry.Locations[0].Volume == client.ID(cold.Identity().VolumeID) && ready {
			break
		}
		select {
		case <-ctx.Done():
			s.scopes.mu.Lock()
			gate := s.scopes.balanceGroups[group.String()]
			t.Logf("balance gate=%+v busy=%v rest=%v error=%v", gate, s.scopes.balanceActive, s.scopes.balanceRestUntil, s.scopes.lastError)
			s.scopes.mu.Unlock()
			diagnostic := s.scopes.buildPlacementTargetsAt(group.String(), s.bucketSnapshots(), time.Now().Add(dashboardRateInterval))
			t.Logf("candidate=%+v deferred=%v pending=%d", diagnostic.improvement, diagnostic.deferred, diagnostic.pending)
			for _, destination := range available {
				t.Logf("volume=%s free=%d growth=%g", destination.volume.ID, destination.free, s.statistics.volumeGrowthForecast(destination.node, destination.boot, destination.volume.ID, time.Now()))
			}
			t.Fatal("pressure relocation did not finish", entry, "authority, handoff and rest ready", ready)
		case <-time.After(20 * time.Millisecond):
		}
	}
	// One useful relocation must be followed by actual quiet, including all
	// the other PG workers on this node. Replanning must not issue sendSnapshot
	// attempts that merely fail before committing a visible map generation.
	s.scopes.mu.Lock()
	restUntil := s.scopes.balanceRestUntil
	s.scopes.mu.Unlock()
	if !restUntil.After(time.Now()) {
		t.Fatal("completed relocation established no rest budget")
	}
	settled := entryForObject(t, s, b.ID(), object)
	readsBefore := testStorageReadBytes(hot.IOStats()) + testStorageReadBytes(cold.IOStats())
	for i := 0; i < 3; i++ {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(dashboardRateInterval):
		}
		if after := entryForObject(t, s, b.ID(), object); !reflect.DeepEqual(settled, after) {
			t.Fatal("stationary workload kept relocating", settled, after)
		}
	}
	readsAfter := testStorageReadBytes(hot.IOStats()) + testStorageReadBytes(cold.IOStats())
	if readsAfter-readsBefore >= uint64(len(payload)) {
		t.Fatal("quiet replanning recopied range payload", readsAfter-readsBefore)
	}
	if b.Describe().Policy != beforePolicy || b.Describe().DesiredPolicy != nil {
		t.Fatal("improvement changed bucket configuration")
	}
	fixedAfter, _ := s.placement.Load().lookup(client.ID(fixed.ID()), client.ObjectID{})
	if !reflect.DeepEqual(fixedBefore, fixedAfter) {
		t.Fatal("other PG moved", fixedBefore, fixedAfter)
	}
	data, _, err := b.Get(ctx, actor, object)
	if err != nil || !bytes.Equal(data, payload) {
		t.Fatal("payload after pressure relief", len(data), err)
	}
	if again, err := b.Put(ctx, actor, object, payload, request); err != nil || again != first {
		t.Fatal("move lost retry receipt", again, err)
	}
	for i := byte(0); i < 14; i++ {
		data, _, err := fixed.Get(ctx, actor, volume.ObjectID{i})
		if err != nil || !bytes.Equal(data, payload) {
			t.Fatal("other PG lost bytes", i, err)
		}
	}
}

func entryForObject(t *testing.T, s *Server, bucket volume.ID, object volume.ObjectID) client.RangeEntry {
	t.Helper()
	entry, ok := s.placement.Load().lookup(client.ID(bucket), client.ObjectID(object))
	if !ok {
		t.Fatal("placement disappeared")
	}
	return entry
}
