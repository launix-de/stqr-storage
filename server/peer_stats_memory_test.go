// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/launix-de/stqr-storage/client"
)

func peerStatsMemoryFixture(t *testing.T) (*Server, client.ID, *peerObservation) {
	t.Helper()
	s, _, _ := controlAdmissionFixture(t)
	s.ctx = context.Background()
	id := client.ID{15: 93}
	credit, ok := s.reserveControlAdmission(512)
	if !ok {
		t.Fatal("cache descriptor admission")
	}
	observation := &peerObservation{workerDone: true, memory: credit}
	s.peerStats = map[client.ID]*peerObservation{id: observation}
	t.Cleanup(s.closePeerStats)
	return s, id, observation
}
func peerStatsMemoryImage(t *testing.T, s *Server, node client.ID, sequence uint64, closed *atomic.Uint64) (*client.StatsSnapshot, func()) {
	t.Helper()
	ctx, closeScope, err := s.withNodeMemory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	snapshot := client.StatsSnapshot{Schema: 1, Node: node, BootID: client.ID{15: 94}, Sequence: sequence, IO: client.IOStats{LogicalReadBytes: sequence * 100}, Volumes: []client.VolumeStats{{ID: client.ID{15: 95}, Path: "/dev/mapper/retained-stats-memory", CapacityPhysical: sequence * 1000}}}
	raw := client.EncodeStats(snapshot)
	owned, err := client.DecodeStatsOwned(raw, func(n uint64) (func(), error) { return reserveHTTPMetadata(ctx, n) })
	if err != nil {
		closeScope()
		t.Fatal(err)
	}
	return &owned.Snapshot, func() { owned.Close(); closeScope(); closed.Add(1) }
}
func TestPeerStatsMemoryPlannerPinPreservesOfflineCounterUntilLastConsumer(t *testing.T) {
	s, node, observation := peerStatsMemoryFixture(t)
	var firstClosed, secondClosed atomic.Uint64
	first, finish := peerStatsMemoryImage(t, s, node, 1, &firstClosed)
	processing, ok := s.replacePeerSnapshot(node, observation, first, finish)
	if !ok {
		t.Fatal("cache install")
	}
	processing()
	s.peerStatsMu.RLock()
	pin := observation.retainSnapshot()
	alias := observation.snapshot
	s.peerStatsMu.RUnlock()
	if alias.IO.LogicalReadBytes != 100 || observation.online {
		pin()
		t.Fatal("offline counters changed")
	}
	second, finish := peerStatsMemoryImage(t, s, node, 2, &secondClosed)
	processing, ok = s.replacePeerSnapshot(node, observation, second, finish)
	if !ok {
		pin()
		t.Fatal("cache replacement")
	}
	processing()
	if firstClosed.Load() != 0 {
		pin()
		t.Fatal("replacement refunded retained planner image")
	}
	s.closePeerStats()
	s.closePeerStats()
	if secondClosed.Load() != 1 || firstClosed.Load() != 0 {
		pin()
		t.Fatal("close ignored live ownership", firstClosed.Load(), secondClosed.Load())
	}
	if alias.Volumes[0].CapacityPhysical != 1000 {
		pin()
		t.Fatal("old planner pin lost data")
	}
	pin()
	pin()
	if firstClosed.Load() != 1 {
		t.Fatal("last consumer did not retire image exactly once")
	}
	if used, _ := s.memoryBudgetPool().Usage(); used != 0 {
		t.Fatal("cache/descriptor/pin leaked", used)
	}
}
func TestPeerStatsMemoryVisitorBlocksReplacementUntilEncodingReturns(t *testing.T) {
	s, node, observation := peerStatsMemoryFixture(t)
	var firstClosed, secondClosed atomic.Uint64
	first, finish := peerStatsMemoryImage(t, s, node, 1, &firstClosed)
	pin, _ := s.replacePeerSnapshot(node, observation, first, finish)
	pin()
	entered, release, visited := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	go func() {
		s.withStatsSnapshots(client.StatsFilter{Scope: 1}, func(snapshot client.StatsSnapshot) {
			close(entered)
			<-release
			if snapshot.Volumes[0].CapacityPhysical != 1000 {
				t.Error("borrowed counter changed")
			}
		})
		close(visited)
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("visitor did not borrow image")
	}
	if s.peerStatsMu.TryLock() {
		s.peerStatsMu.Unlock()
		t.Fatal("visitor did not retain protected ownership")
	}
	second, finish := peerStatsMemoryImage(t, s, node, 2, &secondClosed)
	changed := make(chan struct{})
	go func() {
		pin, ok := s.replacePeerSnapshot(node, observation, second, finish)
		if ok {
			pin()
		}
		close(changed)
	}()
	if firstClosed.Load() != 0 {
		t.Fatal("borrowed image refunded before encode")
	}
	once.Do(func() { close(release) })
	select {
	case <-visited:
	case <-time.After(5 * time.Second):
		t.Fatal("visitor did not finish")
	}
	select {
	case <-changed:
	case <-time.After(5 * time.Second):
		t.Fatal("replacement did not finish")
	}
	if firstClosed.Load() != 1 {
		t.Fatal("replacement leaked old image")
	}
	s.closePeerStats()
	if used, _ := s.memoryBudgetPool().Usage(); used != 0 {
		t.Fatal("visitor/close leaked", used)
	}
}
func TestPeerStatsMemoryCompatibilityCopiesAndObsoleteObserver(t *testing.T) {
	s, node, observation := peerStatsMemoryFixture(t)
	var oldClosed, rejectedClosed atomic.Uint64
	image, finish := peerStatsMemoryImage(t, s, node, 1, &oldClosed)
	pin, _ := s.replacePeerSnapshot(node, observation, image, finish)
	pin()
	copies := s.statsSnapshots(client.StatsFilter{Scope: 1})
	if len(copies) != 1 || unsafe.StringData(copies[0].Volumes[0].Path) == unsafe.StringData(image.Volumes[0].Path) {
		t.Fatal("compatibility helper exposed borrowed path bytes")
	}
	copies[0].Volumes[0].CapacityPhysical = 999
	if image.Volumes[0].CapacityPhysical != 1000 {
		t.Fatal("compatibility helper exposed borrowed vectors")
	}
	obsolete := &peerObservation{workerDone: true}
	rejected, finish := peerStatsMemoryImage(t, s, node, 2, &rejectedClosed)
	if pin, ok := s.replacePeerSnapshot(node, obsolete, rejected, finish); ok {
		pin()
		t.Fatal("obsolete observer replaced current cache")
	}
	if rejectedClosed.Load() != 1 || oldClosed.Load() != 0 {
		t.Fatal("obsolete result ownership lost")
	}
	s.closePeerStats()
	if oldClosed.Load() != 1 || copies[0].Volumes[0].Path != "/dev/mapper/retained-stats-memory" {
		t.Fatal("caller-owned compatibility copy lost after close")
	}
	if used, _ := s.memoryBudgetPool().Usage(); used != 0 {
		t.Fatal("obsolete result leaked", used)
	}
}
func TestPeerStatsMemoryPressureKeepsLastOfflineImage(t *testing.T) {
	s, node, observation := peerStatsMemoryFixture(t)
	var closed atomic.Uint64
	image, finish := peerStatsMemoryImage(t, s, node, 1, &closed)
	pin, _ := s.replacePeerSnapshot(node, observation, image, finish)
	pin()
	used, _ := s.memoryBudgetPool().Usage()
	s.memoryBudgetPool().SetLimit(used)
	peer := &peerConnection{server: s, Node: client.ID{15: 96}, ctx: context.Background()}
	if err := s.startPeerObservation(peer); statusOf(err) != 503 {
		t.Fatal("pressure admitted uncharged observer", err)
	}
	s.peerStatsMu.RLock()
	preserved := s.peerStats[node] == observation && observation.snapshot.IO.LogicalReadBytes == 100 && !observation.online
	s.peerStatsMu.RUnlock()
	if !preserved || closed.Load() != 0 {
		t.Fatal("memory pressure evicted offline counters")
	}
	s.closePeerStats()
	if used, _ := s.memoryBudgetPool().Usage(); used != 0 {
		t.Fatal("pressure/close leaked", used)
	}
}
