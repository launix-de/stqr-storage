// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

func TestPGCatalogMemoryRetiresOnlyAfterLastPlanner(t *testing.T) {
	pool := memorybudget.New(4096)
	credit, ok := pool.TryReserve(nil, 3000)
	if !ok {
		t.Fatal("fixture")
	}
	var freed atomic.Int32
	catalog := &pgRebuildCatalog{memory: &pgCatalogMemory{cleanup: func() { freed.Add(1); credit.Release() }}}
	catalog.memory.refs.Store(1)
	r := &rangeManager{}
	r.replacePGCatalog(catalog)
	first, finishFirst := r.pinPGCatalog()
	second, finishSecond := r.pinPGCatalog()
	if first != catalog || second != catalog {
		t.Fatal("different immutable image")
	}
	r.replacePGCatalog(&pgRebuildCatalog{})
	if freed.Load() != 0 {
		t.Fatal("retired active planner memory")
	}
	finishFirst()
	if used, _ := pool.Usage(); used != 3000 {
		t.Fatal("lost second planner", used)
	}
	finishSecond()
	if freed.Load() != 1 {
		t.Fatal("wrong retirement count", freed.Load())
	}
	if used, _ := pool.Usage(); used != 0 {
		t.Fatal("catalog leak", used)
	}
	if catalog.retain() {
		t.Fatal("resurrected retired catalog")
	}
}

func TestPGCatalogMemoryConcurrentPublicationAndPins(t *testing.T) {
	r := &rangeManager{}
	var made, freed atomic.Int64
	var workers sync.WaitGroup
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for n := 0; n < 1000; n++ {
				c, release := r.pinPGCatalog()
				if c != nil && c.memory != nil && c.memory.refs.Load() == 0 {
					t.Error("borrowed retired image")
				}
				release()
			}
		}()
	}
	for i := 0; i < 1000; i++ {
		c := &pgRebuildCatalog{memory: &pgCatalogMemory{cleanup: func() { freed.Add(1) }}}
		c.memory.refs.Store(1)
		made.Add(1)
		r.replacePGCatalog(c)
	}
	workers.Wait()
	r.replacePGCatalog(nil)
	if made.Load() != freed.Load() {
		t.Fatal("catalog ownership mismatch", made.Load(), freed.Load())
	}
}

func TestPGCatalogMemoryPreparationAndPressureAreBounded(t *testing.T) {
	s := &Server{cfg: Config{Node: NodeConfig{ID: client.NewRequestID().String()}}, memory: memoryBudgetState{probe: func() (uint64, error) { return 1 << 30, nil }}}
	r := &rangeManager{server: s}
	pool := s.memoryBudgetPool()
	baseline, limit := pool.Usage()
	c, _, _, err := r.preparePGCatalog(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if used, _ := pool.Usage(); used <= baseline {
		t.Fatal("catalog not charged")
	}
	r.replacePGCatalog(c)
	pool.SetLimit(1)
	if next, _, _, err := r.preparePGCatalog(time.Now()); err == nil {
		next.release()
		t.Fatal("pressure admitted image")
	}
	if r.pgCatalog.Load() != c {
		t.Fatal("pressure replaced complete image")
	}
	pool.SetLimit(limit)
	r.replacePGCatalog(nil)
	if used, _ := pool.Usage(); used != baseline {
		t.Fatal("catalog scope leaked", used, baseline)
	}
}

func TestRebuildWakeIdleAndRequested(t *testing.T) {
	source := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false)
	r := source.node.scopes
	addTestVolume(t, source.node, "rebuild-trigger", "hdd", 8<<20)
	r.start()
	waitForPass := func(previous *pgRebuildCatalog) *pgRebuildCatalog {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if current := r.pgCatalog.Load(); current != nil && current != previous {
				return current
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("requested rebuild never reached the planner")
		return nil
	}
	initial := waitForPass(nil)
	// A stale notification without a reason must not run the planner, even
	// after the previous periodic dispatcher would have fired twice.
	r.signalRebuild()
	time.Sleep(1600 * time.Millisecond)
	if r.pgCatalog.Load() != initial {
		t.Fatal("idle planner replaced the catalog")
	}
	addTestVolume(t, source.node, "another-volume", "hdd", 8<<20)
	waitForPass(initial)
}

func TestResumeWithoutNextDoesNotPlan(t *testing.T) {
	node := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false)
	s := node.node
	addTestVolume(t, s, "resume", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, s, "resume")
	group := b.Describe().Policy.PlacementGroup
	c, _, _, err := s.scopes.preparePGCatalog(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	s.scopes.replacePGCatalog(c)
	view := s.currentSystem.Load()
	if err = s.scopes.advanceGroup(c, group, false); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.plans.Load(group); ok || s.currentSystem.Load() != view {
		t.Fatal("late completion started another solve")
	}
	if err = s.scopes.advanceGroup(c, group, true); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.plans.Load(group); !ok {
		t.Fatal("explicit request did not reach coordinator")
	}
}
