// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func capacityPoolTestDisks() (rangeDestination, rangeDestination) {
	hot := rangeDestination{node: client.ID{1}, boot: client.ID{2}, volume: client.VolumeStats{ID: client.ID{3}, Class: uint8(volume.SSD)}, capacity: 1 << 30, free: 1 << 20}
	cold := rangeDestination{node: client.ID{1}, boot: client.ID{2}, volume: client.VolumeStats{ID: client.ID{4}, Class: uint8(volume.SSD)}, capacity: 1 << 30, free: 1 << 30}
	return hot, cold
}

func TestCapacityGoalPolicyPoolsDoNotEraseEachOther(t *testing.T) {
	for _, dimension := range []string{"group", "strategy", "mask-version"} {
		t.Run(dimension, func(t *testing.T) {
			r := &rangeManager{server: &Server{}}
			a := DefaultBucketPolicy()
			a.PlacementGroup = "group-a"
			a.StorageStrategy = "ssd"
			a.PlacementMaskVersion = 1
			b := a
			switch dimension {
			case "group":
				b.PlacementGroup = "group-b"
			case "strategy":
				b.StorageStrategy = "hdd"
			case "mask-version":
				b.PlacementMaskVersion = 2
			}
			hot, cold := capacityPoolTestDisks()
			if r.capacityNeed(hot, []rangeDestination{hot, cold}, a) == 0 {
				t.Fatal("initial pool did not latch pressure")
			}
			hot.free = 32 << 20
			if r.capacityNeed(hot, []rangeDestination{hot, cold}, a) == 0 {
				t.Fatal("original goal ended before target")
			}
			if r.capacityNeed(hot, []rangeDestination{hot}, b) != 0 {
				t.Fatal("singleton pool invented relief capacity")
			}
			if r.capacityNeed(hot, []rangeDestination{hot, cold}, a) == 0 {
				t.Fatal("singleton pool erased another policy pool's unfinished goal")
			}
			_ = r.capacityNeeds([]rangeDestination{hot}, b)
			if r.capacityNeeds([]rangeDestination{hot, cold}, a)[hot.volume.ID] == 0 {
				t.Fatal("bulk query erased another pool's goal")
			}
			// The real dispatcher runs independent PG workers concurrently. Both entry
			// points must retain their own goal under arbitrary interleavings.
			var lost atomic.Bool
			var workers sync.WaitGroup
			for n := 0; n < 2; n++ {
				workers.Add(1)
				go func(n int) {
					defer workers.Done()
					for i := 0; i < 100; i++ {
						if n == 0 {
							if r.capacityNeed(hot, []rangeDestination{hot, cold}, a) == 0 {
								lost.Store(true)
							}
						} else {
							_ = r.capacityNeeds([]rangeDestination{hot}, b)
						}
					}
				}(n)
			}
			workers.Wait()
			if lost.Load() {
				t.Fatal("concurrent PG pool query erased the active latch")
			}
			// Incarnation changes still discard this advisory latch, even though policy
			// identity is stable. Above the start watermark no new goal is invented.
			hot.boot = client.ID{9}
			if r.capacityNeed(hot, []rangeDestination{hot, cold}, a) != 0 {
				t.Fatal("node reboot retained an obsolete goal")
			}
		})
	}
}

func TestCapacityGoalPruningKeepsCurrentAndDesiredPoolsOnly(t *testing.T) {
	current := DefaultBucketPolicy()
	current.PlacementGroup = "live"
	current.PlacementMaskVersion = 1
	desired := current
	desired.PlacementMaskVersion = 2
	retired := current
	retired.PlacementMaskVersion = 0
	a, b := volume.ID{1}, volume.ID{2}
	live := capacityGoalKey{capacityPoolForPolicy(current), a}
	transition := capacityGoalKey{capacityPoolForPolicy(desired), a}
	old := capacityGoalKey{capacityPoolForPolicy(retired), a}
	removed := capacityGoalKey{capacityPoolForPolicy(current), b}
	r := &rangeManager{capacityGoals: map[capacityGoalKey]*capacityGoal{live: {target: 100}, transition: {target: 200}, old: {target: 300}, removed: {target: 400}}}
	r.mu.Lock()
	r.pruneCapacityGoalsLocked(map[capacityPolicyPool]bool{live.pool: true, transition.pool: true}, map[volume.ID]bool{a: true})
	r.mu.Unlock()
	if len(r.capacityGoals) != 2 || r.capacityGoals[live] == nil || r.capacityGoals[transition] == nil {
		t.Fatal("live/desired goals lost or stale policy history retained", r.capacityGoals)
	}
	r.mu.Lock()
	r.pruneCapacityGoalsLocked(map[capacityPolicyPool]bool{transition.pool: true}, map[volume.ID]bool{a: true})
	r.mu.Unlock()
	if len(r.capacityGoals) != 1 || r.capacityGoals[transition] == nil {
		t.Fatal("completed policy transition retained old goals")
	}
}

func TestCapacityGoalDefaultPoolRemainsCompatible(t *testing.T) {
	r := &rangeManager{server: &Server{}}
	hot, cold := capacityPoolTestDisks()
	first := r.capacityNeed(hot, []rangeDestination{hot, cold})
	if first == 0 {
		t.Fatal("default pool no longer latches")
	}
	hot.free = 32 << 20
	if r.capacityNeeds([]rangeDestination{hot, cold})[hot.volume.ID] == 0 {
		t.Fatal("default single/bulk APIs use different pools")
	}
}
