// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

func TestRebalanceSchmittTrigger(t *testing.T) {
	start := time.Unix(100, 0)
	direction := placementBalanceDirection{fromVolume: client.ID{1}, toVolume: client.ID{2}}
	var g placementBalanceGate
	observe := func(seconds int, gain float64) bool {
		return g.observe(start.Add(time.Duration(seconds)*time.Second), direction, gain, 1<<20)
	}
	if observe(0, 1<<20) || observe(3, 1<<20) || observe(6, 1<<20) {
		t.Fatal("short spike admitted")
	}
	if observe(7, 0) {
		t.Fatal("zero gain admitted")
	}
	if observe(9, 1<<20) || observe(15, 1<<20) {
		t.Fatal("interrupted dwell was retained")
	}
	if !observe(18, 1<<20) {
		t.Fatal("sustained useful imbalance never admitted")
	}
	if !observe(21, .10*(1<<20)) {
		t.Fatal("lower continuation threshold not retained")
	}
	if observe(24, .01*(1<<20)) {
		t.Fatal("did not stop below low threshold")
	}
	if observe(27, .10*(1<<20)) {
		t.Fatal("middle band restarted idle balancing")
	}
	if observe(30, math.NaN()) || observe(33, math.Inf(1)) {
		t.Fatal("invalid measurement admitted")
	}
}

func TestRebalanceAlternatingDirectionsAndClockRollback(t *testing.T) {
	start := time.Unix(100, 0)
	a := placementBalanceDirection{fromVolume: client.ID{1}, toVolume: client.ID{2}}
	b := placementBalanceDirection{fromVolume: client.ID{2}, toVolume: client.ID{1}}
	var g placementBalanceGate
	for i := 0; i < 100; i++ {
		direction := a
		if i%2 == 0 {
			direction = b
		}
		if g.observe(start.Add(time.Duration(i)*3*time.Second), direction, 1<<20, 1<<20) {
			t.Fatal("alternating target started moving")
		}
	}
	if g.observe(start, a, 1<<20, 1<<20) {
		t.Fatal("rollback reused a future dwell")
	}
	if g.observe(start.Add(6*time.Second), a, 1<<20, 1<<20) {
		t.Fatal("rollback shortened dwell")
	}
	if !g.observe(start.Add(9*time.Second), a, 1<<20, 1<<20) {
		t.Fatal("stable direction did not recover")
	}
}

func TestRebalanceRestBudgetSharedAcrossGroups(t *testing.T) {
	r := &rangeManager{server: &Server{}}
	now := time.Now()
	if !r.proposeOptionalBalance("a", now) || r.proposeOptionalBalance("a", now.Add(time.Second)) {
		t.Fatal("proposal frequency unbounded")
	}
	var admitted atomic.Int32
	var done sync.WaitGroup
	for i := 0; i < 32; i++ {
		done.Add(1)
		go func() {
			defer done.Done()
			if r.beginBalanceStep(now, true) {
				admitted.Add(1)
			}
		}()
	}
	done.Wait()
	if admitted.Load() != 1 {
		t.Fatal("concurrent optional transfers admitted", admitted.Load())
	}
	if r.proposeOptionalBalance("b", now) {
		t.Fatal("other PG ignored busy node")
	}
	r.finishBalanceStep(now.Add(10*time.Second), 10*time.Second, true)
	if r.beginBalanceStep(now.Add(49*time.Second), true) || r.proposeOptionalBalance("b", now.Add(49*time.Second)) {
		t.Fatal("rest budget did not cover four times the transfer duration")
	}
	if !r.beginBalanceStep(now.Add(50*time.Second), true) {
		t.Fatal("optional progress disabled permanently")
	}
}

func TestRebalanceWholeSolutionRestoration(t *testing.T) {
	seed := [][]int{{1, 2}, {3, 4}}
	saved := copyPlacementAssignments(seed)
	seed[0][0], seed[1][1] = 4, 1
	if saved[0][0] != 1 || saved[1][1] != 4 {
		t.Fatal("soft trial overwrote required solver seed")
	}
	if slices.Equal(seed[0], saved[0]) {
		t.Fatal("changed assignment treated as unchanged")
	}
}

func TestSharedForecastOptimizerDoesNotDoubleCountRangeGrowth(t *testing.T) {
	d := []placementDemand{{Copies: 1}}
	v := []placementResource{{Node: client.ID{1}, Capacity: 1000, Free: 100}, {Node: client.ID{2}, Capacity: 1000, Free: 900}}
	options := []placementOption{{Range: 0, Volume: 0, Existing: true}, {Range: 0, Volume: 1, Allocate: 100, Move: 100}}
	x := placementSolution{Assignments: [][]int{{0}}, Order: []int{0}}
	input := improvementInput(d, options)
	input.Weights = &placementScore{Move: 1, Future: 1}
	input.Horizon = 30
	input.Work[0] = placementWorkload{Physical: 100, Growth: 10}
	options[0].Held = 100
	input.BackgroundGrowth = []float64{10, 0}
	result := improvePlacement(context.Background(), d, v, options, nil, &x, input, placementImproveBudget, 9)
	if result.Before.Future != 2220 || result.After.Future != 680 {
		t.Fatal("range growth was added to total growth twice", result)
	}
	assertImprovementValid(t, d, v, options, nil, x)
}

func TestSharedForecastOptimizerConservesResidentWork(t *testing.T) {
	d := []placementDemand{{Copies: 1}}
	v := []placementResource{{Node: client.ID{1}, Capacity: 1000, Free: 100}, {Node: client.ID{2}, Capacity: 1000, Free: 900}}
	options := []placementOption{{Range: 0, Volume: 0, Existing: true}, {Range: 0, Volume: 1, Allocate: 100, Move: 100}}
	x := placementSolution{Assignments: [][]int{{0}}, Order: []int{0}}
	input := improvementInput(d, options)
	input.Weights = nil
	input.Horizon = 30
	input.Work[0] = placementWorkload{Physical: 100, Read: 20, Write: 20, Primary: client.ID{1}}
	options[0].Held = 100
	input.BackgroundRead = []float64{0, 0}
	input.BackgroundWrite = []float64{0, 0}
	result := improvePlacement(context.Background(), d, v, options, nil, &x, input, placementImproveBudget, 9)
	if x.Assignments[0][0] != 1 || result.Before.Traffic != 600 || result.After.Traffic != 600 {
		t.Fatal("move invented traffic from mismatched source windows", result, x)
	}
	assertImprovementValid(t, d, v, options, nil, x)
}

func TestRebalanceRequiredCompletionCannotReleaseOtherOptionalMove(t *testing.T) {
	r := &rangeManager{server: &Server{}}
	now := time.Now()
	if !r.beginBalanceStep(now, true) {
		t.Fatal("could not admit first optional move")
	}
	if !r.beginBalanceStep(now, false) {
		t.Fatal("mandatory transfer was blocked")
	}
	r.finishBalanceStep(now.Add(time.Second), 20*time.Second, true)
	if r.beginBalanceStep(now.Add(2*time.Second), true) {
		t.Fatal("required completion released a different worker's optional lease")
	}
	r.finishBalanceStep(now.Add(3*time.Second), time.Second, true)
	if r.beginBalanceStep(now.Add(50*time.Second), true) {
		t.Fatal("shorter completion shortened existing rest")
	}
	if !r.beginBalanceStep(now.Add(81*time.Second), true) {
		t.Fatal("node never left completed-move rest")
	}
}

func TestRebalanceManyEquivalentVolumesDoNotStarveProgress(t *testing.T) {
	var gate placementBalanceGate
	start := time.Unix(100, 0)
	for i := 0; i <= 3; i++ {
		direction := placementBalanceDirection{fromVolume: client.ID{1}, toVolume: client.ID{byte(2 + i)}}
		allowed := gate.observe(start.Add(time.Duration(i)*dashboardRateInterval), direction, 1<<20, 1<<20)
		if allowed != (i == 3) {
			t.Fatal("equivalent target changes prevented sustained progress", i, allowed)
		}
	}
}
func TestRebalanceMembershipChangeStartsNewObservation(t *testing.T) {
	r := &rangeManager{}
	now := time.Now()
	if !r.proposeOptionalBalance("a", now, 1) {
		t.Fatal("first proposal missing")
	}
	r.mu.Lock()
	gate := r.balanceGroups["a"]
	gate.active = true
	gate.since = now.Add(-time.Minute)
	r.mu.Unlock()
	if !r.proposeOptionalBalance("a", now.Add(time.Second), 2) {
		t.Fatal("membership reset retained old proposal timer")
	}
	if gate.active || !gate.since.IsZero() {
		t.Fatal("new membership reused old stability proof")
	}
}

func TestSharedForecastOptimizerConservesGrowthAfterRequiredSeedMove(t *testing.T) {
	d := []placementDemand{{Copies: 1}}
	v := []placementResource{{Node: client.ID{1}, Capacity: 1000, Free: 100}, {Node: client.ID{2}, Capacity: 1000, Free: 900}}
	options := []placementOption{{Range: 0, Volume: 0, Existing: true}, {Range: 0, Volume: 1, Allocate: 100, Move: 100}}
	// The hard-constraint solver has already chosen the destination. Held and
	// background measurements still describe CURRENT, not that proposed seed.
	x := placementSolution{Assignments: [][]int{{1}}, Order: []int{0}}
	input := improvementInput(d, options)
	input.Horizon = 30
	input.Weights = &placementScore{Move: 1, Future: 1}
	input.Work[0] = placementWorkload{Physical: 100, Growth: 10}
	options[0].Held = 100
	input.BackgroundGrowth = []float64{10, 0}
	result := improvePlacement(context.Background(), d, v, options, nil, &x, input, placementImproveBudget, 9)
	if result.Before.Future != 680 {
		t.Fatalf("seed relocation left phantom growth on source: got %v, want 680", result.Before.Future)
	}
	assertImprovementValid(t, d, v, options, nil, x)
}

func TestSharedForecastOptimizerConservesTrafficAfterRequiredSeedMove(t *testing.T) {
	d := []placementDemand{{Copies: 1}}
	v := []placementResource{{Node: client.ID{1}, Capacity: 1000, Free: 100}, {Node: client.ID{2}, Capacity: 1000, Free: 900}}
	options := []placementOption{{Range: 0, Volume: 0, Existing: true}, {Range: 0, Volume: 1, Allocate: 100, Move: 100}}
	x := placementSolution{Assignments: [][]int{{1}}, Order: []int{0}}
	input := improvementInput(d, options)
	input.Horizon = 30
	input.Work[0] = placementWorkload{Physical: 100, Read: 20, Write: 20, Primary: client.ID{1}}
	options[0].Held = 100
	// Existing unrelated reads on the destination must survive projection.
	// Source I/O is smaller than logical range I/O.
	input.BackgroundRead = []float64{0, 20}
	input.BackgroundWrite = []float64{0, 0}
	result := improvePlacement(context.Background(), d, v, options, nil, &x, input, placementImproveBudget, 9)
	// Destination: 1200 read + 600 write bytes across the horizon; source: 0.
	// The byte-equivalent objective is (1200² + 600²) / 1800 = 1000.
	if math.Abs(result.Before.Traffic-1000) > 1e-9 {
		t.Fatalf("seed relocation invented resident traffic: got %v, want 1000", result.Before.Traffic)
	}
	assertImprovementValid(t, d, v, options, nil, x)
}

func TestRebuildLoadRequiresSustainedQueueDelay(t *testing.T) {
	var book loadWindow
	start := time.Unix(100, 0)
	frame := dashboardRateInterval
	for i, delay := range []time.Duration{0, 10 * frame, 0, frame, frame, frame, 0} {
		if got := book.observeQueueDelay(start.Add(time.Duration(i)*frame), delay); got != (i == 5) {
			t.Fatalf("frame %d triggered=%v", i, got)
		}
	}
	if book.observeQueueDelay(start.Add(20*frame), 30*frame) {
		t.Fatal("a gap in measurements counted as sustained contention")
	}
}

func TestRebalanceTracksOverlappingMandatoryMoves(t *testing.T) {
	r := &rangeManager{server: &Server{}}
	now := time.Now()
	if !r.beginBalanceStep(now, false) || !r.beginBalanceStep(now, false) {
		t.Fatal("mandatory moves serialized")
	}
	r.finishBalanceStep(now, time.Second, false)
	if r.beginBalanceStep(now, true) || r.proposeOptionalBalance("other", now) {
		t.Fatal("optional work overtook running mandatory move")
	}
	r.finishBalanceStep(now, time.Second, true)
	if r.beginBalanceStep(now, true) || !r.beginBalanceStep(now.Add(time.Hour), true) {
		t.Fatal("rest not atomic with last completion")
	}
}
