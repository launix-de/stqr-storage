// SPDX-License-Identifier: GPL-3.0-only
// Package decay provides unit-neutral interval accumulators.
package decay

import (
	"math"
	"sync"
	"sync/atomic"
	"time"
)

const DefaultLongHalfLife = 7 * 24 * time.Hour

// Accumulator keeps exact signed event amounts and a floating mean in units/s.
// Its zero value is usable. Do not copy it after first use. Tick and Snapshot
// serialize completed-frame metadata; Add only uses CAS on the current amount.
type Accumulator struct {
	current   atomic.Int64
	saturated atomic.Bool
	mu        sync.Mutex
	average   float64
	last      int64
	interval  time.Duration
	switched  time.Time
	known     bool
}

type Snapshot struct {
	Average          float64
	Last             int64
	Interval         time.Duration
	Current          int64
	Switched         time.Time
	Known, Saturated bool
}

// Add assigns each successful CAS to exactly one interval, including during a
// concurrent Tick. Overflow saturates and invalidates the rate, never wraps.
func (a *Accumulator) Add(amount int64) bool {
	for {
		old := a.current.Load()
		next, exact := old+amount, true
		if amount > 0 && old > math.MaxInt64-amount {
			next, exact = math.MaxInt64, false
		} else if amount < 0 && old < math.MinInt64-amount {
			next, exact = math.MinInt64, false
		}
		// Publish invalidity before a concurrent Tick can consume the clamped
		// amount. A racing failed overflow attempt may conservatively invalidate
		// the accumulator; it must never publish a saturated amount as exact.
		if !exact {
			a.saturated.Store(true)
		}
		if a.current.CompareAndSwap(old, next) {
			return exact
		}
	}
}

// Tick closes the current interval, including idle intervals. The first call
// establishes the start and preserves pending amounts. Unknown prehistory does
// not seed the mean with zero. Subsequent means use the actual elapsed time:
// alpha = 1 - exp(-ln(2) * elapsed / halfLife).
func (a *Accumulator) Tick(now time.Time, halfLife time.Duration) bool {
	if now.IsZero() {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.switched.IsZero() {
		a.switched = now
		return false
	}
	if !now.After(a.switched) {
		return false
	}
	if halfLife <= 0 {
		halfLife = DefaultLongHalfLife
	}
	a.last = a.current.Swap(0)
	a.interval = now.Sub(a.switched)
	rate := float64(a.last) / a.interval.Seconds()
	if !a.known {
		a.average = rate
	} else {
		alpha := -math.Expm1(-math.Ln2 * a.interval.Seconds() / halfLife.Seconds())
		a.average += alpha * (rate - a.average)
	}
	a.switched, a.known = now, true
	return true
}

func (a *Accumulator) Snapshot() Snapshot {
	a.mu.Lock()
	defer a.mu.Unlock()
	return Snapshot{Average: a.average, Last: a.last, Interval: a.interval, Current: a.current.Load(), Switched: a.switched, Known: a.known, Saturated: a.saturated.Load()}
}
func (s Snapshot) LastPerSecond() float64 {
	if !s.Known || s.Interval <= 0 {
		return 0
	}
	return float64(s.Last) / s.Interval.Seconds()
}
func (a *Accumulator) LastPerSecond() float64    { return a.Snapshot().LastPerSecond() }
func (a *Accumulator) AveragePerSecond() float64 { return a.Snapshot().Average }
