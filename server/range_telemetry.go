// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"math"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/decay"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/volume"
)

type rangeMetricKey struct {
	bucket client.ID
	start  client.ObjectID
	bits   uint16
}
type rangeMetric struct {
	// Lifetime totals exist only for the cumulative peer wire schema. Local
	// rates consume event amounts directly, never total-minus-previous deltas.
	read, write atomic.Uint64
	active      atomic.Int64
	mu          sync.Mutex
	born        time.Time
	started     bool
	traffic     [2]decay.Accumulator
}

// Range telemetry is advisory. Keep snapshots comfortably below the existing
// wire count/byte limits even when hundreds of thousands of ranges are active.
// sync.Map iteration changes the sample; local optimizer counters remain whole.
const maxRangeTelemetry = 4096

func (b *Bucket) recordRangeTraffic(p principal, id volume.ObjectID, read, write uint64) {
	if p.internalCoordination || b.server == nil || b.server.scopes == nil || p.cowInternal || p.ClusterPeer || read == 0 && write == 0 {
		return
	}
	r := b.server.scopes
	image := b.server.placement.Load()
	if image == nil {
		return
	}
	key, ok := image.metricKey(client.ID(b.ID()), client.ObjectID(id))
	if !ok {
		return
	}
	now := time.Now()
	value, exists := r.metrics.Load(key)
	if !exists {
		value, _ = r.metrics.LoadOrStore(key, newRangeMetric(now))
	}
	m := value.(*rangeMetric)
	m.addTraffic(read, write)
	m.active.Store(now.UnixNano())
}

func newRangeMetric(now time.Time) *rangeMetric {
	return &rangeMetric{born: now}
}

func (m *rangeMetric) addTraffic(read, write uint64) {
	if read != 0 {
		m.read.Add(read)
	}
	if write != 0 {
		m.write.Add(write)
	}
	for i, amount := range [2]uint64{read, write} {
		if amount == 0 {
			continue
		}
		if amount <= math.MaxInt64 {
			m.traffic[i].Add(int64(amount))
			continue
		}
		// An unrepresentable amount invalidates the shared rate, never wraps
		// into negative traffic. Only this invalid-input path takes the sample
		// lock, preventing a Tick between the two saturating additions.
		m.mu.Lock()
		m.traffic[i].Add(math.MaxInt64)
		m.traffic[i].Add(1)
		m.mu.Unlock()
	}
}

// Range aggregates are sampled by the existing node publisher, never a planner.
func (r *rangeManager) sampleRangeStatistics(now time.Time, halfLife time.Duration) {
	r.metrics.Range(func(_, v any) bool { v.(*rangeMetric).sample(now, halfLife); return true })
}
func (m *rangeMetric) sample(now time.Time, halfLife time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.started {
		start := m.born
		if start.IsZero() {
			start = now
		}
		// Establish the actual producer lifetime only from the publisher. The
		// first Tick preserves every event already added before this baseline.
		for i := range m.traffic {
			m.traffic[i].Tick(start, halfLife)
		}
		m.started = true
	}
	if now.Sub(m.traffic[0].Snapshot().Switched) < time.Second {
		return
	}
	for i := range m.traffic {
		m.traffic[i].Tick(now, halfLife)
	}
}
func (r *rangeManager) rangeWorkload(key rangeMetricKey) (float64, float64) {
	value, ok := r.metrics.Load(key)
	if !ok {
		return 0, 0
	}
	return value.(*rangeMetric).workload()
}
func (m *rangeMetric) workload() (read, write float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if sample := m.traffic[0].Snapshot(); sample.Known && !sample.Saturated {
		read = sample.Average
	}
	if sample := m.traffic[1].Snapshot(); sample.Known && !sample.Saturated {
		write = sample.Average
	}
	return
}

func (r *rangeManager) collectRangeTelemetry(snap *client.StatsSnapshot) {
	_ = r.collectRangeTelemetryMetadata(nil, snap)
}
func (r *rangeManager) collectRangeTelemetryMetadata(ctx context.Context, snap *client.StatsSnapshot) error {
	image := r.server.placement.Load()
	if image == nil {
		return nil
	}
	var memoryErr error
	var current *memorybudget.Credit
	defer func() {
		if current != nil {
			current.Release()
		}
	}()
	r.metrics.Range(func(k, v any) bool {
		key, m := k.(rangeMetricKey), v.(*rangeMetric)
		entry, ok := image.lookup(key.bucket, key.start)
		if !ok || entry.Start != key.start || entry.PrefixBits != key.bits {
			r.metrics.Delete(key)
			return true
		}
		var local *client.Location
		for i := range entry.Locations {
			if entry.Locations[i].Node == r.node {
				local = &entry.Locations[i]
				break
			}
		}
		if local == nil {
			r.metrics.Delete(key)
			return true
		}
		// The existing wire schema requires a concrete volume. Cohort traffic is
		// still used locally by the optimizer; do not invent a volume assignment
		// or disconnect older peers by publishing Volume=0.
		if local.Volume == (client.ID{}) {
			return true
		}
		// Keep cumulative counters, but do not push permanently idle rows every
		// three seconds. Cold ranges have no invented traffic measurements.
		if time.Now().UnixNano()-m.active.Load() > int64(30*time.Second) {
			return true
		}
		if len(snap.Ranges) >= maxRangeTelemetry {
			return true
		}
		if len(snap.Ranges) == cap(snap.Ranges) {
			size := min(maxRangeTelemetry, max(1, cap(snap.Ranges)*2))
			var nextCredit *memorybudget.Credit
			if ctx != nil {
				var ok bool
				nextCredit, ok = r.server.reserveOperationMemory(ctx, uint64(size)*uint64(reflect.TypeFor[client.RangeStats]().Size())+128)
				if !ok {
					memoryErr = fail(503, "range metadata memory is busy; retry")
					return false
				}
			}
			next := make([]client.RangeStats, len(snap.Ranges), size)
			copy(next, snap.Ranges)
			snap.Ranges = next
			if current != nil {
				current.Release()
			}
			current = nextCredit
		}
		snap.Ranges = append(snap.Ranges, client.RangeStats{Bucket: key.bucket, Start: key.start, PrefixBits: key.bits, Volume: local.Volume, Role: local.Role, State: entry.State, ActualClass: local.Class, RuntimeID: entry.Runtime, OwnerEpoch: entry.OwnerEpoch, IO: client.IOStats{LogicalReadBytes: m.read.Load(), LogicalWriteBytes: m.write.Load()}})
		return true
	})
	if memoryErr == nil && current != nil {
		memoryErr = r.server.retainOperationCredit(ctx, current)
		current = nil
	}
	return memoryErr
}
