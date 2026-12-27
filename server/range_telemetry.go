// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"math"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
	"weak"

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
type rangeFrame struct {
	at       time.Time
	halfLife time.Duration
	image    weak.Pointer[placementImage]
}

const rangeIdle = 30 * time.Second

type rangeMetric struct {
	clients   map[client.ID]uint64
	near      client.ID
	localRate float64
	// Lifetime totals exist only for the cumulative peer wire schema. Local
	// rates consume event amounts directly, never total-minus-previous deltas.
	read, write atomic.Uint64
	active      atomic.Int64
	mu          sync.Mutex
	born        time.Time
	started     bool
	traffic     [2]decay.Accumulator
	// One lookahead bit per leaf. A split starts fresh measurements on both children.
	halves     [2]struct{ read, write atomic.Uint64 }
	splitRead  [2]float64
	splitWrite [2]float64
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
	r.recordMetric(key, m, now, read, write)
	if p.connection != nil && p.connection.clientNode != (client.ID{}) {
		id := p.connection.clientNode
		m.mu.Lock()
		if m.clients == nil {
			m.clients = map[client.ID]uint64{}
		}
		// Price one avoided network round trip as 4 KiB of traffic.
		m.clients[id] = addCapacity(m.clients[id], addCapacity(4096, addCapacity(read, write)))
		m.mu.Unlock()
	}
	if key.bits < 256 {
		half := &m.halves[branch(client.ObjectID(id), key.bits)]
		if read != 0 {
			half.read.Add(read)
		}
		if write != 0 {
			half.write.Add(write)
		}
	}
}

func (r *rangeManager) recordMetric(key rangeMetricKey, m *rangeMetric, now time.Time, read, write uint64) {
	// Close idle time at the last publisher boundary before adding new events.
	if now.UnixNano()-m.active.Load() > int64(rangeIdle) {
		if f := r.metricFrame.Load(); f != nil && f.at.After(m.born) {
			m.sample(f.at, f.halfLife)
		}
	}
	m.addTraffic(read, write)
	if m.active.Swap(now.UnixNano()) == 0 {
		r.activeMetrics.Store(key, m)
	}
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
	var image *placementImage
	if r.server != nil {
		image = r.server.placement.Load()
	}
	frame := &rangeFrame{now, halfLife, weak.Make(image)}
	prev := r.metricFrame.Swap(frame)
	// Prune obsolete counters only on placement changes. Never pin an old map.
	if image != nil && (prev == nil || prev.image != frame.image) {
		r.metrics.Range(func(k, v any) bool {
			if _, loc := r.metricLocation(image, k.(rangeMetricKey)); loc == nil {
				r.metrics.CompareAndDelete(k, v)
				r.activeMetrics.CompareAndDelete(k, v)
			}
			return true
		})
	}
	r.activeMetrics.Range(func(k, v any) bool {
		m := v.(*rangeMetric)
		last := m.active.Load()
		m.sample(now, halfLife)
		if now.UnixNano()-last > int64(rangeIdle) {
			// Remove before clearing the timestamp. A racing producer either
			// re-enqueues itself (observed zero) or makes this CAS fail.
			r.activeMetrics.CompareAndDelete(k, v)
			if !m.active.CompareAndSwap(last, 0) && m.active.Load() != 0 {
				r.activeMetrics.LoadOrStore(k, v)
			}
		}
		return true
	})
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
	frame := m.traffic[1].Snapshot()
	if frame.Known && frame.Interval > 0 {
		m.near, m.localRate = client.ID{}, 0
		for id, n := range m.clients {
			rate := float64(n) / frame.Interval.Seconds()
			if rate > m.localRate || rate == m.localRate && bytes.Compare(id[:], m.near[:]) < 0 {
				m.near, m.localRate = id, rate
			}
		}
		clear(m.clients)
		for i := range m.halves {
			m.splitRead[i] = float64(m.halves[i].read.Swap(0)) / frame.Interval.Seconds()
			m.splitWrite[i] = float64(m.halves[i].write.Swap(0)) / frame.Interval.Seconds()
		}
	}
}
func (r *rangeManager) rangeWorkload(key rangeMetricKey) (float64, float64) {
	value, ok := r.metrics.Load(key)
	if !ok {
		return 0, 0
	}
	return value.(*rangeMetric).workloadAt(r.metricFrame.Load())
}
func (m *rangeMetric) workloadAt(f *rangeFrame) (read, write float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	first := m.traffic[0].Snapshot()
	if first.Known && !first.Saturated {
		read = first.Average
	}
	if sample := m.traffic[1].Snapshot(); sample.Known && !sample.Saturated {
		write = sample.Average
	}
	if f != nil && first.Known && f.at.After(first.Switched) && m.active.Load() == 0 {
		factor := math.Exp2(-float64(f.at.Sub(first.Switched)) / float64(f.halfLife))
		read, write = read*factor, write*factor
	}
	return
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
	r.activeMetrics.Range(func(k, v any) bool {
		key, m := k.(rangeMetricKey), v.(*rangeMetric)
		entry, local := r.metricLocation(image, key)
		// The existing wire schema requires a concrete volume. Cohort traffic is
		// still used locally by the optimizer; do not invent a volume assignment
		// or disconnect older peers by publishing Volume=0.
		if local == nil || local.Volume == (client.ID{}) {
			return true
		}
		// Keep cumulative counters, but do not push permanently idle rows every
		// three seconds. Cold ranges have no invented traffic measurements.
		if time.Now().UnixNano()-m.active.Load() > int64(rangeIdle) {
			return true
		}
		if len(snap.Ranges) >= maxRangeTelemetry {
			return false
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

func (r *rangeManager) metricLocation(image *placementImage, key rangeMetricKey) (client.RangeEntry, *client.Location) {
	entry, ok := image.lookup(key.bucket, key.start)
	if ok && entry.Start == key.start && entry.PrefixBits == key.bits {
		for i := range entry.Locations {
			if entry.Locations[i].Node == r.node {
				return entry, &entry.Locations[i]
			}
		}
	}
	return entry, nil
}
