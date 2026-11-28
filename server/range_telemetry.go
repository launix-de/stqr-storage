// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type rangeMetricKey struct {
	bucket client.ID
	start  client.ObjectID
	bits   uint16
}
type rangeMetric struct {
	read, write atomic.Uint64
	active      atomic.Int64
	mu          sync.Mutex
	traffic     [2]statisticsCounter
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
	m.read.Add(read)
	m.write.Add(write)
	m.active.Store(now.UnixNano())
}

func newRangeMetric(now time.Time) *rangeMetric {
	m := &rangeMetric{}
	for i := range m.traffic {
		m.traffic[i].observe(now, 0, false)
	}
	return m
}

// Range aggregates are sampled by the existing node publisher, never a planner.
func (r *rangeManager) sampleRangeStatistics(now time.Time, halfLife time.Duration) {
	r.metrics.Range(func(_, v any) bool { v.(*rangeMetric).sample(now, halfLife); return true })
}
func (m *rangeMetric) sample(now time.Time, halfLife time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.traffic[0].started {
		m.traffic[0].observe(now, m.read.Load(), false, halfLife)
		m.traffic[1].observe(now, m.write.Load(), false, halfLife)
		return
	}
	if now.Sub(m.traffic[0].window.Snapshot().Switched) < time.Second {
		return
	}
	for i, total := range [2]uint64{m.read.Load(), m.write.Load()} {
		c := &m.traffic[i]
		c.observe(now, total, true, halfLife)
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
	if pair := m.traffic[0].rate(); pair != nil {
		read = pair.Average
	}
	if pair := m.traffic[1].rate(); pair != nil {
		write = pair.Average
	}
	return
}

func (r *rangeManager) collectRangeTelemetry(snap *client.StatsSnapshot) {
	image := r.server.placement.Load()
	if image == nil {
		return
	}
	r.measurements.Range(func(k, v any) bool {
		key := k.(rangeMetricKey)
		entry, ok := image.lookup(key.bucket, key.start)
		if !ok || entry.Start != key.start || entry.PrefixBits != key.bits || len(entry.Locations) == 0 || entry.Locations[0].Node != r.node {
			r.measurements.Delete(key)
		}
		return true
	})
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
		snap.Ranges = append(snap.Ranges, client.RangeStats{Bucket: key.bucket, Start: key.start, PrefixBits: key.bits, Volume: local.Volume, Role: local.Role, State: entry.State, ActualClass: local.Class, RuntimeID: entry.Runtime, OwnerEpoch: entry.OwnerEpoch, IO: client.IOStats{LogicalReadBytes: m.read.Load(), LogicalWriteBytes: m.write.Load()}})
		return true
	})
}
