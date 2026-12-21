// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"math"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/internal/decay"
)

func TestRangeTelemetryAddsEventsBeforePublisherWithoutWireDelta(t *testing.T) {
	start := time.Unix(100, 0)
	m := newRangeMetric(start)
	m.addTraffic(100, 200)
	before := m.traffic[0].Snapshot()
	if before.Current != 100 || before.Known || !before.Switched.IsZero() || m.started {
		t.Fatal("producer bypassed Add or sampled its own clock", before, m.started)
	}
	// These lifetime-only fields serve the cumulative wire schema. Altering one
	// cannot reset/reconstruct the independent direct event stream.
	m.read.Store(90000)
	m.write.Store(math.MaxUint64)
	m.sample(start.Add(10*time.Second), decay.DefaultLongHalfLife)
	r, w := m.workload()
	want := 10 * (1 - math.Exp2(-10/decay.DefaultLongHalfLife.Seconds()))
	if math.Abs(r-want) > 1e-10 || math.Abs(w-2*want) > 1e-10 || m.traffic[0].LastPerSecond() != 10 || m.traffic[1].LastPerSecond() != 20 {
		t.Fatal("local mean derived from wire totals", r, w)
	}
	// Activity expiry only trims wire telemetry. Publisher sampling must still
	// close an idle range interval and decay the local mean.
	var ranges rangeManager
	ranges.metrics.Store(rangeMetricKey{}, m)
	ranges.activeMetrics.Store(rangeMetricKey{}, m)
	ranges.sampleRangeStatistics(start.Add(10*time.Second+decay.DefaultLongHalfLife), decay.DefaultLongHalfLife)
	if idle := m.traffic[0].Snapshot(); idle.Last != 0 || math.Abs(idle.Average-r/2) > 1e-10 {
		t.Fatal("publisher filtered an inactive range", idle)
	}
	m.addTraffic(30, 60)
	last := m.traffic[0].Snapshot()
	for i := 0; i < 100; i++ {
		m.workload()
	}
	m.sample(start.Add(decay.DefaultLongHalfLife+10500*time.Millisecond), time.Minute)
	m.sample(start.Add(-time.Second), time.Minute)
	after := m.traffic[0].Snapshot()
	if after.Switched != last.Switched || after.Last != last.Last || after.Current != 30 {
		t.Fatal("reader/short/backwards frame consumed events", last, after)
	}
}
func TestRangeTelemetryDirectAddAndTickConserveConcurrentEvents(t *testing.T) {
	start := time.Unix(100, 0)
	m := newRangeMetric(start)
	var wg sync.WaitGroup
	const writers, each = 8, 2000
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < each; j++ {
				m.addTraffic(1, 2)
				if j%31 == 0 {
					runtime.Gosched()
				}
			}
		}()
	}
	var read, write int64
	for i := 1; i <= 64; i++ {
		m.sample(start.Add(time.Duration(i)*time.Second), time.Minute)
		read += m.traffic[0].Snapshot().Last
		write += m.traffic[1].Snapshot().Last
		runtime.Gosched()
	}
	wg.Wait()
	m.sample(start.Add(1000*time.Second), time.Minute)
	read += m.traffic[0].Snapshot().Last
	write += m.traffic[1].Snapshot().Last
	if read != writers*each || write != 2*writers*each || m.traffic[0].Snapshot().Current != 0 || m.traffic[1].Snapshot().Current != 0 {
		t.Fatal("events lost/duplicated across Tick", read, write, m.traffic[0].Snapshot(), m.traffic[1].Snapshot())
	}
	if m.read.Load() != writers*each || m.write.Load() != 2*writers*each {
		t.Fatal("wire lifetime totals changed")
	}
}
func TestRangeTelemetryDirectZeroFutureAndSaturation(t *testing.T) {
	start := time.Unix(100, 0)
	m := newRangeMetric(start)
	m.sample(start.Add(3*time.Second), time.Minute)
	if sample := m.traffic[0].Snapshot(); !sample.Known || sample.Average != 0 {
		t.Fatal("idle completed frame must be known zero", sample)
	}
	future := newRangeMetric(start)
	future.addTraffic(100, 0)
	future.sample(start.Add(-time.Second), time.Minute)
	if sample := future.traffic[0].Snapshot(); sample.Known || sample.Current != 100 {
		t.Fatal("future baseline consumed pending events", sample)
	}
	future.sample(start.Add(10*time.Second), time.Minute)
	if r, _ := future.workload(); math.Abs(r-10*(1-math.Exp2(-10.0/60))) > 1e-10 {
		t.Fatal(r)
	}
	oversized := newRangeMetric(start)
	oversized.addTraffic(math.MaxUint64, 0)
	oversized.sample(start.Add(3*time.Second), time.Minute)
	if sample := oversized.traffic[0].Snapshot(); !sample.Saturated || sample.Last < 0 {
		t.Fatal("oversized unsigned amount wrapped", sample)
	}
	if r, _ := oversized.workload(); r != 0 {
		t.Fatal("saturated rate reported as valid", r)
	}
}

func (m *rangeMetric) workload() (float64, float64) { return m.workloadAt(nil) }

func TestRangeIdleDoesNotVisitColdCounters(t *testing.T) {
	var r rangeManager
	key := rangeMetricKey{}
	start := time.Unix(100, 0)
	m := newRangeMetric(start)
	r.metrics.Store(key, m)
	r.recordMetric(key, m, start, 600, 300)
	at := start.Add(time.Minute)
	r.sampleRangeStatistics(at, time.Minute)
	if _, ok := r.activeMetrics.Load(key); ok {
		t.Fatal("cold range still scheduled")
	}
	r.sampleRangeStatistics(at.Add(time.Minute), time.Minute)
	if m.traffic[0].Snapshot().Switched != at {
		t.Fatal("idle publisher ticked cold counter")
	}
	if a, b := r.rangeWorkload(key); a != 2.5 || b != 1.25 {
		t.Fatal("lazy decay", a, b)
	}
	r.recordMetric(key, m, at.Add(61*time.Second), 600, 300)
	r.sampleRangeStatistics(at.Add(2*time.Minute), time.Minute)
	if a, b := r.rangeWorkload(key); a != 6.25 || b != 3.125 {
		t.Fatal("reactivation", a, b)
	}
}
