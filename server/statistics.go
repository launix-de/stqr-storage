// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"math"
	"sync"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/decay"
)

const dashboardRateInterval = 3 * time.Second

// Existing producers retain their byte-exact lifetime counters. This adapter
// submits their integer deltas to the shared accumulator once per frame, without
// adding work to an object operation or maintaining per-object histories.
type statisticsCounter struct {
	previous uint64
	started  bool
	window   decay.Accumulator
}

func (c *statisticsCounter) observe(now time.Time, total uint64, tick bool, halfLives ...time.Duration) {
	halfLife := decay.DefaultLongHalfLife
	if len(halfLives) > 0 {
		halfLife = halfLives[0]
	}
	c.observeChange(now, total, tick, halfLife, false)
}

// Gauges contribute only measured positive growth. Shrinkage advances the
// baseline and contributes zero; it is not a producer reset or a negative write.
func (c *statisticsCounter) observeGrowth(now time.Time, total uint64, halfLife time.Duration) {
	c.observeChange(now, total, true, halfLife, true)
}
func (c *statisticsCounter) observeChange(now time.Time, total uint64, tick bool, halfLife time.Duration, positiveOnly bool) {
	delta := subtractCapacity(total, c.previous)
	if !c.started || !positiveOnly && total < c.previous || delta > math.MaxInt64 {
		c.previous, c.started = total, true
		c.window = decay.Accumulator{}
		c.window.Tick(now, halfLife)
		return
	}
	c.window.Add(int64(delta))
	c.previous = total
	if tick {
		c.window.Tick(now, halfLife)
	}
}

type dashboardRatePair struct {
	Last    float64 `json:"last"`
	Average float64 `json:"average"`
}

func (c *statisticsCounter) rate() *dashboardRatePair {
	s := c.window.Snapshot()
	if !s.Known || s.Saturated {
		return nil
	}
	return &dashboardRatePair{Last: s.LastPerSecond(), Average: s.Average}
}

type dashboardIORates struct {
	Read         *dashboardRatePair `json:"read"`
	Write        *dashboardRatePair `json:"write"`
	LogicalRead  *dashboardRatePair `json:"logicalRead"`
	LogicalWrite *dashboardRatePair `json:"logicalWrite"`
	Errors       *dashboardRatePair `json:"errors"`
}

type statisticsIOCounters struct {
	traffic     []statisticsCounter
	errors      statisticsCounter
	logicalOnly bool
	// Only volume rows need configured placement forecasts. Dashboard traffic
	// always keeps its independent, explicitly labelled seven-day mean.
	peak      [2]float64
	placement *[2]statisticsCounter
}

func (c *statisticsIOCounters) observe(now time.Time, io client.IOStats) {
	totals := [4]uint64{io.PhysicalReadBytes, io.PhysicalWriteBytes, io.LogicalReadBytes, io.LogicalWriteBytes}
	values := totals[:]
	if c.logicalOnly {
		values = values[2:]
	}
	if c.traffic == nil {
		c.traffic = make([]statisticsCounter, len(values))
	}
	for i, total := range values {
		c.traffic[i].observe(now, total, true)
	}
	if !c.logicalOnly {
		c.errors.observe(now, io.Errors, true)
	}
}
func (c *statisticsIOCounters) observePlacement(now time.Time, io client.IOStats, halfLife time.Duration) {
	if c.placement == nil {
		c.placement = new([2]statisticsCounter)
	}
	for i, total := range [2]uint64{io.PhysicalReadBytes, io.PhysicalWriteBytes} {
		c.placement[i].observe(now, total, true, halfLife)
		if sample := c.placement[i].rate(); sample != nil {
			c.peak[i] = max(c.peak[i], sample.Last)
		}
	}
}
func (c *statisticsIOCounters) rates() dashboardIORates {
	if len(c.traffic) == 0 {
		return dashboardIORates{}
	}
	if c.logicalOnly {
		return dashboardIORates{LogicalRead: c.traffic[0].rate(), LogicalWrite: c.traffic[1].rate()}
	}
	return dashboardIORates{Read: c.traffic[0].rate(), Write: c.traffic[1].rate(), LogicalRead: c.traffic[2].rate(), LogicalWrite: c.traffic[3].rate(), Errors: c.errors.rate()}
}

// A book is one source incarnation. Only the existing statistics publisher
// advances it; readers, subscriptions, admin pages and placement never tick it.
type statisticsBook struct {
	mu         sync.Mutex
	node, boot client.ID
	sequence   uint64
	observed   time.Time
	received   time.Time

	peers                   map[client.ID]*statisticsBook
	io, userIO, link        statisticsIOCounters
	volumes, buckets, users map[string]*statisticsIOCounters
	volumeGrowth            map[string]*statisticsCounter
	allocations             map[statisticsAllocationKey]*statisticsCounter
	moveNS, moveCount       decay.Accumulator
}

// One keyed update/prune path for every aggregate dimension.
func observeStatisticsRecords[K comparable, C any, T any](records map[K]*C, totals map[K]T, observe func(*C, T)) map[K]*C {
	if records == nil {
		records = make(map[K]*C, len(totals))
	}
	for key, total := range totals {
		record := records[key]
		if record == nil {
			record = new(C)
			records[key] = record
		}
		observe(record, total)
	}
	for key := range records {
		if _, ok := totals[key]; !ok {
			delete(records, key)
		}
	}
	return records
}
func observeStatisticsEntities(records map[string]*statisticsIOCounters, totals map[string]client.IOStats, now time.Time, logicalOnly bool, placementHalfLives ...time.Duration) map[string]*statisticsIOCounters {
	return observeStatisticsRecords(records, totals, func(c *statisticsIOCounters, io client.IOStats) {
		c.logicalOnly = logicalOnly
		c.observe(now, io)
		if len(placementHalfLives) > 0 {
			c.observePlacement(now, io, placementHalfLives[0])
		}
	})
}

func (b *statisticsBook) observe(snap client.StatsSnapshot, users map[string]client.IOStats, halfLives ...time.Duration) {
	b.observeSnapshot(snap, func() map[string]client.IOStats { return users }, halfLives...)
}

func (b *statisticsBook) observeSnapshot(snap client.StatsSnapshot, readUsers func() map[string]client.IOStats, halfLives ...time.Duration) bool {
	halfLife := defaultPlacementStatsHalfLife
	if len(halfLives) > 0 && halfLives[0] > 0 {
		halfLife = halfLives[0]
	}
	if snap.CapturedUnixNS > math.MaxInt64 {
		return false
	}
	now := time.Unix(0, int64(snap.CapturedUnixNS))
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.node != snap.Node || b.boot != snap.BootID {
		if !b.observed.IsZero() {
			b.moveNS, b.moveCount = decay.Accumulator{}, decay.Accumulator{}
		}
		// Reset in place under the book lock, never copy its mutex.
		b.node, b.boot, b.observed = snap.Node, snap.BootID, time.Time{}
		b.sequence = 0
		b.link = statisticsIOCounters{}
		b.io, b.userIO = statisticsIOCounters{}, statisticsIOCounters{}
		b.volumes, b.buckets, b.users = nil, nil, nil
		b.volumeGrowth, b.allocations = nil, nil
	}
	if !b.observed.IsZero() && (now.Sub(b.observed) < dashboardRateInterval || snap.Sequence != 0 && snap.Sequence <= b.sequence) {
		return false
	}
	b.observed, b.received = now, time.Now()
	b.sequence = snap.Sequence
	users := readUsers()
	b.io.observe(now, snap.IO)
	b.link.observePlacement(now, client.IOStats{PhysicalReadBytes: snap.NetReadBytes, PhysicalWriteBytes: snap.NetWriteBytes}, halfLife)
	volumes := make(map[string]client.IOStats, len(snap.Volumes))
	growth := make(map[string]uint64, len(snap.Volumes))
	for _, v := range snap.Volumes {
		volumes[v.ID.String()] = v.IO
		growth[v.ID.String()] = v.AllocatedPhysical
	}
	buckets := make(map[string]client.IOStats, len(snap.Buckets))
	for _, v := range snap.Buckets {
		buckets[v.ID.String()] = v.IO
	}
	b.volumes = observeStatisticsEntities(b.volumes, volumes, now, false, halfLife)
	b.volumeGrowth = observeGrowthEntities(b.volumeGrowth, growth, now, halfLife)
	b.moveNS.Tick(now, halfLife)
	b.moveCount.Tick(now, halfLife)
	b.buckets = observeStatisticsEntities(b.buckets, buckets, now, false)
	b.users = observeStatisticsEntities(b.users, users, now, true)
	var total client.IOStats
	for _, io := range users {
		total.LogicalReadBytes = addCapacity(total.LogicalReadBytes, io.LogicalReadBytes)
		total.LogicalWriteBytes = addCapacity(total.LogicalWriteBytes, io.LogicalWriteBytes)
	}
	b.userIO.logicalOnly = true
	b.userIO.observe(now, total)
	return true
}

// Only the existing local statistics publisher advances this observation.
// One full frame of aggregate admission delay means at least one foreground
// request queued on average. A single stall cannot establish sustained load.
type loadWindow struct {
	queueSample, queueSince, coolSince time.Time
	overloaded                         bool
	delay                              time.Duration
}

func (r *loadWindow) observeQueueDelay(now time.Time, delay time.Duration) bool {
	elapsed := now.Sub(r.queueSample)
	r.queueSample = now
	if elapsed < dashboardRateInterval || elapsed > 2*dashboardRateInterval || delay < elapsed {
		r.queueSince = time.Time{}
	} else if r.queueSince.IsZero() {
		r.queueSince = now.Add(-elapsed)
	}
	return !r.queueSince.IsZero() && now.Sub(r.queueSince) >= placementBalanceDwell && now.Add(-elapsed).Sub(r.queueSince) < placementBalanceDwell
}

// Local publication and received peer frames are the only sampling owners.
func (s *Server) observeStatistics(snap client.StatsSnapshot) {
	// Read configuration before the book lock; neither forecasts nor dashboard
	// readers acquire configuration locks or advance measurement clocks.
	halfLife := s.placementStatsHalfLife()
	sampled := s.statistics.observeSnapshot(snap, func() map[string]client.IOStats {
		users := make(map[string]client.IOStats)
		if accounts := s.accounts.Load(); accounts != nil {
			for _, user := range accounts.image.Users {
				read, write := s.userTraffic(user.ID)
				users[user.ID] = client.IOStats{LogicalReadBytes: read, LogicalWriteBytes: write}
			}
		}
		return users
	}, halfLife)
	if sampled {
		s.statistics.observeAllocationGrowth(time.Unix(0, int64(snap.CapturedUnixNS)), s.quotaUsage.Load(), halfLife)
	}
	if sampled && s.scopes != nil {
		now := time.Unix(0, int64(snap.CapturedUnixNS))
		s.scopes.sampleRangeStatistics(now, halfLife)
		s.sampleDisks(now, snap.Volumes)
		s.sampleLoad(now)
	}
}

func (b *statisticsBook) observePeer(snap client.StatsSnapshot, halfLives ...time.Duration) {
	b.mu.Lock()
	if b.peers == nil {
		b.peers = make(map[client.ID]*statisticsBook)
	}
	source := b.peers[snap.Node]
	if source == nil {
		source = &statisticsBook{}
		b.peers[snap.Node] = source
	}
	b.mu.Unlock()
	source.observe(snap, nil, halfLives...)
}

// All planning consumers share the same source/boot/freshness check.
func (b *statisticsBook) readSource(node, boot client.ID, now time.Time, read func(*statisticsBook)) bool {
	b.mu.Lock()
	if node != b.node {
		source := b.peers[node]
		b.mu.Unlock()
		return source != nil && source.readSource(node, boot, now, read)
	}
	defer b.mu.Unlock()
	if boot != b.boot || b.observed.IsZero() || now.Before(b.received) || now.Sub(b.received) >= 10*time.Second {
		return false
	}
	read(b)
	return true
}

// Known distinguishes an observed idle frame from absent or stale telemetry.
type placementVolumeSample struct {
	Node, Boot  client.ID
	Sequence    uint64
	Captured    time.Time
	Read, Write dashboardRatePair
	Known       bool
}

func (b *statisticsBook) volumeSample(node, boot, id client.ID, now time.Time) (frame placementVolumeSample) {
	b.readSource(node, boot, now, func(source *statisticsBook) {
		if c := source.volumes[id.String()]; c != nil && c.placement != nil {
			read, write := c.placement[0].rate(), c.placement[1].rate()
			if read != nil && write != nil {
				frame = placementVolumeSample{Node: node, Boot: boot, Sequence: source.sequence, Captured: source.observed, Read: *read, Write: *write, Known: true}
			}
		}
	})
	return
}
