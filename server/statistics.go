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
	if !c.started || total < c.previous || total-c.previous > math.MaxInt64 {
		c.previous, c.started = total, true
		c.window = decay.Accumulator{}
		c.window.Tick(now, halfLife)
		return
	}
	c.window.Add(int64(total - c.previous))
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
}

type statisticsIOCounters struct {
	traffic     []statisticsCounter
	logicalOnly bool
	// Only volume rows need configured placement forecasts. Dashboard traffic
	// always keeps its independent, explicitly labelled seven-day mean.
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
}
func (c *statisticsIOCounters) observePlacement(now time.Time, io client.IOStats, halfLife time.Duration) {
	if c.placement == nil {
		c.placement = new([2]statisticsCounter)
	}
	for i, total := range [2]uint64{io.PhysicalReadBytes, io.PhysicalWriteBytes} {
		c.placement[i].observe(now, total, true, halfLife)
	}
}
func (c *statisticsIOCounters) rates() dashboardIORates {
	if len(c.traffic) == 0 {
		return dashboardIORates{}
	}
	if c.logicalOnly {
		return dashboardIORates{LogicalRead: c.traffic[0].rate(), LogicalWrite: c.traffic[1].rate()}
	}
	return dashboardIORates{c.traffic[0].rate(), c.traffic[1].rate(), c.traffic[2].rate(), c.traffic[3].rate()}
}

// A book is one source incarnation. Only the existing statistics publisher
// advances it; readers, subscriptions, admin pages and placement never tick it.
type statisticsBook struct {
	mu                      sync.Mutex
	node, boot              client.ID
	sequence                uint64
	observed                time.Time
	received                time.Time
	peers                   map[client.ID]*statisticsBook
	io, userIO              statisticsIOCounters
	volumes, buckets, users map[string]*statisticsIOCounters
}

func observeStatisticsEntities(records map[string]*statisticsIOCounters, totals map[string]client.IOStats, now time.Time, logicalOnly bool, placementHalfLives ...time.Duration) map[string]*statisticsIOCounters {
	if records == nil {
		records = make(map[string]*statisticsIOCounters, len(totals))
	}
	for id, io := range totals {
		c := records[id]
		if c == nil {
			c = &statisticsIOCounters{logicalOnly: logicalOnly}
			records[id] = c
		}
		c.observe(now, io)
		if len(placementHalfLives) > 0 {
			c.observePlacement(now, io, placementHalfLives[0])
		}
	}
	for id := range records {
		if _, ok := totals[id]; !ok {
			delete(records, id)
		}
	}
	return records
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
		// Reset in place under the book lock, never copy its mutex.
		b.node, b.boot, b.observed = snap.Node, snap.BootID, time.Time{}
		b.sequence = 0
		b.io, b.userIO = statisticsIOCounters{}, statisticsIOCounters{}
		b.volumes, b.buckets, b.users = nil, nil, nil
	}
	if !b.observed.IsZero() && (now.Sub(b.observed) < dashboardRateInterval || snap.Sequence != 0 && snap.Sequence <= b.sequence) {
		return false
	}
	b.observed, b.received = now, time.Now()
	b.sequence = snap.Sequence
	users := readUsers()
	b.io.observe(now, snap.IO)
	volumes := make(map[string]client.IOStats, len(snap.Volumes))
	for _, v := range snap.Volumes {
		volumes[v.ID.String()] = v.IO
	}
	buckets := make(map[string]client.IOStats, len(snap.Buckets))
	for _, v := range snap.Buckets {
		buckets[v.ID.String()] = v.IO
	}
	b.volumes = observeStatisticsEntities(b.volumes, volumes, now, false, halfLife)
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
	if sampled && s.scopes != nil {
		s.scopes.sampleRangeStatistics(time.Unix(0, int64(snap.CapturedUnixNS)), halfLife)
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

// A completed publisher frame, not a planner observation. Known distinguishes
// measured zero traffic from missing, reset, saturated or stale observations.
// Storage access includes mmap/RAM and migration; it is not device saturation.
type placementVolumeSample struct {
	Node, Boot  client.ID
	Sequence    uint64
	Captured    time.Time
	Read, Write dashboardRatePair
	Known       bool
}

func (b *statisticsBook) volumeSample(node, boot, id client.ID, now time.Time) placementVolumeSample {
	b.mu.Lock()
	if node != b.node {
		source := b.peers[node]
		b.mu.Unlock()
		if source == nil {
			return placementVolumeSample{}
		}
		return source.volumeSample(node, boot, id, now)
	}
	defer b.mu.Unlock()
	if boot != b.boot || b.observed.IsZero() || now.Before(b.received) || now.Sub(b.received) >= 10*time.Second {
		return placementVolumeSample{}
	}
	if c := b.volumes[id.String()]; c != nil && c.placement != nil {
		read, write := c.placement[0].rate(), c.placement[1].rate()
		if read != nil && write != nil {
			return placementVolumeSample{Node: b.node, Boot: b.boot, Sequence: b.sequence,
				Captured: b.observed, Read: *read, Write: *write, Known: true}
		}
	}
	return placementVolumeSample{}
}

func (b *statisticsBook) volumeForecast(node, boot, id client.ID, now time.Time) (read, write float64) {
	frame := b.volumeSample(node, boot, id, now)
	return frame.Read.Average, frame.Write.Average
}
