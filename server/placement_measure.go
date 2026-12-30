// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Live RAM accounting estimates are inputs for optimization, never authority
// for PREPARE. The existing executor always measures/reserves the actual move.
type placementMeasurement struct {
	near         client.ID
	localRate    float64
	load         uint8
	cost         uint64
	retained     map[volume.ID]uint64
	growth       float64
	estimateOnly bool
	reset        client.ID
	read, write  float64
}

func (r *rangeManager) measuredPlacementWithGrowth(shape placementShape, entry client.RangeEntry) (placementMeasurement, bool) {
	before, ok := r.server.routingPatch(volume.ID(shape.bucket), volume.ObjectID(shape.start))
	if !ok {
		return placementMeasurement{}, false
	}
	measurement := placementMeasurement{retained: make(map[volume.ID]uint64), estimateOnly: true}
	cost, _, _, err := r.placementCostTotals(before, entry, measurement.retained)
	if err != nil {
		return placementMeasurement{}, false
	}
	measurement.cost = cost
	now := time.Now()
	for _, disk := range slices.SortedFunc(maps.Keys(measurement.retained), func(a, b volume.ID) int { return bytes.Compare(a[:], b[:]) }) {
		measurement.growth += r.server.statistics.allocationGrowth(shape.bucket, disk, now, measurement.retained[disk])
	}
	return measurement, true
}

// Physical allocations belong to exactly one namespace. Inherited logical
// bytes never enter the capacity or move budget a second time.
func (r *rangeManager) familyMeasurement(members []placementShape, image *placementImage, work *placementWorkload, remote map[rangeMetricKey]placementMeasurement) (placementMeasurement, bool) {
	var total placementMeasurement
	for i, shape := range members {
		key := rangeMetricKey{shape.bucket, shape.start, shape.bits}
		m, ok := remote[key]
		if !ok && image != nil {
			entry, found := image.lookup(shape.bucket, shape.start)
			if !found {
				continue
			}
			if len(entry.Locations) == 0 || entry.Locations[0].Node != r.node || entry.PrefixBits > shape.bits {
				return placementMeasurement{}, false
			}
			entry.Start, entry.PrefixBits = shape.start, shape.bits
			m, ok = r.measuredPlacementWithGrowth(shape, entry)
			m.read, m.write = r.measuredWorkload(shape, image)
		}
		if !ok {
			return placementMeasurement{}, false
		}
		work.Read += m.read
		work.Write += m.write
		if i == 0 {
			total = m
			if len(members) > 1 {
				total.retained = maps.Clone(m.retained)
			}
			continue
		}
		if total.retained == nil {
			total.retained = make(map[volume.ID]uint64)
		}
		total.cost = addCapacity(total.cost, m.cost)
		total.growth += m.growth
		for disk, n := range m.retained {
			total.retained[disk] = addCapacity(total.retained[disk], n)
		}
	}
	return total, true
}

func branch(id client.ObjectID, bits uint16) byte {
	return (id[bits/8] >> (7 - bits%8)) & 1
}

// Propose at most one bisection per generation. Never refine an unbound
// recovery cohort or a disposable read copy.
func loadCandidates(load uint8, x placementShape, row client.RangeEntry) (client.RangeEntry, client.RangeEntry, bool) {
	if load&(loadStorage|loadNetwork) == 0 || x.bits >= 256 || x.copies < 1 || len(row.Locations) != x.copies || hasReadCopy(row.Locations) || row.Locations[0].Volume == (client.ID{}) || row.Runtime != (client.ID{}) {
		return client.RangeEntry{}, client.RangeEntry{}, false
	}
	left, right, err := client.SplitRange(row)
	return left, right, err == nil
}

// For speculative halves report the last completed publisher interval.
// A long-term average starting at zero can hide a saturated new writer for
// days. No observation here advances the statistics clock.
func (r *rangeManager) measuredWorkload(x placementShape, image *placementImage) (float64, float64) {
	if x.bits > 0 {
		if row, ok := image.lookup(x.bucket, x.start); ok && row.PrefixBits+1 == x.bits {
			if value, ok := r.metrics.Load(rangeMetricKey{x.bucket, row.Start, row.PrefixBits}); ok {
				m := value.(*rangeMetric)
				m.mu.Lock()
				defer m.mu.Unlock()
				frame := m.traffic[0].Snapshot()
				if frame.Known && frame.Interval > 0 && time.Since(frame.Switched) < rangeIdle && m.active.Load() != 0 {
					i := branch(x.start, row.PrefixBits)
					return m.splitRead[i], m.splitWrite[i]
				}
			}
			return 0, 0
		}
	}
	return r.rangeWorkload(rangeMetricKey{x.bucket, x.start, x.bits})
}

// A COW family contributes one aggregate workload per half. Missing
// evidence for any member leaves the incumbent intact.
func (r *rangeManager) writeHalves(family []placementShape, row client.RangeEntry, image *placementImage, remote map[rangeMetricKey]placementMeasurement) ([]placementShape, []placementShape) {
	var load uint8
	for _, x := range family {
		load |= remote[rangeMetricKey{x.bucket, x.start, x.bits}].load
	}
	left, right, ok := loadCandidates(load, family[0], row)
	if !ok || load&loadStorage == 0 || family[0].bits != 0 {
		return nil, nil
	}
	var halves [2][]placementShape
	var read, write float64
	for i, part := range [2]client.RangeEntry{left, right} {
		for _, x := range family {
			x.bits, x.start = part.PrefixBits, part.Start
			halves[i] = append(halves[i], x)
		}
		var w placementWorkload
		m, ok := r.familyMeasurement(halves[i], image, &w, remote)
		if !ok || m.cost == 0 || w.Write <= 0 {
			return nil, nil
		}
		read += w.Read
		write += w.Write
	}
	if write <= read {
		return nil, nil
	}
	return halves[0], halves[1]
}

const minimumSplitBytes = 1 << 20

// Compare the unchanged map, a direct copy and the discounted value of a
// smaller copy. Only the first bit is observed. Deeper cuts are projections,
// never permission to copy without new measurements in a later generation.
func readBenefit(x placementShape, row client.RangeEntry, remote map[rangeMetricKey]placementMeasurement, to placementResource, move uint64, seconds float64) (float64, bool) {
	if move == 0 || x.bits >= 256 {
		return 0, false
	}
	m := remote[rangeMetricKey{x.bucket, x.start, x.bits}]
	left, right, err := client.SplitRange(row)
	if err != nil {
		return 0, false
	}
	var saved [2]float64
	var size [2]uint64
	for i, part := range []client.RangeEntry{left, right} {
		w, ok := remote[rangeMetricKey{x.bucket, part.Start, part.PrefixBits}]
		if !ok {
			return 0, false
		}
		// Unknown locality gives no network savings. A client on the current
		// primary should not be sent over the network to relieve local IO.
		if m.load&loadStorage != 0 {
			saved[i] = w.read / 2
		}
		if m.near == to.Node {
			saved[i] += m.localRate * w.read / math.Max(1, m.read+m.write)
		} else if m.near == row.Locations[0].Node {
			saved[i] -= m.localRate * w.read / math.Max(1, m.read+m.write) / 2
		}
		saved[i] = max(0, saved[i]-w.write) * 30
		size[i] = w.cost
	}
	hot := 0
	if saved[1] > saved[0] {
		hot = 1
	}
	// Charge source, destination and wire plus marginal squared occupancy.
	cost := func(n uint64) float64 {
		used := float64(subtractCapacity(to.Capacity, to.Free))
		return float64(n) * (3 + (2*used+float64(n))/math.Max(1, float64(to.Capacity))) * (1 + placementBalanceHigh)
	}
	direct := 0.0
	if x.bits > 0 && move <= to.Free && seconds <= generationSeconds {
		direct = max(0, saved[0]+saved[1]-cost(move))
	}
	if move > minimumSplitBytes && saved[hot] > 3*saved[1-hot] && size[hot] > 0 && size[hot] < move {
		value := saved[hot]
		for depth, n := 1, size[hot]; depth <= 8 && int(x.bits)+depth <= 256; depth, n = depth+1, n/2 {
			if n <= to.Free && seconds*float64(n)/float64(move) <= generationSeconds {
				gain := value - cost(n) - float64(depth*(64<<10))
				if gain > direct {
					return gain, true
				}
			}
			if n <= minimumSplitBytes {
				break
			}
			value *= .8 * saved[hot] / (saved[0] + saved[1])
		}
	}
	if x.bits > 0 && seconds > generationSeconds && saved[0]+saved[1] > cost(move) {
		return saved[0] + saved[1] - cost(move), true
	}
	return direct, false
}
func (r *rangeManager) placementLocality(x placementShape) (client.ID, float64) {
	if raw, ok := r.metrics.Load(rangeMetricKey{x.bucket, x.start, x.bits}); ok {
		m := raw.(*rangeMetric)
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.active.Load() != 0 {
			return m.near, m.localRate
		}
	}
	return client.ID{}, 0
}
func eForShape(e client.RangeEntry, x placementShape) client.RangeEntry {
	e.Start, e.PrefixBits = x.start, x.bits
	return e
}
func sampleParts(x placementShape, e client.RangeEntry, load uint8) []placementShape {
	if x.copies == 0 {
		x.copies = 1
	}
	parts := []placementShape{x}
	if left, right, ok := loadCandidates(load, x, eForShape(e, x)); ok {
		for _, half := range []client.RangeEntry{left, right} {
			parts = append(parts, placementShape{x.bucket, half.Start, half.PrefixBits, x.copies})
		}
	}
	return parts
}
