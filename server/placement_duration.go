// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"cmp"
	"math"
	"slices"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

// Transfers sharing a device or network link are charged serially. An idle
// frame or a few control messages do not measure a device's service rate.
const generationSeconds = 10
const initialRate = 16 << 20

type transferRates struct{ read, write, in, out float64 }

func serviceRate(n float64) float64 {
	if n < 64<<10 {
		return initialRate
	}
	return n
}
func (a transferRates) seconds(bytes uint64, b transferRates, remote bool) float64 {
	rate := min(serviceRate(a.read), serviceRate(b.write))
	if remote {
		rate = min(rate, serviceRate(a.out), serviceRate(b.in))
	}
	return float64(bytes) / rate
}

func (r *rangeManager) transferRates(now time.Time) map[client.ID]transferRates {
	rates := map[client.ID]transferRates{}
	c, release := r.pinPGCatalog()
	defer release()
	if c != nil {
		for _, snap := range c.snapshots {
			r.server.statistics.readSource(snap.Node, snap.BootID, now, func(b *statisticsBook) {
				for _, v := range snap.Volumes {
					speed := transferRates{in: b.link.peak[0], out: b.link.peak[1]}
					if counters := b.volumes[v.ID.String()]; counters != nil {
						speed.read, speed.write = counters.peak[0], counters.peak[1]
					}
					rates[v.ID] = speed
				}
			})
		}
	}
	return rates
}

// A job is a complete family assignment. Never cut a replica set to fit.
// Capacity relief and measured savings compete only after policy repair.
type placementJob struct {
	index            int
	resources        []client.ID
	mandatory        bool
	benefit, seconds float64
	split            bool
}

func (j placementJob) density() float64 {
	if j.seconds == 0 {
		return math.Inf(1)
	}
	return j.benefit / j.seconds
}
func (m *placementTargetMap) pack(jobs []placementJob) []placementJob {
	slices.SortFunc(jobs, func(a, b placementJob) int {
		if a.mandatory != b.mandatory {
			if a.mandatory {
				return -1
			}
			return 1
		}
		if order := cmp.Compare(b.density(), a.density()); order != 0 {
			return order
		}
		return cmp.Compare(a.index, b.index)
	})
	chosen := jobs[:0]
	// A range larger than an empty budget is ineligible for the move queue.
	// Prepare all such ranges of the highest priority in a single map-only pass.
	for _, j := range jobs {
		if j.mandatory != jobs[0].mandatory {
			break
		}
		if j.split || j.seconds > generationSeconds {
			j.split = true
			chosen = append(chosen, j)
		}
	}
	if len(chosen) > 0 {
		return chosen
	}
	busy := map[client.ID]float64{}
	for _, j := range jobs {
		if j.split {
			m.partial = true
			continue
		}
		// Include each participating medium and both remote links.
		// Unknown jobs share a conservative serial budget.
		if len(j.resources) == 0 {
			j.resources = []client.ID{{}}
		}
		var start float64
		for _, id := range j.resources {
			start = max(start, busy[id])
		}
		end := start + j.seconds
		if end > generationSeconds {
			m.partial = true
			continue
		}
		for _, id := range j.resources {
			busy[id] = end
		}
		m.seconds = max(m.seconds, end)
		chosen = append(chosen, j)
	}
	return chosen
}
