// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"fmt"
	"os"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Linux /sys/block/*/stat. Keep a baseline only while a local range is active.
// Device queueing time includes mmap page faults and deferred writeback.
type diskFrame struct {
	at                          time.Time
	ops, sectors, latency, busy uint64
}

func readDiskFrame(path string, now time.Time) diskFrame {
	b, err := os.ReadFile(path + "/stat")
	if err != nil {
		return diskFrame{}
	}
	var rd, wr, rs, ws, rt, wt, busy, ignore uint64
	if _, err = fmt.Sscan(string(b), &rd, &ignore, &rs, &rt, &wr, &ignore, &ws, &wt, &ignore, &busy); err != nil {
		return diskFrame{}
	}
	return diskFrame{now, rd + wr, rs + ws, rt + wt, busy}
}

func (d diskFrame) pressure(prev diskFrame) time.Duration {
	elapsed := d.at.Sub(prev.at)
	if elapsed < dashboardRateInterval || elapsed > 2*dashboardRateInterval || d.ops <= prev.ops || d.sectors <= prev.sectors || d.latency < prev.latency || d.busy < prev.busy {
		return 0
	}
	// Neither a lone delayed completion nor a fast burst is sustained pressure.
	ops := d.ops - prev.ops
	if ops >= 8 && ((d.latency-prev.latency)/ops >= 25 || d.busy-prev.busy >= uint64(elapsed.Milliseconds())*9/10) {
		return elapsed
	}
	return 0
}

func (s *Server) sampleDisks(now time.Time, volumes []client.VolumeStats) {
	p := &s.ioPriority
	p.diskMu.Lock()
	defer p.diskMu.Unlock()
	image := s.placement.Load()
	paths := map[client.ID]string{}
	next := map[string]diskFrame{}
	active := map[volume.ID]time.Duration{}
	missing := map[volume.ID]bool{}
	if image != nil {
		s.scopes.activeMetrics.Range(func(key, value any) bool {
			if value.(*rangeMetric).active.Load() < now.Add(-dashboardRateInterval).UnixNano() {
				return true
			}
			k := key.(rangeMetricKey)
			_, loc := s.scopes.metricLocation(image, k)
			if loc == nil {
				return true
			}
			path, ok := paths[loc.Volume]
			if !ok {
				for _, v := range volumes {
					if v.ID == loc.Volume && (v.Class == uint8(volume.HDD) || v.Class == uint8(volume.SSD)) && v.Path != "" {
						path = localMedium(v.Path)
						break
					}
				}
				paths[loc.Volume] = path
			}
			if path == "" {
				missing[volume.ID(k.bucket)] = true
				return true
			}
			d, ok := next[path]
			if !ok {
				d = readDiskFrame(path, now)
				next[path] = d
			}
			bucket := volume.ID(k.bucket)
			prev := p.disks[path]
			if d.at.IsZero() || prev.at.IsZero() || d.ops < prev.ops || d.sectors < prev.sectors || d.latency < prev.latency || d.busy < prev.busy {
				missing[bucket] = true
			} else {
				active[bucket] = max(active[bucket], d.pressure(prev))
			}
			return true
		})
	}
	p.disks = next
	// An unavailable active medium cannot prove a cooldown. A valid
	// saturation on another medium still counts.
	if len(missing) > 0 {
		p.loadMu.Lock()
		for id := range missing {
			if w := p.queues[loadSource{id, loadDisk}]; w != nil && active[id] == 0 {
				w.queueSample = time.Time{}
			}
		}
		p.loadMu.Unlock()
	}
	for id, delay := range active {
		if delay > 0 {
			p.recordDelay(id, loadDisk, delay)
		}
	}
}
