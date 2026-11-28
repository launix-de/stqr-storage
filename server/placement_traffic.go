// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"time"
)

// Planning reads the same completed source-bound measurements as the dashboard;
// a generation never derives deltas, advances a clock or maintains private rates.
func (r *rangeManager) placementBackground(destinations []rangeDestination) ([]float64, []float64) {
	read, write, _ := r.placementBackgroundKnown(destinations)
	return read, write
}

// Unknown is not idle: only rank a required solution when all of its resource
// measurements are current. Lack of telemetry never delays the baseline move.
func (r *rangeManager) placementBackgroundKnown(destinations []rangeDestination) ([]float64, []float64, bool) {
	read, write := make([]float64, len(destinations)), make([]float64, len(destinations))
	catalog := r.pgCatalog.Load()
	if catalog == nil {
		return read, write, false
	}
	boots := make(map[client.ID]client.ID, len(catalog.snapshots))
	for _, snapshot := range catalog.snapshots {
		boots[snapshot.Node] = snapshot.BootID
	}
	now := time.Now()
	known := true
	for i, d := range destinations {
		if d.volume.ID == (client.ID{}) {
			continue
		} // virtual unbound cohort
		boot, ok := boots[d.node]
		if !ok {
			known = false
			continue
		}
		frame := r.server.statistics.volumeSample(d.node, boot, d.volume.ID, now)
		if !frame.Known {
			known = false
			continue
		}
		read[i], write[i] = frame.Read.Average, frame.Write.Average
	}
	return read, write, known
}
