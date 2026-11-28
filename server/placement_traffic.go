// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"time"
)

// Planning reads the same completed source-bound measurements as the dashboard;
// a generation never derives deltas, advances a clock or maintains private rates.
func (r *rangeManager) placementBackground(destinations []rangeDestination) ([]float64, []float64, []float64) {
	read, write, growth := make([]float64, len(destinations)), make([]float64, len(destinations)), make([]float64, len(destinations))
	catalog := r.pgCatalog.Load()
	if catalog == nil {
		return read, write, growth
	}
	boots := make(map[client.ID]client.ID, len(catalog.snapshots))
	for _, snapshot := range catalog.snapshots {
		boots[snapshot.Node] = snapshot.BootID
	}
	now := time.Now()
	for i, d := range destinations {
		if boot, ok := boots[d.node]; ok {
			read[i], write[i] = r.server.statistics.volumeForecast(d.node, boot, d.volume.ID, now)
			growth[i] = r.server.statistics.volumeGrowthForecast(d.node, boot, d.volume.ID, now)
		}
	}
	return read, write, growth
}
