// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"time"
)

func (r *rangeManager) placementBackground(destinations []rangeDestination) ([]float64, []float64, []float64) {
	read, write, growth, _ := r.placementBackgroundForecastKnown(destinations)
	return read, write, growth
}
func (r *rangeManager) placementBackgroundKnown(destinations []rangeDestination) ([]float64, []float64, bool) {
	read, write, _, known := r.placementBackgroundForecastKnown(destinations)
	return read, write, known
}

// Unknown is not idle. Missing measurements never delay mandatory repair.
func (r *rangeManager) placementBackgroundForecastKnown(destinations []rangeDestination) ([]float64, []float64, []float64, bool) {
	read, write, growth := make([]float64, len(destinations)), make([]float64, len(destinations)), make([]float64, len(destinations))
	catalog, releaseCatalog := r.pinPGCatalog()
	defer releaseCatalog()
	if catalog == nil {
		return read, write, growth, false
	}
	boots := make(map[client.ID]client.ID, len(catalog.snapshots))
	for _, snapshot := range catalog.snapshots {
		boots[snapshot.Node] = snapshot.BootID
	}
	now, known := time.Now(), true
	for i, d := range destinations {
		if d.volume.ID == (client.ID{}) {
			continue
		}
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
		growth[i] = r.server.statistics.volumeGrowthForecast(d.node, boot, d.volume.ID, now)
	}
	return read, write, growth, known
}
