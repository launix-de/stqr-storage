// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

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

// A peer's Path is never a local filesystem capability. Peers do not
// advertise block topology, so conservatively share one HDD traffic budget
// per peer. Admission, growth, quotas and copy costs remain per volume.
func placementMedia(local client.ID, destinations []rangeDestination) []int {
	type key struct {
		node client.ID
		disk string
	}
	first := map[key]int{}
	media := make([]int, len(destinations))
	for i, d := range destinations {
		media[i] = i
		if d.volume.Class == uint8(volume.RAM) || d.volume.Class == uint8(volume.RAMCache) {
			continue
		}
		disk := ""
		if d.node == local && d.volume.Path != "" {
			disk = localMedium(d.volume.Path)
		}
		if disk == "" && d.volume.Class != uint8(volume.HDD) {
			continue
		}
		k := key{d.node, disk}
		if id, ok := first[k]; ok {
			media[i] = id
		} else {
			first[k] = i
		}
	}
	return media
}
