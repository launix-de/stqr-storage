// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"slices"
)

// Each leaf of the common refinement is a single demand. A missing CUR
// contributes no allocation and no owner. An unavailable owner still has a row.
func (r *rangeManager) placementShapes(group string, ds []BucketDescription, image *placementImage, hints []rangePressure, policies *placementGroupImage) ([]placementShape, []client.RangeEntry, map[client.ID]BucketDescription, []int) {
	byID := make(map[client.ID]BucketDescription, len(ds))
	graph, err := cowGraphDescriptions(ds)
	if err != nil {
		return nil, nil, nil, nil
	}
	var ids []client.ID
	for _, d := range ds {
		if d.DeletionComplete || d.ID == systemBucket.String() {
			continue
		}
		id := client.ID(newVolumeID(d.ID))
		if id == (client.ID{}) || d.Policy.PlacementGroup != group || byID[id].ID != "" {
			return nil, nil, nil, nil
		}
		byID[id] = d
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b client.ID) int { return bytes.Compare(a[:], b[:]) })
	var widths []int
	var shapes []placementShape
	var current []client.RangeEntry
	seen := map[client.ID]bool{}
	for _, id := range ids {
		if seen[id] {
			continue
		}
		family := graph.component(volume.ID(id))
		leaves := map[client.ObjectID]uint16{{}: 0}
		copies := 1
		for _, v := range family {
			k := client.ID(v)
			if byID[k].ID == "" {
				return nil, nil, nil, nil
			}
			seen[k] = true
			copies = max(copies, r.replicaRemovalCount(quotaPolicy(byID[k]), policies))
			for _, row := range image.bucketEntries(k) {
				leaves[row.Start] = max(leaves[row.Start], row.PrefixBits)
			}
		}
		// Split only along a blocked key. A single record is indivisible.
		// Counts and bytes come from the owner's incremental range accounting.
		if copies == 1 {
			for _, h := range hints {
				if !slices.Contains(family, h.bucket) || h.records < 2 {
					continue
				}
				row, ok := image.lookup(client.ID(h.bucket), client.ObjectID(h.object))
				if !ok || len(row.Locations) != 1 || row.OwnerEpoch != h.epoch {
					continue
				}
				for n := h.bytes; row.PrefixBits < 256; n = (n + 1) / 2 {
					left, right, e := client.SplitRange(row)
					if e != nil {
						break
					}
					leaves[left.Start] = max(leaves[left.Start], left.PrefixBits)
					leaves[right.Start] = max(leaves[right.Start], right.PrefixBits)
					if n <= 8<<20 {
						break
					}
					row = left
					if bytes.Compare(h.object[:], right.Start[:]) >= 0 {
						row = right
					}
				}
				break
			}
		}
		starts := make([]client.ObjectID, 0, len(leaves))
		for start := range leaves {
			starts = append(starts, start)
		}
		slices.SortFunc(starts, func(a, b client.ObjectID) int { return bytes.Compare(a[:], b[:]) })
		for _, start := range starts {
			widths = append(widths, len(family))
			for _, v := range family {
				k := client.ID(v)
				row, ok := image.lookup(k, start)
				if ok && (len(row.Locations) == 0 || row.State != 0) {
					return nil, nil, nil, nil
				}
				row.Start, row.PrefixBits = start, leaves[start]
				shapes = append(shapes, placementShape{k, start, row.PrefixBits, copies})
				current = append(current, row)
			}
		}
	}
	return shapes, current, byID, widths
}

// Compact the parallel solver inputs in place. Prefer a real incumbent to
// a newly attached empty clone when computing the movement objective.
func planCOWComponents(shapes []placementShape, cur []client.RangeEntry, required []bool, widths []int) [][]placementShape {
	var families [][]placementShape
	i := 0
	for _, width := range widths {
		start := i
		best := start
		mandatory := false
		for i < start+width {
			if len(cur[best].Locations) == 0 && len(cur[i].Locations) > 0 {
				best = i
			}
			mandatory = mandatory || required[i] || !slices.Equal(cur[i].Locations, cur[start].Locations)
			i++
		}
		family := slices.Clone(shapes[start:i])
		family[0], family[best-start] = family[best-start], family[0]
		j := len(families)
		shapes[j], cur[j], required[j] = family[0], cur[best], mandatory
		families = append(families, family)
	}
	return families
}
