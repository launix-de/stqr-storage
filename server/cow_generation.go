// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"encoding/json"
	"slices"

	"github.com/launix-de/stqr-storage/client"
)

// Use the control decision number as a sparse generation clock. Only a
// decision changing this scope's maps or dependencies advances its clock.
// Legacy catalogs have only the last clone cut and the enclosing sequence.
func (s *Server) logicalGeneration(d BucketDescription) uint64 {
	if view := s.currentSystem.Load(); view != nil {
		g, ok := view.manifest.ScopeGenerations[d.Policy.PlacementGroup]
		if !ok {
			g = view.manifest.Sequence
		}
		return max(g, d.COWGeneration)
	}
	return d.COWGeneration
}

// Compare content references after CUR and NEXT have both been assembled.
// This covers recovery and promotion as well as a new solver result. Progress
// within an already published move never rewrites these references.
func (c *clusterController) attachScopeGenerations(b *systemBundle, ds []BucketDescription) error {
	var m systemManifest
	if err := decodeControlRecord(b.Objects[b.Root], &m); err != nil {
		return err
	}
	m.ScopeGenerations = scopeGenerations(c.server.currentSystem.Load(), m, ds)
	raw, err := json.Marshal(m)
	if err == nil {
		b.Root = b.add(raw)
	}
	return err
}

func scopeGenerations(v *systemView, m systemManifest, ds []BucketDescription) map[string]uint64 {
	var old systemManifest
	prior := map[string]*BucketDescription{}
	if v != nil {
		old = v.manifest
		for i := range v.descriptions {
			d := &v.descriptions[i]
			prior[d.ID] = d
		}
	}
	refs := make(map[client.ID]systemMapRef, len(old.Maps))
	for _, r := range old.Maps {
		refs[r.Bucket] = r
	}
	changed := make(map[client.ID]bool)
	for _, r := range m.Maps {
		was := refs[r.Bucket]
		changed[r.Bucket] = was.Object != r.Object ||
			(was.Next == nil) != (r.Next == nil) ||
			was.Next != nil && *was.Next != *r.Next
	}
	generations := map[string]uint64{}
	for _, d := range ds {
		if d.ID == systemBucket.String() {
			continue
		}
		group := d.Policy.PlacementGroup
		was := prior[d.ID]
		if was != nil && was.Policy.PlacementGroup != group {
			generations[was.Policy.PlacementGroup] = m.Sequence
		}
		if was == nil || changed[client.ID(newVolumeID(d.ID))] ||
			was.DeletionComplete != d.DeletionComplete || was.Policy.PlacementGroup != group ||
			!slices.Equal(was.ClonePeers, d.ClonePeers) {
			generations[group] = m.Sequence
		} else if _, ok := generations[group]; !ok {
			g, ok := old.ScopeGenerations[group]
			if !ok {
				g = old.Sequence
			}
			generations[group] = g
		}
	}
	return generations
}
