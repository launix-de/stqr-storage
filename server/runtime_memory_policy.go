// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding/json"

	"github.com/launix-de/stqr-storage/client"
)

// maxram is a cluster-wide percentage, not a node byte count or RAM-volume
// quota. Only the ALL-approved manifest is authoritative after join. Each node
// derives its own finite budget (minimum 16 MiB, maximum 50% of physical RAM).
func setBundleMaxRAM(bundle *systemBundle, percent uint64) error {
	if percent > 50 {
		return fail(400, "maxram percentage exceeds 50")
	}
	var manifest systemManifest
	if err := json.Unmarshal(bundle.Objects[bundle.Root], &manifest); err != nil {
		return err
	}
	manifest.MaxRAMPercent = percent
	raw, err := json.Marshal(manifest)
	if err == nil {
		bundle.Root = bundle.add(raw)
	}
	return err
}

func (s *Server) executeMemoryPolicy(m client.Message, actor principal) ([]byte, int, error, bool) {
	d := client.Decoder{B: m.Body}
	raw := d.Text()
	if err := d.Done(); err != nil {
		return nil, 0, fail(400, "invalid configuration message"), true
	}
	var patch map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &patch); err != nil {
		return nil, 0, fail(400, "expected a configuration field object"), true
	}
	value, exists := patch["maxram"]
	if !exists {
		return nil, 0, nil, false
	}
	if m.Kind != client.Request || len(patch) != 1 || string(value) == "null" {
		return nil, 0, fail(400, "maxram is a cluster setting; submit it separately as a request"), true
	}
	var requested uint64
	if err := json.Unmarshal(value, &requested); err != nil || requested > 50 {
		return nil, 0, fail(400, "maxram must be a percentage between 1 and 50 (0 selects 25)"), true
	}
	ctx := s.ctx
	if actor.requestContext != nil {
		ctx = actor.requestContext
	}
	if err := s.updateClusterMaxRAM(ctx, actor, requested); err != nil {
		return nil, 0, err, true
	}
	view, err := s.configViewMetadata(ctx)
	if err != nil {
		return nil, 0, err, true
	}
	data, err := s.metadataJSON(ctx, view)
	return data, 200, err, true
}

func (s *Server) updateClusterMaxRAM(ctx context.Context, actor principal, requested uint64) error {
	if requested > 50 {
		return fail(400, "maxram must be a percentage between 1 and 50 (0 selects 25)")
	}
	c := s.controller
	if c == nil {
		return fail(503, "cluster administration is not ready")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.joinRequested.Load() {
		return fail(503, "node is joining another cluster")
	}
	if _, err := c.resume(ctx); err != nil {
		return err
	}
	_, _, err := c.change(ctx, nil, func() (*adminDraft, error) {
		// Authorization and preview capture share the existing administration
		// cut. No storage handle, stripe or metadata mutex spans peer waits.
		s.opMu.Lock()
		if err := s.requireAdmin(actor); err != nil {
			s.opMu.Unlock()
			return nil, err
		}
		if s.forceFrozen() || s.clusterPaused() {
			s.opMu.Unlock()
			return nil, fail(503, "cluster administration is paused")
		}
		preview, err := s.newAdminPreview()
		s.opMu.Unlock()
		if err != nil {
			return nil, err
		}
		draft := &adminDraft{server: preview, status: 200}
		if requested == 0 {
			requested = 25
		}
		draft.maxRAMPercent = &requested
		return draft, nil
	})
	return err
}
