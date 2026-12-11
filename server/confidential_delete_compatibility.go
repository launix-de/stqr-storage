// SPDX-License-Identifier: GPL-3.0-only
package server

import "context"

// Schema 5 is a durable deletion obligation. An older member must never
// acknowledge cleanup without performing the requested overwrite.
func (s *Server) requireConfidentialDeleteCompatibility(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.controller == nil {
		return nil
	}
	view := s.currentSystem.Load()
	if view == nil {
		return fail(503, "confidential deletion membership unavailable")
	}
	for _, member := range view.manifest.Membership.Members {
		if s.issuerProfile(member.ID).ProtocolVersion < 10 {
			return fail(426, "confidential deletion requires protocol 10 on every cluster member")
		}
	}
	if s.currentSystem.Load() != view {
		return fail(503, "confidential deletion membership changed")
	}
	return ctx.Err()
}
