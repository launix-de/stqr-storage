// SPDX-License-Identifier: GPL-3.0-only
package server

import "context"

// Encrypted catalog descriptions use schema 4. Every committed member must
// understand that schema before the first such description is published.
func (s *Server) requireEncryptedBucketCompatibility(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.controller == nil {
		return nil
	}
	view := s.currentSystem.Load()
	if view == nil {
		return fail(503, "encrypted bucket membership unavailable")
	}
	for _, member := range view.manifest.Membership.Members {
		if s.issuerProfile(member.ID).ProtocolVersion < 9 {
			return fail(426, "encrypted buckets require protocol 9 on every cluster member")
		}
	}
	if s.currentSystem.Load() != view {
		return fail(503, "encrypted bucket membership changed")
	}
	return ctx.Err()
}
