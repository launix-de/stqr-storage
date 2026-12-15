// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"github.com/launix-de/stqr-storage/client"
)

func (s *Server) requireUserQuotaActivation(ctx context.Context, required ...client.ID) error {
	return s.requireQuotaRevision(ctx, 1, required...)
}
func (s *Server) requireQuotaRevision(ctx context.Context, revision uint16, required ...client.ID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.protocolVersion().semantics(client.UserQuotaSet).Max < revision {
		return fail(426, "user quotas are not supported")
	}
	if s.controller == nil {
		return nil
	}
	view := s.currentSystem.Load()
	if view == nil {
		return fail(503, "user quota membership unavailable")
	}
	// Ordinary activation covers the current membership. A membership change
	// supplies its full actual participant set, including joining members and
	// excluding forced-out peers which cannot participate in that transaction.
	if len(required) == 0 {
		required = membershipIDs(view.manifest.Membership)
	}
	for _, member := range required {
		if s.issuerProfile(member).semantics(client.UserQuotaSet).Max < revision {
			return fail(426, "all members must support the requested user quota revision")
		}
	}
	if s.currentSystem.Load() != view {
		return fail(503, "user quota membership changed")
	}
	return nil
}
func (s *Server) requireUserQuotaCompatibility(ctx context.Context, required ...client.ID) error {
	index, err := s.accountIndex()
	if err != nil {
		return err
	}
	var active bool
	for _, u := range index.image.Users {
		if u.PrefixGroup != "" {
			return s.requireQuotaRevision(ctx, 2, required...)
		}
		active = active || u.PrefixQuota != 0
	}
	if active {
		return s.requireUserQuotaActivation(ctx, required...)
	}
	for _, d := range s.bucketSnapshots() {
		if d.PrefixOwnerID != "" {
			return s.requireUserQuotaActivation(ctx, required...)
		}
	}
	return nil
}
func (s *Server) userQuotaImageNeedsCheckpoint(before *systemView, accounts accountsImage, after []BucketDescription) bool {
	if before == nil {
		for _, u := range accounts.Users {
			if u.PrefixQuota > 0 {
				return true
			}
		}
		return false
	}
	old, err := viewAccounts(before)
	if err != nil {
		return true
	}
	prior := make(map[string]int64, len(old.Users))
	for _, u := range old.Users {
		prior[u.ID] = u.PrefixQuota
	}
	for _, u := range accounts.Users {
		if u.PrefixQuota >= 0 && (u.PrefixQuota > 0 || len(userQuotaMembers(after, u.ID)) > 0) && (prior[u.ID] != u.PrefixQuota || !userDomainMembersEqual(before.descriptions, after, u.ID)) {
			return true
		}
	}
	return false
}
