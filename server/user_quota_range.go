// SPDX-License-Identifier: GPL-3.0-only
package server

// Finite account quotas are activated by ALL with UserQuotaSet capability on
// every member. Without that committed domain retain the legacy READY meaning;
// an unlimited prefix alone must not change mixed-version handoff semantics.
func (s *Server) requiresUserQuotaLogicalHandoff(d BucketDescription) bool {
	if d.PrefixOwnerID == "" || d.State == BucketDeleting || d.DeletionComplete {
		return false
	}
	a := findQuota(s.currentSystem.Load(), userQuotaDomain(d.PrefixOwnerID))
	return a != nil && a.Accounting == userQuotaAccounting
}
