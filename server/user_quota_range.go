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

// Both finite domains require the same inherited byte count at READY and
// when applying the decision to the local usage counter.
func (s *Server) requiresLogicalHandoff(d BucketDescription) bool {
	return !d.Policy.Limits.Unlimited && d.Policy.Limits.Accounting == "logical" || s.requiresUserQuotaLogicalHandoff(d)
}
