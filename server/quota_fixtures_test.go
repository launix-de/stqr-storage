// SPDX-License-Identifier: GPL-3.0-only
package server

// Count each pinned range on its primary, including imported values. Replica
// copies belong to physical usage only. Inherited bytes need a separate proof.
func (b *Bucket) pinnedLogicalUsage() (uint64, bool, error) {
	if b.server.storageWarming.Load() {
		return 0, true, b.server.storageUnavailable()
	}
	return b.pinnedLogicalUsageReady()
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

func userDomainMembersEqual(before, after []BucketDescription, owner string) bool {
	a, b := userQuotaMembers(before, owner), userQuotaMembers(after, owner)
	if len(a) != len(b) {
		return false
	}
	// Reuse the validated RAM topology proofs: a direct-edge comparison would
	// miss an upstream parent/link change outside this account's owned set.
	// Directed child-only edits do not change a member's logical read view;
	// legacy graphs retain the existing conservative component proof.
	beforeTopology, afterTopology := buildCowTopology(before), buildCowTopology(after)
	if beforeTopology.err != nil || afterTopology.err != nil {
		return false
	}
	prior := make(map[string]BucketDescription, len(a))
	for _, d := range a {
		prior[d.ID] = d
	}
	for _, d := range b {
		old, ok := prior[d.ID]
		if !ok || old.Policy.PlacementGroup != d.Policy.PlacementGroup || old.Policy.PlacementMaskVersion != d.Policy.PlacementMaskVersion {
			return false
		}
		id, err := bucketID(d.ID)
		if err != nil {
			return false
		}
		beforeProof, beforeErr := beforeTopology.logicalReadProof(id)
		afterProof, afterErr := afterTopology.logicalReadProof(id)
		if beforeErr != nil || afterErr != nil || beforeProof != afterProof {
			return false
		}
	}
	return true
}
