// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"crypto/sha256"
	"encoding/json"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"math"
)

const userQuotaAccounting = "user-logical"

// A domain is a quota-ledger key, not a bucket or an object namespace. Its
// authority is the account plus creator-bound bucket membership in the same
// ALL-committed system image. The existing journal/epoch/grant protocol is reused.
func userQuotaDomain(owner string) client.ID {
	sum := sha256.Sum256([]byte("STQR account logical quota v1\x00" + owner))
	var id client.ID
	copy(id[:], sum[:16])
	return id
}
func userQuotaAccount(image accountsImage, domain client.ID) (account, bool) {
	for _, u := range image.Users {
		if userQuotaDomain(u.ID) == domain {
			return u, true
		}
	}
	return account{}, false
}
func viewAccounts(view *systemView) (accountsImage, error) {
	var image accountsImage
	if view == nil {
		return image, fail(503, "account quota view unavailable")
	}
	if err := json.Unmarshal(view.accounts, &image); err != nil {
		return image, err
	}
	return image, nil
}
func (s *Server) quotaDomainAccount(domain client.ID) (account, bool) {
	index, err := s.accountIndex()
	if err != nil {
		return account{}, false
	}
	i, ok := index.byQuotaDomain[domain]
	if !ok {
		return account{}, false
	}
	return index.image.Users[i], true
}
func userQuotaMembers(descriptions []BucketDescription, owner string) []BucketDescription {
	var out []BucketDescription
	for _, d := range descriptions {
		if d.PrefixOwnerID == owner && d.State != BucketDeleting && !d.DeletionComplete && d.ID != userQuotaDomain(owner).String() {
			out = append(out, d)
		}
	}
	return out
}
func (s *Server) quotaDomainUsage(domain client.ID) (uint64, error) {
	if u, ok := s.quotaDomainAccount(domain); ok {
		return s.userQuotaCommittedAndPending(u.ID)
	}
	b, err := s.Bucket(volume.ID(domain))
	if err != nil {
		return 0, err
	}
	return b.accountedUsage()
}
func (s *Server) validateUserQuotaLimit(owner string, limit int64) error {
	if limit < -1 {
		return client.ErrRange
	}
	if limit == -1 {
		return nil
	}
	used, err := s.userQuotaUsage(owner)
	if err != nil {
		return err
	}
	if used > uint64(limit) {
		return fail(409, "user quota is below existing logical usage")
	}
	return nil
}
func checkedUserQuotaSum(total, n uint64) (uint64, error) {
	if n > math.MaxUint64-total {
		return 0, volume.ErrRange
	}
	return total + n, nil
}

func (s *Server) quotaClaimFreezesBucket(claim controlClaim, bucket client.ID) bool {
	if claim.Exclusion != nil || hasControlNode(claim.FrozenBuckets, bucket) {
		return true
	}
	image := s.quotaPolicies.Load()
	if image == nil {
		return false
	}
	domain, ok := image.prefixDomains[bucket]
	return ok && hasControlNode(claim.FrozenBuckets, domain)
}
func isUserQuotaDescription(d BucketDescription) bool {
	return d.PrefixOwnerID != "" && d.ID == userQuotaDomain(d.PrefixOwnerID).String()
}
func userQuotaDescriptions(accounts accountsImage, descriptions []BucketDescription) ([]BucketDescription, error) {
	out := append([]BucketDescription(nil), descriptions...)
	real := make(map[string]bool, len(descriptions))
	for _, d := range descriptions {
		real[d.ID] = true
	}
	for _, u := range accounts.Users {
		if u.PrefixQuota < 0 || u.PrefixQuota == 0 && len(userQuotaMembers(descriptions, u.ID)) == 0 {
			continue
		}
		domain := userQuotaDomain(u.ID)
		if real[domain.String()] {
			return nil, fail(409, "bucket ID collides with account quota domain")
		}
		p := DefaultBucketPolicy()
		p.PlacementGroup = ""
		p.Limits.Unlimited = false
		p.Limits.Absolute = uint64(u.PrefixQuota)
		p.Limits.Accounting = "logical"
		out = append(out, BucketDescription{ID: domain.String(), PrefixOwnerID: u.ID, Policy: p})
	}
	return out, nil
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

func userQuotaDemandObject(bucket volume.ID, object volume.ObjectID) volume.ObjectID {
	sum := sha256.New()
	sum.Write(bucket[:])
	sum.Write(object[:])
	var out volume.ObjectID
	copy(out[:], sum.Sum(nil))
	return out
}
func (s *Server) admitUserQuota(d BucketDescription, object volume.ObjectID, old, next uint64) error {
	if d.PrefixOwnerID == "" || next <= old {
		return nil
	}
	owner, err := s.findAccountID(d.PrefixOwnerID)
	if err != nil {
		return fail(503, "user quota owner unavailable")
	}
	if owner.PrefixQuota < 0 {
		return nil
	}
	if owner.PrefixQuota == 0 {
		return &prepublicationQuotaFull{}
	}
	used, err := s.userQuotaCommittedAndPending(owner.ID)
	if err != nil {
		return err
	}
	limit := uint64(owner.PrefixQuota)
	domain := userQuotaDomain(owner.ID)
	if s.controller != nil {
		limit, err = s.quotaAllowance(domain)
		if err != nil {
			return err
		}
	}
	growth := next - old
	if used > limit || growth > limit-used {
		if used >= uint64(owner.PrefixQuota) || growth > uint64(owner.PrefixQuota)-used {
			return &prepublicationQuotaFull{}
		}
		if s.quotas != nil && s.quotas.request(volume.ID(domain), userQuotaDemandObject(newVolumeID(d.ID), object), growth) {
			return fail(503, "waiting for user quota growth credits")
		}
		return &prepublicationQuotaFull{}
	}
	return nil
}
func (s *Server) userQuotaCommittedAndPending(owner string) (uint64, error) {
	used, err := s.userQuotaUsage(owner)
	if err != nil {
		return 0, err
	}
	if s.controller == nil || s.replicas == nil {
		return used, nil
	}
	for _, id := range s.ensureQuotaPolicies().prefixBuckets[owner] {
		pending, err := s.pendingReplicaGrowth(id)
		if err != nil {
			return 0, err
		}
		used, err = checkedUserQuotaSum(used, pending)
		if err != nil {
			return 0, err
		}
	}
	return used, nil
}

// A standalone administrative clone can inspect a prospective namespace while
// holding exclusive admission. It must reject excess inherited bytes BEFORE
// publishing links; normal mutations never use this census path.
func (s *Server) validateUserQuotaClone(changes []BucketDescription) error {
	if s.metadataPreview {
		return nil
	}
	descriptions := s.bucketSnapshots()
	owners := map[string]bool{}
	byID := make(map[string]BucketDescription, len(changes))
	for _, d := range changes {
		byID[d.ID] = d
		if d.PrefixOwnerID != "" {
			owners[d.PrefixOwnerID] = true
		}
	}
	for i, d := range descriptions {
		if next, ok := byID[d.ID]; ok {
			descriptions[i] = next
		}
	}
	view := &systemView{descriptions: descriptions, placement: s.placement.Load()}
	if current := s.currentSystem.Load(); current != nil {
		view.manifest = current.manifest
	}
	for owner := range owners {
		u, err := s.findAccountID(owner)
		if err != nil {
			return fail(503, "clone quota owner unavailable")
		}
		if u.PrefixQuota < 0 {
			continue
		}
		used, err := s.plannedUserQuotaUsage(view, owner)
		if err != nil {
			return err
		}
		if used > uint64(u.PrefixQuota) {
			return volume.ErrFull
		}
	}
	return nil
}

// Only explicit administration invokes this helper, and only for namespaces
// whose logical view actually changed. Preserved ancestors/siblings are restamped.
func (s *Server) primeUserQuotaBuckets(ids ...volume.ID) error {
	for _, id := range ids {
		b, err := s.Bucket(id)
		if err != nil {
			return err
		}
		if b.storageDescription().PrefixOwnerID == "" {
			continue
		}
		if _, err = b.primeLogicalUsage(); err != nil {
			return err
		}
	}
	return nil
}

// Called once after a proven first replica publication under node admission.
// Followers store physical copies but own no logical bytes for this object.
// Snapshot installation preserves an already charged namespace view.
func (s *Server) applyUserQuotaReplicaPublication(b *Bucket, prior volume.ReplicaRecord, info volume.Info) bool {
	if b.storageDescription().PrefixOwnerID == "" {
		return false
	}
	b.usage.mu.Lock()
	defer b.usage.mu.Unlock()
	if prior.State == volume.ReplicaPublished || prior.IsSnapshot() {
		return true
	}
	if s.control == nil {
		b.usage.invalidate()
		return true
	}
	entry, known := s.placement.Load().lookup(client.ID(b.ID()), client.ObjectID(prior.Request.Key.Object))
	if !known || len(entry.Locations) == 0 {
		b.usage.invalidate()
		return true
	}
	if entry.Locations[0].Node != s.control.ledger.node {
		return true
	}
	next := info.Length
	if info.Deleted {
		next = 0
	}
	b.updateUsage(prior.PreviousLength, next, false, nil)
	return true
}

// Members are resolved before q.mu. Shared node admission pins account/catalog
// membership through submission, storage publication and final settlement.
func (s *Server) parallelUserQuotaMembers(owner string) ([]*Bucket, account, error) {
	u, err := s.findAccountID(owner)
	if err != nil {
		return nil, account{}, fail(503, "user quota owner unavailable")
	}
	var members []*Bucket
	for _, id := range s.ensureQuotaPolicies().prefixBuckets[owner] {
		b, err := s.Bucket(id)
		if err != nil {
			return nil, account{}, err
		}
		members = append(members, b)
	}
	return members, u, nil
}

// Caller holds q.mu; only RAM usage locks are acquired. A primary replica
// prepare invalidates every zero-pending proof before it can admit growth.
func (s *Server) parallelUserQuotaUsedLocked(members []*Bucket) (uint64, error) {
	var used uint64
	for _, b := range members {
		u := &b.usage
		if !u.mu.TryLock() {
			return 0, &exclusiveMutationRetry{}
		}
		placement, revision := b.usageStamp()
		current, err := b.refreshLogicalUsageStampLocked(placement, revision)
		if err != nil {
			u.mu.Unlock()
			return 0, err
		}
		// Unpublished replicated growth is already retained in q.userReserved.
		// Requiring a zero-pending receipt census would reject every concurrent
		// prefix write and force normal requests back into disk scans.
		valid := !u.bootstrapActive && current
		value := u.bytes
		u.mu.Unlock()
		if !valid {
			return 0, &exclusiveMutationRetry{}
		}
		used, err = checkedUserQuotaSum(used, value)
		if err != nil {
			return 0, err
		}
	}
	return used, nil
}
func (s *Server) parallelUserQuotaReady(owner string) bool {
	members, u, err := s.parallelUserQuotaMembers(owner)
	if err != nil {
		return false
	}
	if u.PrefixQuota < 0 {
		return true
	}
	q := &s.parallelQuota
	q.mu.Lock()
	_, err = s.parallelUserQuotaUsedLocked(members)
	q.mu.Unlock()
	return err == nil
}
