// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"reflect"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

// systemIdentityReadMask is an explicit admission requirement, never ownership
// hidden in a context. Callers add object/request/inventory keys BEFORE Acquire.
// A referenced or absent actor joins the same cut as the current actor/bucket.
func systemIdentityReadMask(actor, bucket volume.ID, additionalActors ...volume.ID) stripelock.Set {
	var mask stripelock.Set
	if actor != (volume.ID{}) {
		mask.Add(stripelock.Identity(actor[:]), false)
	}
	if bucket != (volume.ID{}) {
		mask.Add(stripelock.Identity(bucket[:]), false)
	}
	for _, id := range additionalActors {
		if id != (volume.ID{}) {
			mask.Add(stripelock.Identity(id[:]), false)
		}
	}
	return mask
}

// systemIdentityMask describes only the local publication cut. ALL collection,
// peer acknowledgments and immutable candidate preparation happen outside it.
// Fixed mirror keys join changed identities initially, so a collision never
// causes a native method to recursively acquire an already held pool stripe.
func systemIdentityMask(prior, next *systemView) (stripelock.Set, error) {
	var mask stripelock.Set
	if next == nil {
		return mask, volume.ErrPrecondition
	}
	for _, key := range []volume.Key{systemKey("accounts"), systemKey("placement-groups"), BucketCatalogKey()} {
		mask.Add(stripelock.Object(key.Bucket, key.Object), true)
	}
	var oldUsers, newUsers accountsImage
	if prior != nil {
		if err := decodeControlRecord(prior.accounts, &oldUsers); err != nil {
			return mask, err
		}
	}
	if err := decodeControlRecord(next.accounts, &newUsers); err != nil {
		return mask, err
	}
	if err := addChangedAccountIdentities(&mask, oldUsers, newUsers); err != nil {
		return mask, err
	}
	oldMembers := map[client.ID]client.Member{}
	if prior != nil {
		for _, member := range prior.manifest.Membership.Members {
			oldMembers[member.ID] = member
		}
	}
	for _, member := range next.manifest.Membership.Members {
		old, known := oldMembers[member.ID]
		if !known || !reflect.DeepEqual(old, member) {
			mask.Add(stripelock.Identity(member.ID[:]), true)
		}
		delete(oldMembers, member.ID)
	}
	for id := range oldMembers {
		mask.Add(stripelock.Identity(id[:]), true)
	}
	excluded := map[client.ID]bool{}
	if prior != nil {
		for _, id := range prior.manifest.Membership.Excluded {
			excluded[id] = true
		}
	}
	for _, id := range next.manifest.Membership.Excluded {
		if !excluded[id] {
			mask.Add(stripelock.Identity(id[:]), true)
		}
		delete(excluded, id)
	}
	for id := range excluded {
		mask.Add(stripelock.Identity(id[:]), true)
	}
	before := map[string]BucketDescription{}
	if prior != nil {
		for _, d := range prior.descriptions {
			before[d.ID] = d
		}
	}
	for _, d := range next.descriptions {
		old, known := before[d.ID]
		changed := !known || !reflect.DeepEqual(old, d) || !reflect.DeepEqual(systemBucketMap(prior, d.ID), systemBucketMap(next, d.ID)) || !reflect.DeepEqual(systemBucketGroups(prior, d), systemBucketGroups(next, d))
		if changed {
			if err := addSystemIdentityWrite(&mask, d.ID); err != nil {
				return mask, err
			}
		}
		if !reflect.DeepEqual(old.ClonePeers, d.ClonePeers) || old.CloneDetach != d.CloneDetach || old.DeletionComplete != d.DeletionComplete {
			for _, peers := range [][]BucketClonePeer{old.ClonePeers, d.ClonePeers} {
				for _, peer := range peers {
					if err := addSystemIdentityWrite(&mask, peer.Bucket); err != nil {
						return mask, err
					}
				}
			}
		}
		delete(before, d.ID)
	}
	for id := range before {
		if err := addSystemIdentityWrite(&mask, id); err != nil {
			return mask, err
		}
	}
	var priorDescriptions []BucketDescription
	if prior != nil {
		priorDescriptions = prior.descriptions
	}
	if err := addCOWPublicationIdentities(&mask, priorDescriptions, next.descriptions); err != nil {
		return mask, err
	}
	return mask, nil
}
func addSystemIdentityWrite(mask *stripelock.Set, id string) error {
	parsed, err := parseID(id)
	if err != nil {
		return err
	}
	mask.Add(stripelock.Identity(parsed[:]), true)
	return nil
}

// Global map sequence numbers and other buckets' edits do not change this
// bucket's local authority. Actual range/policy/location edits do.
func systemBucketMap(view *systemView, id string) any {
	if view == nil {
		return nil
	}
	parsed, err := parseID(id)
	if err != nil {
		return nil
	}
	for _, patch := range view.patches {
		if patch.Bucket == client.ID(parsed) {
			return struct {
				Entries  []client.RangeEntry
				Policies []client.PlacementPolicy
			}{patch.Entries, patch.Policies}
		}
	}
	return nil
}
func systemBucketGroups(view *systemView, d BucketDescription) any {
	if view == nil || view.groupImage == nil {
		return nil
	}
	ids := []string{d.Policy.PlacementGroup}
	if d.DesiredPolicy != nil && d.DesiredPolicy.PlacementGroup != d.Policy.PlacementGroup {
		ids = append(ids, d.DesiredPolicy.PlacementGroup)
	}
	type dependency struct {
		ID        string
		Effective uint64
		Masks     map[uint64]PlacementMask
	}
	out := make([]dependency, 0, len(ids))
	for _, id := range ids {
		if id == "" {
			id = defaultPlacementGroup.String()
		}
		out = append(out, dependency{id, view.groupImage.effective[id], view.groupImage.masks[id]})
	}
	return out
}

func (s *Server) systemRecoveryNeedsInventory(view *systemView, node volume.ID) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, origin := range view.manifest.VolumeRecoveries {
		if origin.Complete && origin.Target == client.ID(node) {
			for _, id := range origin.Volumes {
				device := volume.ID(id)
				staged := s.recoveryVolumes[device]
				if s.volumes[device.String()] == nil && staged != nil && staged.store != nil {
					return true
				}
			}
		}
	}
	return false
}

func addChangedAccountIdentities(mask *stripelock.Set, before, after accountsImage) error {
	old := make(map[string]account, len(before.Users))
	for _, user := range before.Users {
		old[user.ID] = user
	}
	for _, user := range after.Users {
		prior, known := old[user.ID]
		if !known || !reflect.DeepEqual(prior, user) {
			if err := addSystemIdentityWrite(mask, user.ID); err != nil {
				return err
			}
		}
		delete(old, user.ID)
	}
	for id := range old {
		if err := addSystemIdentityWrite(mask, id); err != nil {
			return err
		}
	}
	return nil
}

// A standalone/local account writer has the same authority cut as installing a
// committed global view. The mirror object serializes whole-image replacement;
// changed actor identities fence both live capabilities and absence proofs.
func (s *Server) publishLocalAccounts(raw []byte, next *accountsIndex) error {
	prior := s.accounts.Load()
	var before accountsImage
	if prior != nil {
		before = prior.image
	}
	var mask stripelock.Set
	key := systemKey("accounts")
	mask.Add(stripelock.Object(key.Bucket, key.Object), true)
	if err := addChangedAccountIdentities(&mask, before, next.image); err != nil {
		return err
	}
	ctx := s.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		guard := stripelock.Acquire(mask)
		if s.accounts.Load() != prior {
			guard.Close()
			return errControlConflict
		}
		err := s.metadataWriteAndPublishGuarded(guard, func(h *volume.Handle) error { _, err := h.Put(key, raw, volume.Options{}); return err }, nil)
		if err == nil {
			s.publishAccountIndex(next)
			s.invalidateAccountChanges(before, next.image)
		}
		var required *volume.StripeRequirementsError
		promoted := false
		if errors.As(err, &required) {
			for _, index := range required.Writes {
				if int(index) >= stripelock.Count {
					guard.Close()
					return volume.ErrPrecondition
				}
				if !guard.Covers(index, true) {
					mask.Add(index, true)
					promoted = true
				}
			}
		}
		guard.Close()
		if required != nil {
			if !promoted {
				return err
			}
			continue
		}
		var mirrors *systemMirrorWait
		if errors.As(err, &mirrors) {
			mirrors.wait()
			continue
		}
		var wait *authorityWait
		if errors.As(err, &wait) {
			if err = wait.wait(ctx); err != nil {
				return err
			}
			continue
		}
		var grow *metadataGrowthRequired
		if errors.As(err, &grow) {
			if err = s.growMetadataStore(grow.store); err != nil {
				return err
			}
			continue
		}
		return err
	}
}

func (s *Server) invalidateAccountChanges(before, after accountsImage) {
	current := make(map[string]account, len(after.Users))
	for _, user := range after.Users {
		current[user.ID] = user
	}
	for _, old := range before.Users {
		next, known := current[old.ID]
		if known && reflect.DeepEqual(old, next) {
			continue
		}
		// S3 key management must not log a human out or invalidate an unrelated
		// native mount. Private frontend grants carry the stronger S3 revision.
		if known {
			withoutKeys := old
			withoutKeys.S3Keys = next.S3Keys
			if reflect.DeepEqual(withoutKeys, next) {
				s.invalidateUserFrontendConnections(old.ID)
				continue
			}
		}
		s.invalidateUserConnections(old.ID)
		s.authMu.Lock()
		for token, session := range s.sessions {
			if session.UserID == old.ID {
				delete(s.sessions, token)
			}
		}
		s.authMu.Unlock()
	}
}

// Catch-up can skip an intermediate tombstone view. Retained Bucket pointers
// still own request/pin lifetimes, but never retain authority after omission.
// Validate the WHOLE removed set before publishing any local capability change.
func (s *Server) retireRemovedSystemBuckets(prior, next *systemView, guard *stripelock.Guard) error {
	if prior == nil {
		return nil
	}
	live := make(map[string]bool, len(next.descriptions))
	for _, d := range next.descriptions {
		live[d.ID] = true
	}
	var removed []volume.ID
	for _, d := range prior.descriptions {
		if !live[d.ID] {
			id, err := parseID(d.ID)
			if err != nil {
				return err
			}
			if guard == nil || !guard.Covers(stripelock.Identity(id[:]), true) {
				return volume.ErrPrecondition
			}
			removed = append(removed, id)
		}
	}
	s.bucketMu.Lock()
	defer s.bucketMu.Unlock()
	for _, id := range removed {
		b := s.bucketsByID[id]
		if b == nil {
			continue
		}
		b.mu.Lock()
		d := b.description
		d.State = BucketDeleting
		d.DeletionComplete = true
		d.ClonePeers = nil
		d.CloneDetach = false
		b.setDescription(d)
		b.mu.Unlock()
		s.invalidateBucketConnections(b, d)
		// Retired handles stay terminal. A later create with the released ID
		// must receive a fresh bucket and an empty admission history.
		delete(s.bucketsByID, id)
	}
	return nil
}
