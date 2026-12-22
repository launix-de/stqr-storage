// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"errors"
	"slices"

	"github.com/launix-de/stqr-storage/client"

	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

// Fixed metadata names are derived, recoverable indexes of the committed head.
// Open rebuilds them from that head before authenticating users. This keeps
// ordinary object-backed accounts/catalog APIs while a crash between mirror
// writes can never make a partial mirror authoritative at the next startup.
func (s *Server) installSystemView(view *systemView) error {
	var writes []stripelock.Index
	seen := map[stripelock.Index]bool{}
	for {
		if s.ctx != nil {
			if err := s.ctx.Err(); err != nil {
				return err
			}
		}
		err := s.installSystemAuthorityAttemptMask(view, writes)
		var required *volume.StripeRequirementsError
		if errors.As(err, &required) {
			added := false
			for _, index := range required.Writes {
				if int(index) >= stripelock.Count {
					return volume.ErrPrecondition
				}
				if !seen[index] {
					seen[index] = true
					writes = append(writes, index)
					added = true
				}
			}
			if !added {
				return err
			}
			continue
		}
		var placementWait *systemPlacementWait
		if errors.As(err, &placementWait) {
			if err = placementWait.wait(s.ctx); err != nil {
				return err
			}
			continue
		}
		var mirrors *systemMirrorWait
		if errors.As(err, &mirrors) {
			mirrors.wait()
			continue
		}
		var grow *metadataGrowthRequired
		if errors.As(err, &grow) {
			if err = s.growMetadataStore(grow.store); err != nil {
				return err
			}
			continue
		}
		var wait *authorityWait
		if !errors.As(err, &wait) {
			return err
		}
		if err = wait.wait(s.ctx); err != nil {
			return err
		}
	}
}
func (s *Server) installSystemAuthorityAttemptMask(view *systemView, writes []stripelock.Index) error {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	s.mu.RLock()
	node, _ := parseID(s.cfg.Node.ID)
	cluster, _ := parseID(s.cfg.ClusterID)
	s.mu.RUnlock()
	if view.manifest.Cluster != [16]byte(cluster) {
		return volume.ErrIdentity
	}
	prior := s.currentSystem.Load()
	if prior != nil && (prior.manifest.Sequence > view.manifest.Sequence || prior.manifest.Sequence == view.manifest.Sequence && prior.root != view.root) {
		return errControlConflict
	}
	var old accountsImage
	_ = s.readBlob("accounts", &old) // mirrors may be absent/damaged during recovery
	var next accountsImage
	if err := decodeControlRecord(view.accounts, &next); err != nil {
		return err
	}
	accounts, err := newAccountsIndex(next)
	if err != nil {
		return err
	}
	list := make([]byte, 0, len(view.manifest.Buckets)*32)
	for _, id := range view.manifest.Buckets {
		list = append(list, id[:]...)
	}
	if s.scopes != nil {
		if err := s.scopes.retirePGMembershipFor(view); err != nil {
			return err
		}
	}
	recovered, err := s.prepareRecoveredVolumes(view)
	if err != nil {
		return err
	}
	defer recovered.Close()
	mask, err := systemIdentityMask(prior, view)
	if err != nil {
		return err
	}
	// Bootstrap/catch-up may replace an already loaded recovery account
	// index before it has a currentSystem pointer. Its removed actors are
	// real serving-capability dependencies too, never inferred absent.
	if err := addChangedAccountIdentities(&mask, old, next); err != nil {
		return err
	}
	for _, index := range writes {
		mask.Add(index, true)
	}
	recovering := s.systemRecoveryNeedsInventory(view, node)
	if recovering {
		mask.Add(s.inventoryStripe(), true)
	}
	// Catch-up can install a committed view after its original control slot
	// was retired. Bridge the RAM policy cut to native guaranteed-reserve
	// installation with a process-local fence, independently of that slot.
	// An ordinary catalog publication with no quota floors has no second
	// data-plane transition. The changed identities already cover the cut.
	barrier := recovering || prior == nil || prior.manifest.Membership.Epoch != view.manifest.Membership.Epoch ||
		len(prior.manifest.Quotas)+len(view.manifest.Quotas)+len(prior.manifest.QuotaReserves)+len(view.manifest.QuotaReserves) > 0
	// An immediate additive successor retains all installed floors,
	// credit epochs and current owners. Catch-up and recovery still fence.
	if !recovering && prior != nil && view.manifest.Sequence == prior.manifest.Sequence+1 &&
		len(view.manifest.Membership.Members) > len(prior.manifest.Membership.Members) &&
		slices.Equal(view.manifest.QuotaReserves, prior.manifest.QuotaReserves) {
		barrier = false
	}
	if pending := s.control.followup.Load(); pending != nil {
		barrier = barrier || pending.claim.GlobalBarrier
	}
	followup, err := s.control.prepareFollowupAdmission(controlClaim{GlobalBarrier: barrier})
	if err != nil {
		return err
	}
	defer s.control.discardFollowupAdmission(followup)
	mask.Merge(followup.mask)
	identityGuard := stripelock.Acquire(mask)
	defer identityGuard.Close()
	if err := s.control.publishFollowupAdmission(followup, identityGuard); err != nil {
		return err
	}
	if s.ctx != nil {
		if err := s.ctx.Err(); err != nil {
			return err
		}
	}
	// opMu still serializes planners; every retry rebuilt the exact immutable
	// committed-view diff before obtaining this local publication mask.
	if err := recovered.Publish(identityGuard); err != nil {
		return err
	}
	if err := s.metadataWriteAndPublishGuarded(identityGuard, func(h *volume.Handle) error {
		for _, item := range []struct {
			key  volume.Key
			data []byte
		}{{systemKey("accounts"), view.accounts}, {systemKey("placement-groups"), view.groups}, {BucketCatalogKey(), list}} {
			if _, err := h.Put(item.key, item.data, volume.Options{}); err != nil {
				return err
			}
		}
		return nil
	}, nil); err != nil {
		return err
	}
	parts := map[volume.ID]logicalSlices{}
	newLinks := make(map[volume.ID]uint64)
	if prior != nil && view.manifest.Sequence == prior.manifest.Sequence+1 {
		for _, d := range view.descriptions {
			if d.Revision == 1 && d.State == BucketActive && len(d.ClonePeers) == 0 {
				id := newVolumeID(d.ID)
				if _, known := prior.placement.bounds[client.ID(id)]; !known {
					newLinks[id] = 0
				}
			}
			if src := s.linkUsageSource(d, view.placement); src != nil {
				if n, e := src.observedLogicalUsage(); e == nil {
					newLinks[newVolumeID(d.ID)] = n
					parts[newVolumeID(d.ID)] = src.cloneSlices(n)
				}
			}
		}
	}
	var placement *systemPlacementGuard
	if s.scopes != nil {
		placement, err = s.scopes.trySystemPlacement(view)
		if err != nil {
			return err
		}
		defer placement.Close()
	}
	if err := s.retireRemovedSystemBuckets(prior, view, identityGuard); err != nil {
		return err
	}
	// Every fallible storage/placement preparation finished. The account,
	// bucket, committed-head and placement pointers share this identity cut.
	s.publishAccountIndex(accounts)
	s.placementGroups.Store(view.groupImage)
	s.bucketMu.Lock()
	if s.bucketsByID == nil {
		s.bucketsByID = make(map[volume.ID]*Bucket)
	}
	s.bucketGroupCounts = nil
	s.pendingBucketPolicies, s.pendingBucketDeletions = 0, 0
	names := make(map[string]*Bucket)

	for _, d := range view.descriptions {
		s.changeBucketGroupCounts(d, true)
		id, _ := bucketID(d.ID)
		b := s.bucketsByID[id]
		if b == nil {
			b = &Bucket{server: s}
			s.bucketsByID[id] = b
		}
		b.mu.Lock()
		b.setDescription(d)
		b.mu.Unlock()
		if !d.DeletionComplete {
			names[d.Name] = b
		}
		s.invalidateBucketConnections(b, d)
	}
	deletions := s.pendingBucketDeletions
	s.bucketsByName = names
	s.bucketMu.Unlock()
	s.invalidateAccountChanges(old, next)
	s.invalidateFrontendIssuers(view.manifest.Membership)
	s.currentSystem.Store(view)
	if deletions != 0 {
		select {
		case s.cleanupWake <- struct{}{}:
		default:
		}
	}
	// A published plan is already solved. Resume its workers after
	// release, including a queued topology event at the promotion boundary.
	if s.scopes != nil {
		if prior != nil && prior.manifest.Membership.Epoch != view.manifest.Membership.Epoch {
			s.scopes.allGroups.Store(true)
			s.scopes.needRebuild.Store(true)
		} else if len(view.next.bounds) > 0 || prior != nil && prior.next != nil && len(prior.next.bounds) > 0 || deletions != 0 {
			s.scopes.needRebuild.Store(true)
		}
	}
	if placement != nil {
		placement.Publish()
		placement.Close()
	} else {
		s.resyncMovedSubscriptions(view.placement)
		s.placement.Store(view.placement)
	}
	for id, n := range newLinks {
		if child, e := s.Bucket(id); e == nil {
			child.inheritCloneUsage(n, parts[id])
		}
	}
	// Native authority/config follow-up may discover independent keys. The
	// complete RAM authority cut is published; no pooled guard crosses I/O.
	identityGuard.Close()
	s.applyMemoryPolicy(view.manifest.MaxRAMPercent)
	s.resizeVolumeMemoryLimits()
	s.pendingQuotas.Store(nil)
	s.dirtyVolumeAuthority()
	if q := s.quotas; q != nil {
		q.mu.Lock()
		q.balances = nil
		q.mu.Unlock()
	}
	s.closeExcludedTransports(view.manifest.Membership)
	if err := s.applyQuotaProtectionLocked(); err != nil {
		return err
	}
	if err := recovered.RestorePending(s.ctx); err != nil {
		return err
	}
	s.control.clearFollowupAdmission(followup)
	if s.scopes != nil && !s.storageWarming.Load() {
		if err := s.ensureVolumeAuthorityLocked(); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.cfg.JoinPending = !s.cfg.Node.Draining && !hasControlNode(membershipIDs(view.manifest.Membership), [16]byte(node))
	// Local volume/config changes may already have advanced this counter.
	// Restoring a global checkpoint must never roll it backwards.
	s.cfg.Generation = max(s.cfg.Generation, view.manifest.Generation)
	s.cfg.BucketCatalogVersion, s.cfg.PlacementGroupsVersion = 1, 1
	err = saveConfig(s.configPath, s.cfg)
	s.mu.Unlock()
	return err
}

func (s *Server) exportSystemBundle(root volume.ObjectID) (*systemBundle, error) {
	view, err := s.loadSystemView(root)
	if err != nil {
		return nil, err
	}
	store, err := s.metadataStore()
	if err != nil {
		return nil, err
	}
	h, err := store.Open(false)
	if err != nil {
		return nil, err
	}
	defer h.Close()
	ids := append([]volume.ObjectID{root, view.manifest.Accounts, view.manifest.Groups}, view.manifest.Buckets...)
	for _, ref := range view.manifest.Maps {
		ids = append(ids, ref.Object)
		if ref.Next != nil {
			ids = append(ids, *ref.Next)
		}
	}
	bundle := &systemBundle{Root: root, Objects: make(map[volume.ObjectID][]byte)}
	for _, id := range ids {
		data, _, err := h.Get(volume.Key{Bucket: systemBucket, Object: id})
		if err != nil {
			return nil, err
		}
		bundle.Objects[id] = data
	}
	return bundle, nil
}
