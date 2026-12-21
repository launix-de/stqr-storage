// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type reserveSnapshot struct {
	current, pending *systemView
	imports          *quotaImportImage
}

func (s *Server) reserves() reserveSnapshot {
	return reserveSnapshot{s.currentSystem.Load(), s.pendingQuotas.Load(), s.quotaImports.Load()}
}
func (v reserveSnapshot) remainingPhysical(view *systemView, node, device client.ID, usage []volume.BucketStorage, override *volume.BucketStorage) uint64 {
	if view == nil {
		return 0
	}
	var n uint64
	for _, r := range view.manifest.QuotaReserves {
		if r.Node == node && r.Volume == device {
			used := storagePhysical(usage, volume.ID(r.Bucket))
			if override != nil && override.Bucket == volume.ID(r.Bucket) {
				used = override.Physical
			}
			remaining := subtractCapacity(r.Backing, used)
			if v.imports != nil {
				remaining = subtractCapacity(remaining, v.imports.reserved[quotaImportKey{r.Bucket, device}])
			}
			n = addCapacity(n, remaining)
		}
	}
	return n
}
func (s *Server) quotaReserve(device client.ID, usage []volume.BucketStorage) uint64 {
	return s.reserveWithChange(device, usage, nil)
}
func (s *Server) reserveWithChange(device client.ID, usage []volume.BucketStorage, override *volume.BucketStorage) uint64 {
	return s.reserves().total(client.ID(s.quotaNode), device, usage, override)
}
func (v reserveSnapshot) total(node, device client.ID, usage []volume.BucketStorage, override *volume.BucketStorage) uint64 {
	return max(v.remainingPhysical(v.current, node, device, usage, override), v.remainingPhysical(v.pending, node, device, usage, override))
}
func (s *Server) quotaAdmission(store *volume.Volume, device client.ID) volume.Admission {
	return func(change volume.StorageChange) (uint64, error) {
		before, after := change.BeforeOwned, change.AfterOwned
		// Exact cross-volume budget admission: callbacks hold their Volume lock,
		// then this short reservation mutex. Ledger allowance checks are strictly
		// nonblocking: a journal may own its mutex while waiting for our stripe.
		q := &s.parallelQuota
		q.mu.Lock()
		defer q.mu.Unlock()
		ticket := q.slots[change.AdmissionTag]
		if change.AdmissionTag != 0 && (ticket == nil || ticket.finished || ticket.volume != volume.ID(device)) {
			return 0, volume.ErrPrecondition
		}
		var planned map[volume.ID]uint64
		policies := s.quotaPolicies.Load()
		var override *volume.BucketStorage
		if change.Unchanged || change.Delta != nil {
			image := s.quotaUsage.current
			if image == nil {
				return 0, volume.ErrAccountingNotReady
			}
			rows, ok := image.all[volume.ID(device)]
			if !ok {
				return 0, volume.ErrAccountingNotReady
			}
			change.After = rows
			if change.Unchanged {
				// Publication invalidates the affected device under this same lock.
				store, v := &s.quotaUsage, s.reserves()
				if store.reserves != v || store.byDevice == nil {
					store.reserves = v
					store.byDevice = make(map[client.ID]uint64)
				}
				n, ok := store.byDevice[device]
				if !ok {
					n = v.total(client.ID(s.quotaNode), device, rows, nil)
					store.byDevice[device] = n
				}
				if ticket != nil {
					q.releasePhysicalLocked(ticket)
				}
				return n, nil
			}
			if d := change.Delta; d != nil {
				i, row := changedStorage(rows, d.Before, d.After)
				if i < 0 {
					return 0, volume.ErrAccountingNotReady
				}
				override = &row
				selected := image.volumes[volume.ID(device)]
				if j, next := changedStorage(selected, d.BeforeOwned, d.AfterOwned); j >= 0 {
					before, after = selected[j:j+1], []volume.BucketStorage{next}
				} else if d.AfterOwned.Physical != 0 {
					return 0, volume.ErrAccountingNotReady
				}
			}
		}
		if policies == nil {
			return s.reserveWithChange(device, change.After, override), nil
		}
		// Shared B-tree bytes can change charges outside the modified bucket.
		// Merge sorted counters once and look up only growing quota domains.
		for _, row := range after {
			bid, next := row.Bucket, row.Physical
			p, finite := policies.physical[bid]
			if !finite {
				continue
			}
			for len(before) > 0 && bytes.Compare(before[0].Bucket[:], bid[:]) < 0 {
				before = before[1:]
			}
			var prior uint64
			if len(before) > 0 && before[0].Bucket == bid {
				prior = before[0].Physical
			}
			if next <= prior {
				continue
			}
			// Imported objects remain an uncommitted, fenced operating copy. Their
			// activation separately checks the destination's post-handoff allowance.
			var others uint64
			if image := s.quotaUsage.current; image != nil {
				for vid, usage := range image.volumes {
					if vid != volume.ID(device) {
						others = addCapacity(others, storagePhysical(usage, bid))
					}
				}
			}
			limit := p.Limits.Absolute
			if s.controller != nil {
				var err error
				limit, err = s.quotaAllowance(client.ID(bid))
				if err != nil {
					return 0, err
				}
			}
			pending := q.physical[bid]
			if ticket != nil {
				pending = subtractCapacity(pending, ticket.physical[bid])
			}
			others = addCapacity(others, pending)
			if others > limit || next > limit-others {
				waiting := false
				if s.quotas != nil && addCapacity(others, next) <= p.Limits.Absolute {
					waiting = s.quotas.requestActivation(bid, volume.ObjectID{0xff, 0x51}, addCapacity(others, next))
				}
				return 0, &physicalQuotaFull{Bucket: bid, Growth: next - prior, Waiting: waiting}
			}
			if ticket != nil {
				if planned == nil {
					planned = make(map[volume.ID]uint64)
				}
				planned[bid] = next - prior
			}
		}
		if ticket != nil {
			q.releasePhysicalLocked(ticket)
			if len(planned) > 0 && q.physical == nil {
				q.physical = make(map[volume.ID]uint64)
			}
			ticket.physical = planned
			for id, n := range planned {
				q.physical[id] = addCapacity(q.physical[id], n)
			}
		}
		return s.reserveWithChange(device, change.After, override), nil
	}
}
func (s *Server) refreshQuotaProtectionLocked() error {
	if s.metadataPreview {
		return nil
	}
	if s.control != nil {
		l := s.control.ledger
		l.mu.Lock()
		pending := s.pendingQuotas.Load()
		valid := pending != nil && l.slot != nil && l.slot.Proposal != nil && l.slot.Proposal.Image == [32]byte(pending.root)
		l.mu.Unlock()
		if !valid {
			s.pendingQuotas.Store(nil)
		}
	}
	return s.applyQuotaProtectionLocked()
}

// Foreground refresh uses only already installed accounting and callbacks.
// Bootstrap/control publication installs ownership before admitting clients.
func (s *Server) refreshQuotaProtectionForegroundLocked(stores ...*volume.Volume) error {
	if s.metadataPreview {
		return nil
	}
	s.ensureQuotaPolicies()
	for _, v := range stores {
		id := v.Identity().VolumeID
		if !s.quotaVolumeHooked(id, v) {
			return fail(503, "volume quota protection requires bootstrap")
		}
		if err := v.TryRefreshGuaranteedReserve(s.quotaOwnership(v), func(u []volume.BucketStorage) uint64 { return s.quotaReserve(client.ID(id), u) }); err != nil {
			if errors.Is(err, volume.ErrBusy) {
				return &quotaProtectionWait{v}
			}
			return foregroundUsageError(err)
		}
	}
	return nil
}

// A reserve refresh needs exclusive metadata admission even when selection
// succeeded under a native reader. Wait outside node/routing/key guards, without
// requesting durability or consuming the operation's payload. The next attempt
// must rebuild all authority and accounting proofs.
type quotaProtectionWait struct{ volume *volume.Volume }

func (*quotaProtectionWait) Error() string { return "waiting for quota reserve metadata admission" }

func (s *Server) waitQuotaProtection(ctx context.Context, v *volume.Volume) error {
	s.ioPriority.users.Add(1)
	defer s.ioPriority.users.Add(-1)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		h, acquired, err := v.TryOpenBuffered()
		if err == nil && acquired {
			return h.Close()
		}
		if err != nil && !errors.Is(err, volume.ErrBusy) {
			return foregroundUsageError(err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

// ensureQuotaPolicies is allocation-free between catalog/control publications.
// Usage, allowances and physical reservations are deliberately NOT cached here.
func (s *Server) ensureQuotaPolicies() *quotaPolicyImage {
	view := s.currentSystem.Load()
	if image := s.quotaPolicies.Load(); image != nil && image.source == view {
		return image
	}
	s.bucketMu.Lock()
	defer s.bucketMu.Unlock()
	view = s.currentSystem.Load()
	if image := s.quotaPolicies.Load(); image != nil && image.source == view {
		return image
	}
	return s.publishQuotaPoliciesLocked()
}

// Caller holds bucketMu. Descriptions expose immutable configuration slices;
// admission/stats need only these scalar policy fields, never ACLs, receipts,
// clone graphs or local placement arrays. DesiredPolicy is separately owned.
func (s *Server) publishQuotaPoliciesLocked() *quotaPolicyImage {
	image := &quotaPolicyImage{physical: map[volume.ID]BucketPolicy{}, prefixBuckets: make(map[string][]volume.ID), prefixDomains: make(map[client.ID]client.ID), source: s.currentSystem.Load(), descriptions: make([]BucketDescription, 0, len(s.bucketsByID))}
	for _, b := range s.bucketsByID {
		d := b.storageDescription()
		compact := BucketDescription{ID: d.ID, PrefixOwnerID: d.PrefixOwnerID, Policy: d.Policy, DeletionComplete: d.DeletionComplete}
		if d.DesiredPolicy != nil {
			desired := *d.DesiredPolicy
			compact.DesiredPolicy = &desired
		}
		image.descriptions = append(image.descriptions, compact)
		if p := quotaPolicy(compact); !compact.DeletionComplete && compact.ID != systemBucket.String() && !p.Limits.Unlimited && p.Limits.Accounting == "physical" {
			image.physical[newVolumeID(compact.ID)] = p
		}
		if d.PrefixOwnerID != "" && d.State != BucketDeleting && !d.DeletionComplete {
			id, _ := bucketID(d.ID)
			image.prefixBuckets[d.PrefixOwnerID] = append(image.prefixBuckets[d.PrefixOwnerID], id)
			image.prefixDomains[client.ID(id)] = userQuotaDomain(d.PrefixOwnerID)
		}
	}
	s.quotaPolicies.Store(image)
	return image
}

func (s *Server) applyQuotaProtectionLocked() error {
	s.ensureQuotaPolicies()
	if s.quotaNode == (client.ID{}) {
		s.mu.RLock()
		node, _ := parseID(s.cfg.Node.ID)
		s.mu.RUnlock()
		s.quotaNode = client.ID(node)
	}
	s.mu.RLock()
	stores := make([]*volume.Volume, 0, len(s.volumes))
	for _, m := range s.volumes {
		if m.store != s.system {
			stores = append(stores, m.store)
		}
	}
	s.mu.RUnlock()
	for _, v := range stores {
		id := v.Identity().VolumeID
		if s.storageWarming.Load() && !s.storageAccountingWarmed.Load() {
			stamp := s.quotaOwnership(v)
			_, err := v.ConfigureAccounting(volume.AccountingOptions{
				CachePath: filepath.Join(s.accountingDir, id.String()+".cache"),
				Stamp:     stamp, Include: stamp.includesRecord,
				Admission: s.quotaAdmission(v, client.ID(id)), CompactAdmission: true,
				Observer: func(usage volume.StorageSnapshot) { s.publishQuotaUsageSnapshot(id, usage) },
			})
			if err != nil {
				return err
			}
			s.publishQuotaVolumeHook(v)
			// Unknown is never zero. No reserve/admission writes until all
			// configured data volumes have exact, published counters.
			continue
		}
		if err := s.installQuotaVolumeProtectionLocked(v); err != nil {
			return err
		}
	}
	return nil
}
func (s *Server) restoreQuotaProtection() error {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	if s.control != nil {
		l := s.control.ledger
		l.mu.Lock()
		var root volume.ObjectID
		if l.slot != nil && l.slot.Proposal != nil {
			root = volume.ObjectID(l.slot.Proposal.Image)
		}
		l.mu.Unlock()
		if root != (volume.ObjectID{}) {
			view, err := s.loadSystemView(root)
			if err != nil {
				return err
			}
			s.pendingQuotas.Store(view)
		}
	}
	return s.applyQuotaProtectionLocked()
}

// opMu remains held through the durable READY record. Thus a concurrent write
// cannot spend promised bytes between validating the backing and voting READY.
func (s *Server) prepareQuotaProtection(view *systemView) error {
	classes := make(map[client.ID]volume.Class, len(view.descriptions))
	for _, d := range view.descriptions {
		id, _ := bucketID(d.ID)
		classes[client.ID(id)] = bucketClass(quotaPolicy(d))
	}
	provisioned := make(map[client.ID]bool)
	for _, r := range view.manifest.QuotaReserves {
		if r.Node != s.quotaNode {
			continue
		}
		s.mu.RLock()
		m := s.volumes[r.Volume.String()]
		draining := s.cfg.Node.Draining
		s.mu.RUnlock()
		if m == nil {
			return volume.ErrFull
		}
		if m.config.State != "active" || draining {
			inherited := false
			if current := s.currentSystem.Load(); current != nil {
				for _, old := range current.manifest.QuotaReserves {
					if samePhysicalReservation(old, r) && old.Backing >= r.Backing {
						inherited = true
						break
					}
				}
			}
			if !inherited {
				return volume.ErrFull
			}
		}
		if !classes[r.Bucket].Allows(m.store.Identity().Class) {
			return volume.ErrFull
		}
		if !provisioned[r.Volume] {
			if err := m.store.EnsurePhysicalBacking(); err != nil {
				return err
			}
			provisioned[r.Volume] = true
		}
	}
	prior := s.pendingQuotas.Load()
	s.pendingQuotas.Store(view)
	if err := s.applyQuotaProtectionLocked(); err != nil {
		s.pendingQuotas.Store(prior)
		_ = s.applyQuotaProtectionLocked()
		return err
	}
	return nil
}

type physicalQuotaFull struct {
	Bucket  volume.ID
	Growth  uint64
	Waiting bool
}

func (e *physicalQuotaFull) Error() string { return "bucket physical quota is exhausted" }
func (e *physicalQuotaFull) Unwrap() error { return volume.ErrFull }

// Called at explicit bootstrap/control/attach boundaries, never ordinary
// mutation admission. Only this target volume may initialize/reproject here.
func (s *Server) installQuotaVolumeProtectionLocked(v *volume.Volume) error {
	return s.installQuotaVolumeProtectionWithStampLocked(v, s.quotaOwnership(v))
}

// A not-yet-exposed attach uses its prospective inventory role. Never install
// a filter derived from absence in s.volumes and then publish a different role.
func (s *Server) installQuotaVolumeProtectionWithStampLocked(v *volume.Volume, stamp quotaOwnershipStamp) error {
	s.ensureQuotaPolicies()
	if s.quotaNode == (client.ID{}) {
		s.mu.RLock()
		node, _ := parseID(s.cfg.Node.ID)
		s.mu.RUnlock()
		s.quotaNode = client.ID(node)
	}
	id := v.Identity().VolumeID
	if err := v.SetOwnershipFilter(stamp, stamp.includesRecord); err != nil {
		return err
	}
	if !s.quotaVolumeHooked(id, v) {
		if err := v.SetCompactAdmission(s.quotaAdmission(v, client.ID(id)), func(usage volume.StorageSnapshot) { s.publishQuotaUsageSnapshot(id, usage) }); err != nil {
			return err
		}
		s.publishQuotaVolumeHook(v)
	}
	h, err := v.Open(false)
	if err != nil {
		return err
	}
	u, err := h.StorageUsage()
	h.Close()
	if err != nil {
		return err
	}
	if err := v.SetGuaranteedReserve(s.quotaReserve(client.ID(id), u)); err != nil {
		return err
	}
	return nil
}
