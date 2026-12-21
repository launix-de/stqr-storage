// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

const peerQuotaPhysical uint16 = 0x1072

type quotaPhysicalReservation struct {
	Bucket, Node, Volume client.ID
	Backing              uint64
}
type quotaPhysicalVolume struct {
	ID     client.ID
	Class  volume.Class
	Free   uint64
	Active bool
	Usage  []volume.BucketStorage
}
type quotaPhysicalSnapshot struct {
	Node    client.ID
	Volumes []quotaPhysicalVolume
}

func (b *Bucket) observedPhysicalUsage() (uint64, error) {
	if b.server.storageWarming.Load() {
		return 0, b.server.storageUnavailable()
	}
	if b.server.controller != nil {
		if err := b.validateUsageOwners(b.server.placement.Load().bucketEntries(client.ID(b.ID()))); err != nil {
			return 0, err
		}
	}
	var total uint64
	for _, v := range b.server.quotaVolumes() {
		snapshot, err := v.TryUsageSnapshot(b.server.quotaOwnership(v))
		if err != nil {
			return 0, foregroundUsageError(err)
		}
		usage := snapshot.Owned
		total = addCapacity(total, storagePhysical(usage, b.ID()))
	}
	return total, nil
}
func (b *Bucket) accountedUsage() (uint64, error) {
	return b.accountedUsageFor(quotaPolicy(b.storageDescription()))
}
func (b *Bucket) accountedUsageFor(p BucketPolicy) (uint64, error) {
	if b.server.storageWarming.Load() {
		return 0, b.server.storageUnavailable()
	}
	if p.Limits.Accounting == "physical" {
		return b.observedPhysicalUsage()
	}
	return b.observedLogicalUsage()
}

// Explicit policy/quota administration may bootstrap an authoritative cut.
// Observation and ordinary mutation admission use accountedUsageFor instead.
func (b *Bucket) primeAccountedUsageFor(p BucketPolicy) (uint64, error) {
	if p.Limits.Accounting == "physical" {
		return b.physicalUsage()
	}
	return b.logicalUsage()
}

// Explicit native/bootstrap measurement refreshes ownership and may wait for
// the existing publication cut. Normal observations use observedPhysicalUsage.
func (b *Bucket) physicalUsage() (uint64, error) {
	if b.server.metadataPreview {
		// A private draft borrows the source's accounting cut; it must never
		// reinstall an older predicate if live ownership has since changed.
		if source := b.server.draftSource; source != nil && source.controller != nil {
			live, err := source.Bucket(b.ID())
			if err != nil {
				return 0, err
			}
			if err := live.validateUsageOwners(source.placement.Load().bucketEntries(client.ID(b.ID()))); err != nil {
				return 0, err
			}
		}
		return b.observedPhysicalUsage()
	}
	if b.server.storageWarming.Load() {
		return 0, b.server.storageUnavailable()
	}
	if b.server.controller != nil {
		if err := b.validateUsageOwners(b.server.placement.Load().bucketEntries(client.ID(b.ID()))); err != nil {
			return 0, err
		}
	}
	var total uint64
	for _, v := range b.server.quotaVolumes() {
		if err := b.server.refreshQuotaOwnership(v); err != nil {
			return 0, err
		}
		h, err := v.Open(false)
		if err != nil {
			return 0, err
		}
		usage, err := h.OwnedStorageUsage()
		h.Close()
		if err != nil {
			return 0, err
		}
		total = addCapacity(total, storagePhysical(usage, b.ID()))
	}
	return total, nil
}

func storagePhysical(usage []volume.BucketStorage, id volume.ID) uint64 {
	for _, u := range usage {
		if u.Bucket == id {
			return u.Physical
		}
	}
	return 0
}
func guaranteedPhysical(p BucketPolicy) uint64 { return unusedGuarantee(p, 0) }

func (s *Server) quotaPhysicalSnapshot(body []byte, actor client.ID) ([]byte, error) {
	var claim controlClaim
	if err := decodeControlRecord(body, &claim); err != nil || claim.Round.Initiator != actor {
		return nil, errControlConflict
	}
	s.opMu.Lock()
	defer s.opMu.Unlock()
	l := s.control.ledger
	l.mu.Lock()
	valid := l.slot != nil && equalControlClaim(l.slot.Claim, claim)
	l.mu.Unlock()
	if !valid {
		return nil, errControlConflict
	}
	snap := quotaPhysicalSnapshot{Node: l.node}
	s.mu.RLock()
	stores := make([]*managedVolume, 0, len(s.volumes))
	for _, m := range s.volumes {
		stores = append(stores, m)
	}
	s.mu.RUnlock()
	for _, m := range stores {
		stats := m.store.Stats()
		snapshot := s.quotaUsage.Load()
		if snapshot == nil {
			return nil, volume.ErrAccountingNotReady
		}
		usage, ok := snapshot.all[stats.Identity.VolumeID]
		if !ok {
			return nil, volume.ErrAccountingNotReady
		}
		snap.Volumes = append(snap.Volumes, quotaPhysicalVolume{ID: client.ID(stats.Identity.VolumeID), Class: stats.Identity.Class, Active: !m.config.RecoveryOnly && !s.cfg.Node.Draining && !s.cfg.Node.Paused && m.config.State == "active" && m.store.State() == volume.Active, Free: addCapacity(stats.AdmissionFreePhysical, stats.GuaranteedRemainingPhysical), Usage: usage})
	}
	sort.Slice(snap.Volumes, func(i, j int) bool { return snap.Volumes[i].ID.String() < snap.Volumes[j].ID.String() })
	return json.Marshal(snap)
}

func samePhysicalReservation(a, b quotaPhysicalReservation) bool {
	return a.Bucket == b.Bucket && a.Node == b.Node && a.Volume == b.Volume
}
func sortPhysicalReservations(a []quotaPhysicalReservation) {
	sort.Slice(a, func(i, j int) bool {
		if a[i].Bucket != a[j].Bucket {
			return a[i].Bucket.String() < a[j].Bucket.String()
		}
		if a[i].Node != a[j].Node {
			return a[i].Node.String() < a[j].Node.String()
		}
		return a[i].Volume.String() < a[j].Volume.String()
	})
}

func validatePhysicalReservations(view *systemView) error {
	if view.manifest.QuotaProtocol > 1 || quotaPoliciesRequired(view.descriptions) && view.manifest.QuotaProtocol != 1 {
		return volume.ErrCorrupt
	}
	totals := make(map[client.ID]uint64)
	seen := make(map[[3]client.ID]bool)
	for i, r := range view.manifest.QuotaReserves {
		key := [3]client.ID{r.Bucket, r.Node, r.Volume}
		if seen[key] {
			return volume.ErrCorrupt
		}
		seen[key] = true
		if r.Backing == 0 || r.Volume == (client.ID{}) || !hasControlNode(membershipIDs(view.manifest.Membership), r.Node) || i > 0 && samePhysicalReservation(view.manifest.QuotaReserves[i-1], r) {
			return volume.ErrCorrupt
		}
		var policy *BucketPolicy
		for _, d := range view.descriptions {
			if d.ID == r.Bucket.String() && !d.DeletionComplete && d.ID != systemBucket.String() {
				p := quotaPolicy(d)
				policy = &p
				break
			}
		}
		if policy == nil || policy.Limits.Guaranteed == 0 || !view.groupImage.allowsVersion(policy.PlacementGroup, policy.PlacementMaskVersion, r.Node.String(), r.Volume.String()) {
			return volume.ErrCorrupt
		}
		prior := totals[r.Bucket]
		totals[r.Bucket] = addCapacity(prior, r.Backing)
		if totals[r.Bucket] < prior {
			return volume.ErrCorrupt
		}
	}
	for _, d := range view.descriptions {
		if d.ID == systemBucket.String() || d.DeletionComplete {
			continue
		}
		p := quotaPolicy(d)
		id, _ := bucketID(d.ID)
		if totals[client.ID(id)] != guaranteedPhysical(p) {
			return volume.ErrCorrupt
		}
	}
	return nil
}

func quotaAccounting(a string) string {
	if a == "" {
		return "logical"
	}
	return a
}
func (s *Server) quotaVolumes() []*volume.Volume {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []*volume.Volume
	for _, m := range s.volumes {
		if m.store != s.system {
			out = append(out, m.store)
		}
	}
	return out
}

func quotaPoliciesRequired(descriptions []BucketDescription) bool {
	for _, d := range descriptions {
		p := quotaPolicy(d)
		if !d.DeletionComplete && d.ID != systemBucket.String() && (p.Limits.Guaranteed != 0 || !p.Limits.Unlimited && p.Limits.Accounting == "physical") {
			return true
		}
	}
	return false
}
func supportsQuotaPolicies(view *systemView, caps uint64) bool {
	return view == nil || view.manifest.QuotaProtocol == 0 && !quotaPoliciesRequired(view.descriptions) || caps&client.CapabilityPhysicalQuotas != 0
}
func (s *Server) requireQuotaCapabilities(descriptions []BucketDescription, nodes []client.ID) error {
	if !quotaPoliciesRequired(descriptions) && (s.currentSystem.Load() == nil || s.currentSystem.Load().manifest.QuotaProtocol == 0) {
		return nil
	}
	local, _ := parseID(s.cfg.Node.ID)
	s.peerStatsMu.RLock()
	defer s.peerStatsMu.RUnlock()
	for _, node := range nodes {
		if node == client.ID(local) {
			continue
		}
		p := s.peerStats[node]
		if p == nil || !p.online || p.connection.Capabilities&client.CapabilityPhysicalQuotas == 0 {
			return fail(503, "all participating nodes must support physical quotas and guarantees")
		}
	}
	return nil
}

const peerQuotaPreview uint16 = 0x1073

// Enabling the feature is monotonic. Even after deleting its last bucket, older
// peers must not receive historical physical-credit commits they cannot decode.
func (s *Server) preserveQuotaProtocol(bundle *systemBundle, descriptions []BucketDescription) error {
	prior := s.currentSystem.Load()
	if !quotaPoliciesRequired(descriptions) && (prior == nil || prior.manifest.QuotaProtocol == 0) {
		return nil
	}
	var m systemManifest
	if err := decodeControlRecord(bundle.Objects[bundle.Root], &m); err != nil {
		return err
	}
	if m.QuotaProtocol == 1 {
		return nil
	}
	m.QuotaProtocol = 1
	raw, err := json.Marshal(m)
	if err == nil {
		bundle.Root = bundle.add(raw)
	}
	return err
}

func foregroundUsageError(err error) error {
	if errors.Is(err, volume.ErrBusy) || errors.Is(err, volume.ErrAccountingNotReady) {
		return fmt.Errorf("%w: %w", fail(503, "volume usage is not available"), err)
	}
	return err
}

// The preview discounts only the remaining, unconsumed part of this bucket's
// guarantee. Keep the reservation assigned to the disk that backs it.
func (s *Server) plannedQuotaShares(ctx context.Context, view *systemView, id volume.ID) (map[client.ID]map[string]uint64, error) {
	out := map[client.ID]map[string]uint64{}
	for _, res := range view.manifest.QuotaReserves {
		if res.Bucket != client.ID(id) {
			continue
		}
		if out[res.Node] == nil {
			raw, err := (peerControlParticipants{runtime: s.control}).call(ctx, res.Node, peerQuotaPreview, id[:])
			if err != nil {
				return nil, err
			}
			var shares map[string]uint64
			if err = json.Unmarshal(raw, &shares); err != nil {
				return nil, err
			}
			out[res.Node] = shares
		}
		if out[res.Node][res.Volume.String()] > res.Backing {
			return nil, errControlConflict
		}
	}
	return out, nil
}

func (c *clusterController) plannedReservations(ctx context.Context, claim controlClaim, m client.Membership, descriptions []BucketDescription, source *Server) ([]quotaPhysicalReservation, error) {
	var disks []quotaPhysicalSnapshot
	var out []quotaPhysicalReservation
	for _, d := range descriptions {
		policy := quotaPolicy(d)
		left := guaranteedPhysical(policy)
		if left == 0 || d.DeletionComplete || d.ID == systemBucket.String() {
			continue
		}
		if disks == nil {
			body, err := json.Marshal(claim)
			if err != nil {
				return nil, err
			}
			for _, member := range m.Members {
				raw, err := (peerControlParticipants{runtime: c.server.control}).call(ctx, member.ID, peerQuotaPhysical, body)
				if err != nil {
					return nil, err
				}
				var snap quotaPhysicalSnapshot
				if json.Unmarshal(raw, &snap) != nil || snap.Node != member.ID {
					return nil, client.ErrProtocol
				}
				disks = append(disks, snap)
			}
		}
		id := newVolumeID(d.ID)
		groups := source.placementGroups.Load()
		start := len(out)
		for _, snap := range disks {
			for i := range snap.Volumes {
				disk := &snap.Volumes[i]
				if !disk.Active || !bucketClass(policy).Allows(disk.Class) || !groups.allowsVersion(policy.PlacementGroup, policy.PlacementMaskVersion, snap.Node.String(), disk.ID.String()) {
					continue
				}
				n := min(left, storagePhysical(disk.Usage, id))
				out = append(out, quotaPhysicalReservation{client.ID(id), snap.Node, disk.ID, n})
				left -= n
			}
		}
		byDisk := map[client.ID]*quotaPhysicalVolume{}
		for _, snap := range disks {
			for j := range snap.Volumes {
				byDisk[snap.Volumes[j].ID] = &snap.Volumes[j]
			}
		}
		for i := start; i < len(out) && left > 0; i++ {
			disk := byDisk[out[i].Volume]
			n := min(left, disk.Free)
			disk.Free -= n
			left -= n
			out[i].Backing += n
		}
		if left > 0 {
			return nil, volume.ErrFull
		}
		out = slices.DeleteFunc(out, func(r quotaPhysicalReservation) bool { return r.Backing == 0 })
	}
	sortPhysicalReservations(out)
	return out, nil
}
