// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"reflect"
	"sort"
	"unsafe"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

type recoveredVolumeEntry struct {
	id     volume.ID
	staged *stagedRecoveryVolume
	active *managedVolume
	store  *volume.Volume
	config VolumeConfig
}

// A draft owns metadata only. The staged/active inventory owns every store
// throughout preparation, publication, failure and retry. Close MUST NOT close
// stores or refund their accepted pending mutation promises.
type recoveredVolumePublication struct {
	server       *Server
	before, next Config
	entries      []recoveredVolumeEntry
	additions    bool
	published    bool
	credit       *memorybudget.Credit
}

func (p *recoveredVolumePublication) Close() {
	if p != nil && p.credit != nil {
		p.credit.Release()
	}
}

// Caller holds opMu as the control planner, and holds NO pooled guard. Native
// authority I/O and config persistence finish before the short RAM inventory
// cut. On partial failure the original staged handles remain owned and retryable.
func (s *Server) prepareRecoveredVolumes(view *systemView) (_ *recoveredVolumePublication, err error) {
	p := &recoveredVolumePublication{server: s}
	if view == nil || s.control == nil {
		return p, nil
	}
	l := s.control.ledger
	l.mu.Lock()
	var takeover *volumeTakeover
	if slot := l.slot; slot != nil && slot.Proposal != nil && slot.Proposal.Image == [32]byte(view.root) && slot.Committed.RecordSequence != 0 && slot.Applied.RecordSequence == 0 && slot.Claim.Exclusion != nil {
		takeover = slot.Claim.Exclusion.Restore
	}
	l.mu.Unlock()
	count := 0
	for _, origin := range view.manifest.VolumeRecoveries {
		if origin.Complete && origin.Target == l.node {
			count += len(origin.Volumes)
		}
	}
	if count == 0 {
		return p, nil
	}
	s.mu.RLock()
	cost := uint64(count)*256 + uint64(len(s.cfg.Volumes)+len(s.cfg.RecoveryVolumes))*1024 + 4096
	// Both config vectors are detached by copyConfig. Strings remain immutable
	// shared values, but every newly owned slice descriptor array is charged.
	cost += 2 * uint64(len(s.cfg.Peers)) * uint64(unsafe.Sizeof(PeerConfig{}))
	cost += 2 * uint64(len(s.cfg.BrowserOrigins)+len(s.cfg.AllowSubnets)) * uint64(unsafe.Sizeof(""))
	s.mu.RUnlock()
	credit, ok := s.reserveControlAdmission(cost)
	if !ok {
		return nil, fail(503, "recovered publication metadata memory is busy")
	}
	p.credit = credit
	defer func() {
		if err != nil {
			p.Close()
		}
	}()
	needed := make(map[volume.ID]bool)
	for _, origin := range view.manifest.VolumeRecoveries {
		if origin.Complete && origin.Target == l.node {
			for _, id := range origin.Volumes {
				needed[volume.ID(id)] = true
			}
		}
	}
	ids := make([]volume.ID, 0, len(needed))
	for id := range needed {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i].String() < ids[j].String() })
	s.mu.RLock()
	p.before = copyConfig(s.cfg)
	if s.cfg.AllowSubnets == nil {
		p.before.AllowSubnets = nil
	}
	s.mu.RUnlock()
	p.next = copyConfig(p.before)
	for _, id := range ids {
		store := s.recoveryStore(id)
		required := takeover != nil && hasControlNode(takeover.Volumes, client.ID(id))
		if store == nil {
			if required {
				return nil, fail(503, "committed recovered volume is unavailable")
			}
			continue
		}
		if required {
			record, e := readVolumeAuthority(store)
			if e != nil {
				return nil, e
			}
			record.Node = l.node
			for _, origin := range view.manifest.VolumeRecoveries {
				selected := false
				for _, oid := range takeover.Origins {
					if origin.ID == oid {
						selected = true
					}
				}
				if !selected || !hasControlNode(origin.Volumes, client.ID(id)) {
					continue
				}
				var kept []volumeAuthorityEntry
				for _, claim := range record.Entries {
					if claim.Bucket == origin.Before.Bucket && (sameRangeAuthority(claim.Entry, origin.Before.Entries[0]) || sameRangeAuthority(claim.Entry, origin.After)) {
						continue
					}
					kept = append(kept, claim)
				}
				record.Entries = append(kept, volumeAuthorityEntry{Bucket: origin.Before.Bucket, Entry: origin.After, Cohort: origin.Volumes, Active: true})
			}
			compact, e := authorityEncodingForStore(store, s.compactAuthorityReady())
			if e != nil {
				return nil, e
			}
			raw, e := marshalVolumeAuthority(record, compact)
			if e != nil {
				return nil, e
			}
			if e := s.reassignVolumeAuthorityLocked(store, record, volume.ID(l.node), raw); e != nil {
				return nil, e
			}
		}
		// Already active stores from this exact completed plan participate on every
		// retry, even when the previous RAM cut succeeded before quota restore failed.
		if active := s.volumes[id.String()]; active != nil {
			if active.store != store || !active.config.RecoveryOnly {
				return nil, volume.ErrIdentity
			}
			p.entries = append(p.entries, recoveredVolumeEntry{id: id, active: active, store: store, config: active.config})
			continue
		}
		staged := s.recoveryVolumes[id]
		if staged == nil || staged.store != store {
			return nil, volume.ErrIdentity
		}
		if store.Identity().NodeID != volume.ID(l.node) {
			return nil, fail(503, "staged volume has not committed its new owner")
		}
		config := staged.config
		config.State = "active"
		config.RecoveryOnly = true
		p.next.Volumes = append(p.next.Volumes, config)
		p.entries = append(p.entries, recoveredVolumeEntry{id: id, staged: staged, store: store, config: config})
		p.additions = true
	}
	if p.additions {
		remaining := make([]VolumeConfig, 0, len(p.next.RecoveryVolumes))
		for _, config := range p.next.RecoveryVolumes {
			activated := false
			for _, entry := range p.entries {
				if entry.staged != nil && entry.config.ID == config.ID {
					activated = true
					break
				}
			}
			if !activated {
				remaining = append(remaining, config)
			}
		}
		p.next.RecoveryVolumes = remaining
		if err := saveConfig(s.configPath, p.next); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// copyConfig canonically represents several zero-length vectors as nil (or
// empty for AllowSubnets). Those are identical config values, not a stale cut.
func recoveredConfigEqual(a, b Config) bool {
	normalize := func(c Config) Config {
		if len(c.RecoveryVolumes) == 0 {
			c.RecoveryVolumes = nil
		}
		if len(c.Volumes) == 0 {
			c.Volumes = nil
		}
		if len(c.Peers) == 0 {
			c.Peers = nil
		}
		if len(c.AllowSubnets) == 0 {
			c.AllowSubnets = nil
		}
		if len(c.BrowserOrigins) == 0 {
			c.BrowserOrigins = nil
		}
		return c
	}
	return reflect.DeepEqual(normalize(a), normalize(b))
}

// Publish performs RAM operations only. The caller merges inventory W into its
// ONE identity cut; it never recursively acquires a stripe or waits for native I/O.
func (p *recoveredVolumePublication) Publish(guard *stripelock.Guard) error {
	if p == nil || len(p.entries) == 0 {
		return nil
	}
	s := p.server
	index := s.inventoryStripe()
	if guard == nil || !guard.Covers(index, true) {
		return &volume.StripeRequirementsError{Writes: []stripelock.Index{index}}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if p.published {
		return nil
	}
	if !recoveredConfigEqual(s.cfg, p.before) {
		return fail(503, "recovered publication config changed; retry")
	}
	for _, entry := range p.entries {
		if entry.active != nil {
			if s.volumes[entry.id.String()] != entry.active {
				return fail(503, "recovered inventory changed; retry")
			}
		} else if s.volumes[entry.id.String()] != nil || s.recoveryVolumes[entry.id] != entry.staged {
			return fail(503, "staged recovery inventory changed; retry")
		}
	}
	if p.additions {
		s.cfg = p.next
		for _, entry := range p.entries {
			if entry.staged != nil {
				s.volumes[entry.id.String()] = &managedVolume{config: entry.config, store: entry.store}
				delete(s.recoveryVolumes, entry.id)
			}
		}
	}
	p.published = true
	return nil
}

// RestorePending runs off all shared guards after the serving placement and
// native quota floors are installed, before the install's global write fence is
// cleared. Do not pass an empty store list: that API means ALL attached stores.
func (p *recoveredVolumePublication) RestorePending(ctx context.Context) error {
	if p == nil || len(p.entries) == 0 {
		return nil
	}
	if !p.published {
		return fail(503, "recovered inventory is not published")
	}
	stores := make([]*volume.Volume, 0, len(p.entries))
	for _, entry := range p.entries {
		stores = append(stores, entry.store)
	}
	if err := p.server.restorePendingMutationQuotas(ctx, stores...); err != nil {
		return err
	}
	p.server.dirtyVolumeAuthority()
	for _, entry := range p.entries {
		p.server.startVolumeMembership(entry.store)
	}
	return nil
}
