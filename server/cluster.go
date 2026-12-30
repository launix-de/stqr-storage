// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"slices"
)

func (s *Server) startDrain(operation, vid string) {
	s.scopes.requestRebuild()
	s.notifyStats()
}
func (s *Server) addRetiredIOLocked(before, after client.IOStats) {
	s.retiredIO.PhysicalReadBytes += after.PhysicalReadBytes - before.PhysicalReadBytes
	s.retiredIO.PhysicalWriteBytes += after.PhysicalWriteBytes - before.PhysicalWriteBytes
	s.retiredIO.Errors += after.Errors - before.Errors
	s.retiredIO.Flushes += after.Flushes - before.Flushes
	s.retiredIO.FlushNS += after.FlushNS - before.FlushNS
}

func (s *Server) completeDetach(id, vid string, src *managedVolume) error {
	if e := src.store.Sync(); e != nil {
		return e
	}
	s.mu.RLock()
	c := copyConfig(s.cfg)
	s.mu.RUnlock()
	next := make([]VolumeConfig, 0, len(c.Volumes))
	for _, v := range c.Volumes {
		if v.ID != vid {
			next = append(next, v)
		}
	}
	c.Volumes = next
	c.Generation++
	if e := saveConfig(s.configPath, c); e != nil {
		return e
	}
	// All object copies and retry records have synced on their destinations. The
	// source bytes remain on disk for explicit reuse/recovery; removal never unlinks
	// a file or wipes a raw device. Library Close releases the exclusive device claim.
	counters := volumeAccessIO(src.store.IOStats())
	inventory := s.lockInventoryPublication()
	s.mu.Lock()
	s.addRetiredIOLocked(client.IOStats{}, counters)
	s.cfg = c
	delete(s.volumes, vid)
	s.mu.Unlock()
	inventory.Close()
	// Existing pins may still complete output. They must be able to acquire
	// their object stripes while Close waits for their storage lifetime.
	e := src.store.Close()
	// Close drains outstanding pins and can write the mount certificate.
	// Add only the tail, even on failure. Never wait for storage under s.mu.
	final := volumeAccessIO(src.store.IOStats())
	s.mu.Lock()
	s.addRetiredIOLocked(counters, final)
	s.mu.Unlock()
	op, er := s.operation(id)
	if er != nil {
		return er
	}
	_, er = s.finishOperation(op, e)
	return er
}

func (r *rangeManager) finishEmptyDrains() error {
	s := r.server
	if !s.drainPending() {
		return nil
	}
	s.opMu.Lock()
	defer s.opMu.Unlock()
	image := s.placement.Load()
	s.mu.RLock()
	var disks []*managedVolume
	for _, m := range s.volumes {
		if !m.config.System && m.config.State == "draining" {
			disks = append(disks, m)
		}
	}
	s.mu.RUnlock()
	if len(disks) == 0 {
		return nil
	}
	if err := s.refreshQuotaProtectionLocked(); err != nil {
		return err
	}
	if image == nil || s.currentSystem.Load() == nil {
		return nil
	}
	for _, disk := range disks {
		id := disk.store.Identity().VolumeID
		if s.volumeBacksGuarantee(id) {
			continue
		}
		busy := false
		for key, pins := range image.pins {
			if key.node == r.node && slices.Contains(pins, client.ID(id)) {
				busy = true
				break
			}
		}
		if next := s.currentSystem.Load().next; !busy && next != nil {
			for key, pins := range next.pins {
				if key.node == r.node && slices.Contains(pins, client.ID(id)) {
					busy = true
					break
				}
			}
		}
		if busy {
			continue
		}
		r.mu.Lock()
		for _, t := range r.txns {
			if r.active(t) && (t.plan.Volume == id || t.plan.Source == r.node) {
				busy = true
				break
			}
		}
		r.mu.Unlock()
		if busy {
			continue
		}
		usage, err := disk.store.TryUsageSnapshot(s.quotaOwnership(disk.store))
		if err != nil {
			return err
		}
		if len(usage.All) != 0 && (!disk.config.RecoveryOnly || len(usage.Owned) != 0) {
			continue
		}
		if err = s.completeDetach(disk.config.OperationID, disk.config.ID, disk); err != nil {
			return err
		}
	}
	return nil
}
