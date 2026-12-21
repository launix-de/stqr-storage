// SPDX-License-Identifier: GPL-3.0-only
package server

func (s *Server) startDrain(operation, vid string) {
	s.scopes.requestRebuild()
	s.notifyStats()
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
	s.stopVolumeMembership(src.store)
	counters := volumeAccessIO(src.store.IOStats())
	inventory := s.lockInventoryPublication()
	s.mu.Lock()
	s.retiredIO.PhysicalReadBytes += counters.PhysicalReadBytes
	s.retiredIO.PhysicalWriteBytes += counters.PhysicalWriteBytes
	s.retiredIO.Errors += counters.Errors
	s.retiredIO.Flushes += counters.Flushes
	s.retiredIO.FlushNS += counters.FlushNS
	s.cfg = c
	delete(s.volumes, vid)
	s.mu.Unlock()
	inventory.Close()
	// Existing pins may still complete output. They must be able to acquire
	// their object stripes while Close waits for their storage lifetime.
	e := src.store.Close()
	op, er := s.operation(id)
	if er != nil {
		return er
	}
	_, er = s.finishOperation(op, e)
	return er
}
