// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"unsafe"
)

// SetMemoryBudget attaches the process-wide pool. Existing accepted bytes are
// charged before attachment succeeds; pressure never triggers a Sync. Updating
// the existing pool's limit is lock independent and never discards live bytes.
func (v *Volume) SetMemoryBudget(pool *memorybudget.Pool) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.check(false); err != nil {
		return err
	}
	if v.memoryBudget.Load() == pool {
		return nil
	}
	if v.memoryBudget.Load() != nil || v.preparing || v.readPins.any() || v.payloads.any() || v.checkpointing {
		return ErrBusy
	}
	if pool == nil {
		return nil
	}
	nextRead := &publishedRead{done: make(chan struct{})}
	nextRead.refs.Store(1)
	stateCredit, ok := pool.TryReserve(nil, uint64(unsafe.Sizeof(publishedRead{}))+256)
	if !ok {
		return ErrWritebackPressure
	}
	nextRead.credit = stateCredit
	installed := false
	type priorStore struct {
		s    *dirtyStore
		root *immutablePages
	}
	var prior []priorStore
	var memory *MemoryIO
	v.beginMaintenance()
	defer v.endMaintenance()
	v.retirePublishedRead()
	v.waitLookupEpochsLocked()
	defer func() {
		if !installed {
			for _, old := range prior {
				if old.s.pool == pool {
					pageRelease(old.s.root)
					old.s.root = old.root
					old.s.pool = nil
					old.s.releaseBlocks()
				} else {
					pageRelease(old.root)
				}
			}
			if memory != nil {
				memory.mu.Lock()
				if memory.budget == pool {
					for _, c := range memory.credits {
						c.Release()
					}
					memory.credits = nil
					memory.budget = nil
				}
				memory.mu.Unlock()
			}
			if nextRead.credit != nil {
				nextRead.credit.Release()
				nextRead.credit = nil
			}
			v.publishRead(nextRead)
		} else {
			for _, old := range prior {
				pageRelease(old.root)
			}
		}
	}()
	if v.readPins.any() {
		return ErrBusy
	}

	if m, ok := v.dev.(*meteredIO).VolumeIO.(*MemoryIO); ok {
		memory = m
		if err := m.setMemoryBudget(pool); err != nil {
			return err
		}
	}
	stores := []*dirtyStore{v.stageStore}
	if v.deferred != nil {
		stores = append(stores, v.deferred.store)
	}
	if v.fence != nil && v.fence.group != nil {
		stores = append(stores, v.fence.group.store)
	}
	for _, store := range stores {
		if store != nil {
			prior = append(prior, priorStore{store, pageRetain(store.root)})
			if err := store.setMemoryBudget(pool); err != nil {
				return err
			}
		}
	}
	_, limit := pool.Usage()
	cacheBytes := min(limit/32, 1<<20)
	cacheCredit, ok := reserveRetained(pool, cacheBytes*2)
	if !ok {
		return ErrWritebackPressure
	}
	v.cacheBudget = cacheBytes
	v.cacheCredit = cacheCredit
	v.cache = newCache(v.cache.entries, cacheBytes)
	v.nodes = newNodeCache(v.nodes.limit, cacheBytes)
	v.memoryBudget.Store(pool)
	v.publishRead(nextRead)
	installed = true
	return nil
}
func (s *dirtyStore) setMemoryBudget(pool *memorybudget.Pool) error {
	if s.pool == pool {
		return nil
	}
	if s.pool != nil {
		return ErrBusy
	}
	var root *immutablePages
	if err := walkExtents(s.root, 0, ^uint64(0), func(p *immutablePages) error {
		// A split extent or borrowed frame can keep a larger allocation
		// alive than the remaining bytes. Detach it at late attachment
		// so the new per-extent charge covers all retained storage.
		page := p.page
		if p.owner != nil && p.owner.backing > len(page) {
			page = make([]byte, len(page))
			copy(page, p.page)
		}
		return updateWorkingPage(&root, p.off, page, p.flag, nil, pool)
	}); err != nil {
		pageRelease(root)
		return err
	}
	for base := range s.direct {
		if err := s.reserveBlock(base, pool); err != nil {
			pageRelease(root)
			s.releaseBlocks()
			return err
		}
	}
	old := s.root
	s.root = root
	s.pool = pool
	pageRelease(old)
	return nil
}
func (v *Volume) newDirtyStore(limit int, ram bool) *dirtyStore {
	s := newDirtyStore(limit, ram)
	s.pool = v.memoryBudget.Load()
	return s
}
func (m *MemoryIO) setMemoryBudget(pool *memorybudget.Pool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.budget == pool {
		return nil
	}
	if m.budget != nil {
		return ErrBusy
	}
	credits := make(map[int64]*memorybudget.Credit)
	for off := range m.pages {
		credit, ok := reserveRetained(pool, PageSize+128)
		if !ok {
			for _, c := range credits {
				c.Release()
			}
			return ErrWritebackPressure
		}
		credits[off] = credit
	}
	m.budget = pool
	m.credits = credits
	return nil
}

func (v *Volume) reserveControl(n uint64) (*memorybudget.Credit, error) {
	pool := v.memoryBudget.Load()
	if pool == nil {
		return nil, nil
	}
	credit, ok := pool.TryReserve(nil, n)
	if !ok {
		return nil, ErrWritebackPressure
	}
	return credit, nil
}
func reserveRetained(pool *memorybudget.Pool, n uint64) (*memorybudget.Credit, bool) {
	_, limit := pool.Usage()
	return pool.TryReserveFloor(nil, n, min(limit/8, 1<<20))
}
