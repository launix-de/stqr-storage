// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"sort"
)

// dirtyStore is disposable, UNSYNCED writeback state, never recovery authority.
// It never leaves RAM: no temporary file, no spill. Pages wholly free in the
// previous durable image are written straight to their final volume location
// and only their address is retained (flag 3). Bytes kept here are partial or
// protected pages; once limit such pages are held, put returns ErrBusy, which
// callers surface as ErrWritebackPressure until an explicit SYNC releases them.
// Owning Volume/transaction locking serializes puts; immutable checkpoint views
// permit concurrent gets/iteration. Returned pages are immutable after publish.
type dirtyStore struct {
	root *immutablePages
	pool *memorybudget.Pool

	pages  map[uint64][]byte // nil for direct (flag 3) pages
	flags  map[uint64]byte
	limit  int // RAM pages; direct addresses are not counted
	held   int
	ram    bool   // RAM-class volume: its redo cannot use a witness cut
	count  uint64 // distinct dirty addresses
	closed bool
	failed error
	walks  uint64 // full enumerations; admission must never walk a pending tail
}

// Page flags: 1 is wholly free in the previous durable image and retained in
// RAM, 2 requires redo, 3 is free in that image and already on the device.
const (
	dirtyFree      byte = 1
	dirtyProtected byte = 2
	dirtyDirect    byte = 3
)

func newDirtyStore(limit int, ram bool) *dirtyStore {
	return &dirtyStore{pages: make(map[uint64][]byte), flags: make(map[uint64]byte), limit: max(1, limit), ram: ram}
}
func (s *dirtyStore) close() {
	if s == nil || s.closed {
		return
	}
	s.closed = true
	s.pages, s.flags = nil, nil
	pageRelease(s.root)
	s.root = nil
}
func (s *dirtyStore) usable() error {
	if s.closed {
		return ErrClosed
	}
	return s.failed
}
func (s *dirtyStore) flag(off uint64) (byte, error) {
	if s == nil {
		return 0, nil
	}
	if err := s.usable(); err != nil {
		return 0, err
	}
	return s.flags[off], nil
}

// firstPhysicalWriteOverlap finds a retained page that a later checkpoint
// will write to the device. Native payload reservations write directly to
// their final address, so they cannot claim even a currently free byte of such
// a page until that checkpoint has finished. The tree walk visits only the
// candidate interval and stops at its first pending write.
func (s *dirtyStore) firstPhysicalWriteOverlap(off, length uint64) (uint64, bool) {
	if s == nil || length == 0 {
		return 0, false
	}
	start := off / PageSize * PageSize
	end := (off + length + PageSize - 1) / PageSize * PageSize
	var first func(*immutablePages) (uint64, bool)
	first = func(node *immutablePages) (uint64, bool) {
		if node == nil {
			return 0, false
		}
		if node.off >= start {
			if at, ok := first(node.left); ok {
				return at, true
			}
		}
		if node.off >= start && node.off < end && node.flag != dirtyDirect {
			return node.off, true
		}
		if node.off < end {
			return first(node.right)
		}
		return 0, false
	}
	return first(s.root)
}

// get returns retained bytes only. A direct page reads from the volume itself.
func (s *dirtyStore) get(off uint64) ([]byte, bool, error) {
	if s == nil {
		return nil, false, nil
	}
	if err := s.usable(); err != nil {
		return nil, false, err
	}
	p := s.pages[off]
	return p, p != nil, nil
}

// A flag is fixed by this group's baseline: free pages (1, 3) may switch
// between retained and direct, protected pages never change their class.
func (s *dirtyStore) put(off uint64, p []byte, flag byte) (resultErr error) {
	return s.putShared(off, p, flag, nil)
}
func (s *dirtyStore) putShared(off uint64, p []byte, flag byte, owner *retainedPage) (resultErr error) {
	if err := s.usable(); err != nil {
		return err
	}
	defer func() {
		if resultErr != nil && !errors.Is(resultErr, ErrBusy) {
			s.failed = resultErr
		}
	}()
	if off%PageSize != 0 || flag == 0 || flag > dirtyDirect || (flag == dirtyDirect) != (p == nil) || p != nil && len(p) != PageSize {
		return ErrCorrupt
	}
	prior := s.flags[off]
	if prior != 0 && prior != flag && (prior == dirtyProtected || flag == dirtyProtected) {
		return ErrCorrupt
	}
	had := s.pages[off] != nil
	if p != nil && !had && s.held >= s.limit {
		return ErrBusy
	}
	if flag == dirtyDirect && prior == 0 {
		if err := setDirectPage(&s.root, off, s.pool); err != nil {
			return err
		}
		s.count++
		s.pages[off], s.flags[off] = nil, flag
		return nil
	}
	next, err := pageSetBudget(s.root, off, p, flag, owner, s.pool)
	if err != nil {
		return err
	}
	if prior == 0 {
		s.count++
	}
	if p != nil && !had {
		s.held++
	} else if p == nil && had {
		s.held--
	}
	old := s.root
	s.root = next
	pageRelease(old)
	s.pages[off], s.flags[off] = p, flag
	return nil
}

// forget drops a baseline-free page that the current image no longer uses. Its
// bytes are irrelevant to every later checkpoint or witness cut, so neither
// retained RAM nor a stale address may outlive the release. Protected pages
// keep their redo entry: forgetting never changes the durable image.
func (s *dirtyStore) forget(off uint64) error {
	if err := s.usable(); err != nil {
		return err
	}
	switch s.flags[off] {
	case 0, dirtyProtected:
		return nil
	}
	next, err := pageDeleteBudget(s.root, off, s.pool)
	if err != nil {
		return err
	}
	if s.pages[off] != nil {
		s.held--
	}
	old := s.root
	s.root = next
	pageRelease(old)
	delete(s.pages, off)
	delete(s.flags, off)
	s.count--
	return nil
}
func (s *dirtyStore) each(fn func(uint64, byte, []byte) error) error {
	if s == nil {
		return nil
	}
	if err := s.usable(); err != nil {
		return err
	}
	s.walks++
	for off, p := range s.pages {
		if err := fn(off, s.flags[off], p); err != nil {
			return err
		}
	}
	return nil
}

// eachSorted keeps checkpoint writes in physical order.
func (s *dirtyStore) eachSorted(fn func(uint64, byte, []byte) error) error {
	if s == nil {
		return nil
	}
	if err := s.usable(); err != nil {
		return err
	}
	s.walks++
	offsets := make([]uint64, 0, len(s.pages))
	for off := range s.pages {
		offsets = append(offsets, off)
	}
	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })
	for _, off := range offsets {
		if err := fn(off, s.flags[off], s.pages[off]); err != nil {
			return err
		}
	}
	return nil
}
