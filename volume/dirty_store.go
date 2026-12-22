// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"math/bits"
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
	direct map[uint64]*directBlock
	root   *immutablePages
	pool   *memorybudget.Pool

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

// Accepted direct writes already live on the device. Keep one bit per page
// for reuse exclusion and witness enumeration. Unlike retained bytes these
// need no immutable read layer: admission excluded older pending writes.
const directSpan = 4096 * PageSize

type directBlock struct {
	words  [64]uint64
	credit *memorybudget.Credit
}

func (s *dirtyStore) reserveBlock(base uint64, pool *memorybudget.Pool) error {
	b := s.direct[base]
	if b == nil {
		b = new(directBlock)
	}
	if pool != nil && b.credit == nil {
		var ok bool
		b.credit, ok = reserveRetained(pool, 640)
		if !ok {
			return ErrWritebackPressure
		}
	}
	if s.direct == nil {
		s.direct = make(map[uint64]*directBlock)
	}
	s.direct[base] = b
	return nil
}
func (s *dirtyStore) releaseBlocks() {
	for _, b := range s.direct {
		b.credit.Release()
		b.credit = nil
	}
}
func (s *dirtyStore) directWord(off uint64) (*uint64, uint64) {
	b := s.direct[off/directSpan]
	if b == nil {
		return nil, 0
	}
	n := off / PageSize
	return &b.words[n/64%64], uint64(1) << (n % 64)
}

func newDirtyStore(limit int, ram bool) *dirtyStore {
	return &dirtyStore{pages: make(map[uint64][]byte), flags: make(map[uint64]byte), limit: max(1, limit), ram: ram}
}
func (s *dirtyStore) close() {
	if s == nil || s.closed {
		return
	}
	s.closed = true
	s.releaseBlocks()
	s.direct = nil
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
	if w, m := s.directWord(off); w != nil && *w&m != 0 {
		return dirtyDirect, nil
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
	prior, _ := s.flag(off)
	if w, m := s.directWord(off); w != nil && *w&m != 0 {
		if flag == dirtyDirect {
			return nil
		}
		defer func() {
			if resultErr == nil {
				*w &^= m
			}
		}()
	}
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
	if w, m := s.directWord(off); w != nil && *w&m != 0 {
		*w &^= m
		s.count--
		return nil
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
	if len(s.direct) > 0 {
		return s.eachSorted(fn)
	}
	s.walks++
	for off, p := range s.pages {
		if err := fn(off, s.flags[off], p); err != nil {
			return err
		}
	}
	return nil
}

// A normal sync only writes retained pages. Do not expand direct-page
// bitmaps or allocate an offset list proportional to the payload.
func (s *dirtyStore) eachRetained(fn func(uint64, byte, []byte) error) error {
	if err := s.usable(); err != nil {
		return err
	}
	s.walks++
	var err error
	pageWalkRange(s.root, 0, ^uint64(0), func(off uint64, p []byte) {
		if err == nil && p != nil {
			err = fn(off, s.flags[off], p)
		}
	})
	return err
}

// eachSorted also enumerates direct pages for the optional writeback witness.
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
	blocks := make([]uint64, 0, len(s.direct))
	for base := range s.direct {
		blocks = append(blocks, base)
	}
	sort.Slice(blocks, func(i, j int) bool { return blocks[i] < blocks[j] })
	drain := func(end uint64) error {
		for len(offsets) > 0 && offsets[0] < end {
			off := offsets[0]
			offsets = offsets[1:]
			if err := fn(off, s.flags[off], s.pages[off]); err != nil {
				return err
			}
		}
		return nil
	}
	for _, base := range blocks {
		for i, word := range s.direct[base].words {
			for ; word != 0; word &= word - 1 {
				off := base*directSpan + uint64(i*64+bits.TrailingZeros64(word))*PageSize
				if err := drain(off); err != nil {
					return err
				}
				if err := fn(off, dirtyDirect, nil); err != nil {
					return err
				}
			}
		}
	}
	return drain(^uint64(0))
}
