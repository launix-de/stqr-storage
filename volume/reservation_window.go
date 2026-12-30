// SPDX-License-Identifier: GPL-3.0-only
package volume

import "github.com/launix-de/stqr-storage/internal/rangepool"

// A window distributes provisional addresses from a single known free run.
// It grants no right to write. A pending claim must still pass admission,
// read pins, payload ownership, journal and checkpoint exclusions under mu.
// The journaled range list is the only persistent owner. Abandoning a
// window (including a crash) cannot leak space.
type reservationWindow struct {
	generation uint64
	slots      rangepool.Pool
}

type addressClaim struct {
	window *reservationWindow
	off, n uint64
}

// Take is intentionally before Volume.mu. Receiving reservations exclude
// entire pages even for partial writes. Only their actual bytes are charged.
func (v *Volume) proposeAddress(length uint64) addressClaim {
	if length == 0 || length > ^uint64(0)-(PageSize-1) {
		return addressClaim{}
	}
	w := v.addresses.Load()
	if w == nil {
		return addressClaim{}
	}
	n := align(length)
	off, ok := w.slots.Take(n, PageSize)
	if !ok {
		return addressClaim{}
	}
	return addressClaim{w, off, n}
}
func (c *addressClaim) giveBack() {
	if c.window != nil {
		c.window.slots.Offer(c.off, c.n)
		*c = addressClaim{}
	}
}
func (t *transaction) usableAddress(c addressClaim, n uint64) bool {
	if c.window == nil || n > c.n || c.window.generation != t.sb.Generation || c.off < dataStart || c.off >= t.sb.Identity.Size || n > t.sb.Identity.Size-c.off {
		return false
	}
	_, ok := t.candidate(c.off, n, n, PageSize, dataStart)
	return ok
}
func (t *transaction) publishWindow(off, n uint64) {
	if !t.v.payloads.any() || t.sb.Format < 9 || t.sb.Identity.Class == HDD || t.searchEnd <= off+n {
		return
	}
	start := align(off + n)
	if start < off+n || start >= t.searchEnd || t.searchEnd-start < PageSize {
		return
	}
	w := &reservationWindow{generation: t.sb.Generation}
	w.slots.Offer(start, t.searchEnd-start)
	t.v.addresses.Store(w)
}
