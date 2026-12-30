// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"encoding/binary"
)

// A durable link occupies the unused tail of a legacy free leaf. Each link
// fits one recovery page. The volatile reservation pools have independent
// 1024-slot blocks and never publish pointers to process memory.
const freeSlots = (PageSize - 32 - 12) / 16
const freeLink = 32 + 16*freeSlots

func parseFreeList(data []byte, id ID) (rawTreePage, error) {
	if len(data) != PageSize || data[4] != treeFree || data[5] != 0 || ID(data[16:32]) != id || checksum(data[:PageSize-4]) != diskOrder.Uint32(data[PageSize-4:]) {
		return rawTreePage{}, ErrCorrupt
	}
	p := rawTreePage{data: data, kind: treeFree, keyBytes: 8, stride: 16, count: int(diskOrder.Uint16(data[6:])), nextFree: diskOrder.Uint64(data[freeLink:])}
	if p.count > freeSlots || (p.nextFree != 0 && (p.nextFree < treeStart || p.nextFree%PageSize != 0 || p.count == 0)) {
		return rawTreePage{}, ErrCorrupt
	}
	end := treeStart
	for i := 0; i < p.count; i++ {
		pos := 32 + 16*i
		o := binary.BigEndian.Uint64(data[pos:])
		n := diskOrder.Uint64(data[pos+8:])
		if o < end || n == 0 || n > ^uint64(0)-o {
			return rawTreePage{}, ErrCorrupt
		}
		end = o + n
	}
	return p, nil
}

func (p transactionTreeView) link() uint64 {
	if p.raw.data != nil {
		return p.raw.nextFree
	}
	return p.decoded.nextFree
}

// Strictly increasing, disjoint spans also rule out cycles in a chain.
// Never follow an unchecked address into the object area.
func nextListPage(read func(uint64) (transactionTreeView, error), p transactionTreeView) (transactionTreeView, error) {
	q, e := read(p.link())
	if e != nil {
		return q, e
	}
	if q.kind() != treeFree || q.level() != 0 || q.count() == 0 || p.count() == 0 {
		return q, ErrCorrupt
	}
	last := p.entry(p.count() - 1)
	if keyOffset(q.entry(0).key) < keyOffset(last.key)+last.value {
		return q, ErrCorrupt
	}
	return q, nil
}
func (t *transaction) finishList(b []byte, count int, next uint64) {
	copy(b, "FSL9")
	b[4] = treeFree
	b[5] = 0
	diskOrder.PutUint16(b[6:], uint16(count))
	diskOrder.PutUint64(b[8:], t.sb.Generation+1)
	copy(b[16:], t.sb.Identity.VolumeID[:])
	diskOrder.PutUint64(b[freeLink:], next)
	diskOrder.PutUint32(b[PageSize-4:], checksum(b[:PageSize-4]))
}

type freeCursor struct {
	off, prev uint64
	p         transactionTreeView
	i         int
}

func (c freeCursor) advance(t *transaction) (freeCursor, error) {
	p, e := nextListPage(t.readTreeView, c.p)
	return freeCursor{off: c.p.link(), prev: c.off, p: p}, e
}

// locate returns the last span starting at or before off, or index -1
// before the first span. The usual one-page case needs no decoded entries.
func (t *transaction) locate(root transactionTreeView, off uint64) (freeCursor, error) {
	// A search and its claim commonly touch the same link. Keep only the
	// addresses in this edit, re-read the current image, and require the
	// probe to be bracketed by entries on that page.
	if t.freeAt != 0 && root.link() != 0 {
		p, err := t.readTreeView(t.freeAt)
		if err != nil {
			return freeCursor{}, err
		}
		if p.kind() != treeFree || p.level() != 0 || p.count() == 0 {
			return freeCursor{}, ErrCorrupt
		}
		if off >= keyOffset(p.entry(0).key) && (p.link() == 0 || off <= keyOffset(p.entry(p.count()-1).key)) {
			return freeCursor{off: t.freeAt, prev: t.freePrev, p: p, i: p.lower(spaceKey(off), true) - 1}, nil
		}
	}
	c := freeCursor{off: t.sb.FreeRoot, p: root}
	for {
		c.i = c.p.lower(spaceKey(off), true) - 1
		if c.i+1 < c.p.count() || c.p.link() == 0 {
			return c, nil
		}
		next, e := c.advance(t)
		if e != nil {
			return c, e
		}
		if keyOffset(next.p.entry(0).key) > off {
			return c, nil
		}
		c = next
	}
}
func putSpan(b []byte, i int, x allocation) {
	a := 32 + 16*i
	k := spaceKey(x.off)
	copy(b[a:a+8], k[:8])
	diskOrder.PutUint64(b[a+8:], x.n)
}

// splice changes up to two adjacent entries in a private redo image. It
// never overwrites a borrowed mapping or a published checkpoint layer.
func (t *transaction) splice(c freeCursor, remove int, add ...allocation) error {
	// Splits, unlinks and folds invalidate both cached addresses.
	t.freeAt = 0
	p := c.p
	n := p.count()
	next := p.link()
	after := n - remove + len(add)
	if c.i < 0 || c.i+remove > n || after > freeSlots+1 {
		return ErrCorrupt
	}
	if after == 0 && (c.prev != 0 || next != 0) {
		if c.prev == 0 {
			t.sb.FreeRoot = next
		} else {
			prev, e := t.readTreeView(c.prev)
			if e != nil {
				return e
			}
			if prev.link() != c.off {
				return ErrCorrupt
			}
			b, e := t.editableTreePage(c.prev, prev)
			if e != nil {
				return e
			}
			t.finishList(b, prev.count(), next)
		}
		t.release(c.off, PageSize, true)
		return nil
	}
	if after > freeSlots {
		// Select the link storage with normal pin, quota and journal exclusions.
		// metaPage queues its own claim, so publish both halves before finalize.
		right, e := t.metaPage()
		t.freeAt = 0 // metaPage performed its own search before the split.
		if e != nil {
			return e
		}
		if e = t.reservePage(right); e != nil {
			return e
		}
		rb := make([]byte, PageSize)
		mid := after / 2
		for j := mid; j < after; j++ {
			var x allocation
			if j >= c.i && j < c.i+len(add) {
				x = add[j-c.i]
			} else {
				src := j
				if j >= c.i {
					src += remove - len(add)
				}
				ent := p.entry(src)
				x = allocation{off: keyOffset(ent.key), n: ent.value}
			}
			putSpan(rb, j-mid, x)
		}
		t.finishList(rb, after-mid, next)
		t.pages[right] = rb
		next = right
		after = mid
	}
	b, e := t.editableTreePage(c.off, p)
	if e != nil {
		return e
	}
	if c.i+len(add) < after {
		copy(b[32+16*(c.i+len(add)):32+16*after], b[32+16*(c.i+remove):32+16*n])
	}
	for j, x := range add {
		if c.i+j < after {
			putSpan(b, c.i+j, x)
		}
	}
	if after < n {
		clear(b[32+16*after : 32+16*n])
	}
	t.finishList(b, after, next)
	// A link may itself separate two free runs. Reclaim it as soon as the
	// neighbouring records fit with spare room, even if it is never empty.
	// Only inspect the touched link and its immediate neighbour.
	if remove > len(add) && next != 0 && after <= freeSlots/3 {
		return t.foldNext(b, after, next)
	}
	if c.prev != 0 && next == p.link() {
		t.freeAt, t.freePrev = c.off, c.prev
	}
	return nil
}
func (t *transaction) claimList(root transactionTreeView, off, n uint64) error {
	c, e := t.locate(root, off)
	if e != nil {
		return e
	}
	if c.i < 0 || n == 0 {
		return ErrCorrupt
	}
	x := c.p.entry(c.i)
	a := keyOffset(x.key)
	if off < a || off-a > x.value || n > x.value-(off-a) {
		return ErrCorrupt
	}
	end := a + x.value
	left, right := allocation{off: a, n: off - a}, allocation{off: off + n, n: end - off - n}
	switch {
	case left.n > 0 && right.n > 0:
		return t.splice(c, 1, left, right)
	case left.n > 0:
		return t.splice(c, 1, left)
	case right.n > 0:
		return t.splice(c, 1, right)
	default:
		return t.splice(c, 1)
	}
}
func (t *transaction) releaseList(root transactionTreeView, off, n uint64) error {
	if off < treeStart || off > t.sb.Identity.Size || n == 0 || n > t.sb.Identity.Size-off {
		return ErrCorrupt
	}
	c, e := t.locate(root, off)
	if e != nil {
		return e
	}
	r := allocation{off: off, n: n}
	left := false
	if c.i >= 0 {
		x := c.p.entry(c.i)
		a := keyOffset(x.key)
		if a+x.value > off {
			return ErrCorrupt
		}
		if a+x.value == off {
			r.off = a
			r.n += x.value
			left = true
		}
	}
	q := c
	q.i++
	if q.i == q.p.count() && q.p.link() != 0 {
		q, e = q.advance(t)
		if e != nil {
			return e
		}
	}
	if q.i < q.p.count() {
		x := q.p.entry(q.i)
		a := keyOffset(x.key)
		if off+n > a {
			return ErrCorrupt
		}
		if off+n == a {
			r.n += x.value
			if !left {
				return t.splice(q, 1, r)
			}
			if q.off == c.off {
				return t.splice(c, 2, r)
			}
			if e = t.splice(q, 1); e != nil {
				return e
			}
			// Removing an empty successor can change the predecessor's link.
			c.p, e = t.readTreeView(c.off)
			if e != nil {
				return e
			}
		}
	}
	if left {
		return t.splice(c, 1, r)
	}
	c.i++
	return t.splice(c, 0, r)
}

func decodedListReader(read func(uint64) (treeNode, error)) func(uint64) (transactionTreeView, error) {
	return func(a uint64) (transactionTreeView, error) {
		n, e := read(a)
		return transactionTreeView{decoded: n}, e
	}
}
func walkList(read func(uint64) (treeNode, error), n treeNode, fn func(treeEntry) error) error {
	p := transactionTreeView{decoded: n}
	for {
		for i := 0; i < p.count(); i++ {
			if e := fn(p.entry(i)); e != nil {
				return e
			}
		}
		if p.link() == 0 {
			return nil
		}
		q, e := nextListPage(decodedListReader(read), p)
		if e != nil {
			return e
		}
		p = q
	}
}
func listNeighbor(read func(uint64) (treeNode, error), n treeNode, k indexKey, ceil bool) (treeEntry, bool, error) {
	return listNeighborView(decodedListReader(read), transactionTreeView{decoded: n}, k, ceil)
}
func listNeighborView(read func(uint64) (transactionTreeView, error), p transactionTreeView, k indexKey, ceil bool) (treeEntry, bool, error) {
	var best treeEntry
	found := false
	for {
		i := p.lower(k, !ceil)
		if ceil && i < p.count() {
			return p.entry(i), true, nil
		}
		if !ceil && i > 0 {
			best = p.entry(i - 1)
			found = true
		}
		if i < p.count() || p.link() == 0 {
			return best, found, nil
		}
		q, e := nextListPage(read, p)
		if e != nil {
			return treeEntry{}, false, e
		}
		p = q
	}
}

func (t *transaction) foldNext(b []byte, count int, next uint64) error {
	p, e := t.readTreeView(next)
	if e != nil {
		return e
	}
	if p.kind() != treeFree || p.level() != 0 || p.count() == 0 {
		return ErrCorrupt
	}
	if count+p.count() > freeSlots*3/4 {
		return nil
	}
	if keyOffset(p.entry(0).key) < binary.BigEndian.Uint64(b[32+16*(count-1):])+diskOrder.Uint64(b[40+16*(count-1):]) {
		return ErrCorrupt
	}
	for i := 0; i < p.count(); i++ {
		x := p.entry(i)
		putSpan(b, count+i, allocation{off: keyOffset(x.key), n: x.value})
	}
	t.finishList(b, count+p.count(), p.link())
	t.release(next, PageSize, true)
	return nil
}
