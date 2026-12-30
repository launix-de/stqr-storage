// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"encoding/binary"
	"math/bits"
)

// BPT3 stores object keys exactly once. The existing 32-byte page header
// is followed by the common prefix length, key width and common bytes.
// The next two bytes of each key occupy a contiguous array of signed
// comparison words. Leaf suffixes grow upward, uint64 offsets downward.
// Inner nodes pack offsets before suffixes. Their CRC covers the occupied
// part and readers reject nonzero padding. WAL still guards the whole page.
const (
	compactFormat = 9
	objectWidth   = 49
	headStart     = 96
	headCount     = 112
	suffixStart   = headStart + 2*headCount
	ptrEnd        = PageSize - 8
)

func compactFit(prefix, width int) int {
	return min(headCount, (ptrEnd-suffixStart)/(8+width-prefix-2))
}

// An internal entry is a lower bound. Newly split leaves need only the
// first differing byte of the right key after the shared part. Internal
// splits must promote the existing fence intact.
func splitFence(left, right indexKey) indexKey {
	for i := 0; i < objectWidth; i++ {
		if left[i] != right[i] {
			clear(right[i+1:])
			break
		}
	}
	return right
}

func compactShape(n treeNode) (prefix, width int) {
	if len(n.entries) == 0 {
		return 0, objectWidth
	}
	first, last := &n.entries[0].key, &n.entries[len(n.entries)-1].key
	for prefix < objectWidth-2 && first[prefix] == last[prefix] {
		prefix++
	}
	if n.level == 0 {
		return prefix, objectWidth
	}
	width = prefix + 2
	for i := range n.entries {
		for j := objectWidth; j > width; j-- {
			if n.entries[i].key[j-1] != 0 {
				width = j
				break
			}
		}
	}
	return
}

func (t *transaction) nativeObjects(kind uint8) bool {
	return t.sb.Format >= compactFormat && kind == treeObjects
}

func (t *transaction) fitsNode(n treeNode) bool {
	if len(n.entries) <= n.capacity() {
		return true
	}
	if !t.nativeObjects(n.kind) || len(n.entries) > headCount {
		return false
	}
	d, w := compactShape(n)
	return len(n.entries) <= compactFit(d, w)
}

// The old layout can fit 71 entries with no common prefix. Keep that
// encoding for the few shapes that would otherwise force a premature split.
func encodeCompact(n treeNode, id ID, generation uint64) []byte {
	d, w := compactShape(n)
	if len(n.entries) > compactFit(d, w) {
		return encodeLegacyNode(n, id, generation)
	}
	data := make([]byte, PageSize)
	copy(data, "BPT3")
	data[4], data[5] = treeObjects, n.level
	diskOrder.PutUint16(data[6:], uint16(len(n.entries)))
	copy(data[16:], id[:])
	data[32], data[33] = byte(d), byte(w)
	if d != 0 {
		copy(data[34:], n.entries[0].key[:d])
	}
	copy(data[headStart:], emptyHeads[:])
	at := suffixStart
	if n.level > 0 {
		at += len(n.entries) * 8
	}
	for i := range n.entries {
		e := &n.entries[i]
		putHead(data, i, e.key[d:])
		copy(data[at+i*(w-d-2):], e.key[d+2:w])
		if n.level > 0 {
			diskOrder.PutUint64(data[suffixStart+i*8:], e.value)
		} else {
			diskOrder.PutUint64(data[ptrAt(i):], e.value)
		}
	}
	end := PageSize - 4
	if n.level > 0 {
		end = at + len(n.entries)*(w-d-2)
	}
	sealCompact(data, generation, end)
	return data
}

func sealCompact(data []byte, generation uint64, end int) {
	diskOrder.PutUint64(data[8:], generation)
	diskOrder.PutUint32(data[PageSize-4:], checksum(data[:end]))
}

// Transform big-endian unsigned lexical order into signed word order.
// Padding sorts at the very end. SIMD ranks rely on validated padding.
var emptyHeads = func() (b [2 * headCount]byte) {
	for i := 0; i < headCount; i++ {
		diskOrder.PutUint16(b[i*2:], 0x7fff)
	}
	return
}()

func putHead(data []byte, i int, key []byte) {
	diskOrder.PutUint16(data[headStart+2*i:], binary.BigEndian.Uint16(key)^0x8000)
}
func (p rawTreePage) head(i int) uint16 { return diskOrder.Uint16(p.data[headStart+2*i:]) ^ 0x8000 }
func ptrAt(i int) int                   { return ptrEnd - 8*(i+1) }
func (p rawTreePage) suffix(i int) []byte {
	at := suffixStart + i*p.stride
	if p.level > 0 {
		at += 8 * p.count
	}
	return p.data[at : at+p.stride]
}
func (p rawTreePage) compactKey(i int) (k indexKey) {
	d := p.prefix
	copy(k[:d], p.data[34:])
	binary.BigEndian.PutUint16(k[d:], p.head(i))
	copy(k[d+2:], p.suffix(i))
	return
}

func (p rawTreePage) compactBounds() bool {
	if p.kind != treeObjects || p.prefix > objectWidth-2 || p.width > objectWidth || p.stride < 0 || p.level == 0 && p.width != objectWidth || p.count > compactFit(p.prefix, p.width) {
		return false
	}
	return true
}
func (p rawTreePage) validCompact() bool {
	if !p.compactBounds() {
		return false
	}
	end := PageSize - 4
	if p.level > 0 {
		end = suffixStart + p.count*(8+p.stride)
		if !bytes.Equal(p.data[end:PageSize-4], readViewZeros[:PageSize-4-end]) {
			return false
		}
	}
	if checksum(p.data[:end]) != diskOrder.Uint32(p.data[PageSize-4:]) {
		return false
	}
	if !bytes.Equal(p.data[headStart+p.count*2:suffixStart], emptyHeads[p.count*2:]) {
		return false
	}
	i := 0
	if useCompactSIMD {
		for ; i+16 < p.count; i += 16 {
			for mask := adjacentExceptions((*[34]byte)(p.data[headStart+2*i:])); mask != 0; mask &= mask - 1 {
				j := i + bits.TrailingZeros32(mask)/2
				if p.head(j) > p.head(j+1) || bytes.Compare(p.suffix(j), p.suffix(j+1)) >= 0 {
					return false
				}
			}
		}
	}
	for ; i+1 < p.count; i++ {
		a, b := p.head(i), p.head(i+1)
		if a > b || a == b && bytes.Compare(p.suffix(i), p.suffix(i+1)) >= 0 {
			return false
		}
	}
	return true
}

func (p rawTreePage) compactLower(k *indexKey, strict, simd bool) int {
	d, w := p.prefix, p.width
	if cmp := bytes.Compare(k[:d], p.data[34:34+d]); cmp != 0 {
		if cmp < 0 {
			return 0
		}
		return p.count
	}
	q := binary.BigEndian.Uint16(k[d:])
	var lo int
	if simd {
		lo = compactRank((*[2 * headCount]byte)(p.data[headStart:]), uint64(q))
	} else {
		hi := p.count
		for lo < hi {
			m := (lo + hi) >> 1
			if p.head(m) < q {
				lo = m + 1
			} else {
				hi = m
			}
		}
	}
	if lo >= p.count {
		return p.count
	}
	if p.head(lo) != q {
		return lo
	}
	// A compact separator is zero-extended, never a prefix wildcard.
	if w < objectWidth && !strict {
		for _, b := range k[w:objectWidth] {
			if b != 0 {
				strict = true
				break
			}
		}
	}
	// Sequential keys can share all comparison bits. Bound long runs by
	// binary search without burdening the usual unique-head case.
	if lo+3 < p.count && p.head(lo+3) == q {
		hi := p.count
		for lo < hi {
			m := (lo + hi) >> 1
			if p.head(m) > q {
				hi = m
				continue
			}
			c := bytes.Compare(p.suffix(m), k[d+2:w])
			if c < 0 || strict && c == 0 {
				lo = m + 1
			} else {
				hi = m
			}
		}
		return lo
	}
	for lo < p.count && p.head(lo) == q {
		c := bytes.Compare(p.suffix(lo), k[d+2:w])
		if c > 0 || !strict && c == 0 {
			break
		}
		lo++
	}
	return lo
}

// editCompactLeaf updates only the affected runs in a private redo image.
// The canonical mmap, pinned overlays and external prepared pages remain
// immutable until journal publication. Re-encoding is needed only for a
// new prefix or a split.
func (t *transaction) editCompactLeaf(off uint64, p rawTreePage, i int, e treeEntry, remove bool) (treeEntry, bool, error) {
	n, d := p.count, p.prefix
	if !bytes.Equal(e.key[:d], p.data[34:34+d]) {
		return treeEntry{}, false, nil
	}
	match := i < n && p.compactKey(i) == e.key
	if remove && !match {
		if n == 0 {
			return treeEntry{value: off}, true, nil
		}
		return treeEntry{key: p.compactKey(0), value: off}, true, nil
	}
	if !remove && !match && n >= compactFit(d, objectWidth) {
		return treeEntry{}, false, nil
	}
	data, err := t.editableTreePage(off, transactionTreeView{raw: p})
	if err != nil {
		return treeEntry{}, true, err
	}
	h := headStart + 2*i
	s := suffixStart + i*p.stride
	at := ptrAt(i)
	switch {
	case remove:
		copy(data[h:headStart+2*(n-1)], data[h+2:headStart+2*n])
		diskOrder.PutUint16(data[headStart+2*(n-1):], 0x7fff)
		copy(data[s:suffixStart+(n-1)*p.stride], data[s+p.stride:suffixStart+n*p.stride])
		clear(data[suffixStart+(n-1)*p.stride : suffixStart+n*p.stride])
		copy(data[ptrAt(n-1)+8:at+8], data[ptrAt(n-1):at])
		clear(data[ptrAt(n-1) : ptrAt(n-1)+8])
		n--
		if n == 0 {
			data[32] = 0
			clear(data[34:headStart])
		}
	case !match:
		copy(data[h+2:headStart+2*(n+1)], data[h:headStart+2*n])
		putHead(data, i, e.key[d:])
		copy(data[s+p.stride:suffixStart+(n+1)*p.stride], data[s:suffixStart+n*p.stride])
		copy(data[s:], e.key[d+2:objectWidth])
		copy(data[ptrAt(n):at], data[ptrAt(n)+8:at+8])
		n++
	}
	if !remove {
		diskOrder.PutUint64(data[at:], e.value)
	}
	diskOrder.PutUint16(data[6:], uint16(n))
	sealCompact(data, t.sb.Generation+1, PageSize-4)
	result := treeEntry{value: off}
	if n != 0 {
		p.data = data
		result.key = p.compactKey(0)
	}
	return result, true, nil
}
