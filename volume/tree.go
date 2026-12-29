// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"encoding/binary"
	"sort"
)

type indexKey [65]byte
type indexEntry struct {
	Key   indexKey
	Value uint64
}

func objectKey(k Key) (x indexKey)     { copy(x[1:17], k.Bucket[:]); copy(x[17:], k.Object[:]); return }
func requestKey(id ID) (x indexKey)    { x[0] = 1; copy(x[1:17], id[:]); return }
func receiptKey(id ID) (x indexKey)    { copy(x[:16], id[:]); return }
func (x indexKey) object() (k Key)     { copy(k.Bucket[:], x[1:17]); copy(k.Object[:], x[17:]); return }
func lessKey(a, b indexKey) bool       { return bytes.Compare(a[:], b[:]) < 0 }
func spaceKey(off uint64) (x indexKey) { binary.BigEndian.PutUint64(x[:8], off); return }
func keyOffset(x indexKey) uint64      { return binary.BigEndian.Uint64(x[:8]) }

const treeObjects = 1
const treeFree = 2
const treeReceipts = 3
const treeOutcomes = 4

func treeKeyBytes(kind uint8) int {
	switch kind {
	case treeOutcomes:
		return 65
	case treeFree:
		return 8
	case treeReceipts:
		return 16
	default:
		return 49
	}
}

type treeEntry struct {
	key                     indexKey
	value, maximum, aligned uint64
}
type treeNode struct {
	kind, level uint8
	entries     []treeEntry
}

func (n treeNode) capacity() int {
	size := treeKeyBytes(n.kind) + 8
	if n.kind == treeFree {
		if n.level > 0 {
			size = 32
		}
	}
	return (PageSize - 36) / size
}
func encodeNode(n treeNode, id ID, generation uint64) []byte {
	b := make([]byte, PageSize)
	copy(b, "BPT2")
	b[4] = n.kind
	b[5] = n.level
	diskOrder.PutUint16(b[6:], uint16(len(n.entries)))
	diskOrder.PutUint64(b[8:], generation)
	copy(b[16:32], id[:])
	at := 32
	for _, e := range n.entries {
		keylen := treeKeyBytes(n.kind)
		copy(b[at:], e.key[:keylen])
		at += keylen
		diskOrder.PutUint64(b[at:], e.value)
		at += 8
		if n.kind == treeFree && n.level > 0 {
			diskOrder.PutUint64(b[at:], e.maximum)
			diskOrder.PutUint64(b[at+8:], e.aligned)
			at += 16
		}
	}
	diskOrder.PutUint32(b[PageSize-4:], checksum(b[:PageSize-4]))
	return b
}
func decodeNode(b []byte, id ID) (treeNode, error) {
	var n treeNode
	if len(b) != PageSize || string(b[:4]) != "BPT2" || !bytes.Equal(b[16:32], id[:]) || checksum(b[:PageSize-4]) != diskOrder.Uint32(b[PageSize-4:]) {
		return n, ErrCorrupt
	}
	n.kind = b[4]
	n.level = b[5]
	count := int(diskOrder.Uint16(b[6:]))
	if n.kind < 1 || n.kind > treeOutcomes || n.level > 32 || count > n.capacity() || n.level > 0 && count == 0 {
		return n, ErrCorrupt
	}
	// The validated page entry count bounds this allocation before decoding.
	if count > 0 {
		n.entries = make([]treeEntry, 0, count)
	}
	at := 32
	for i := 0; i < count; i++ {
		var e treeEntry
		keylen := treeKeyBytes(n.kind)
		copy(e.key[:], b[at:at+keylen])
		at += keylen
		e.value = diskOrder.Uint64(b[at:])
		at += 8
		if n.kind == treeFree && n.level > 0 {
			e.maximum = diskOrder.Uint64(b[at:])
			e.aligned = diskOrder.Uint64(b[at+8:])
			at += 16
		}
		if i > 0 && !lessKey(n.entries[i-1].key, e.key) {
			return n, ErrCorrupt
		}
		n.entries = append(n.entries, e)
	}
	return n, nil
}

// Each descent must lower the level exactly once and retain the tree kind.
// CRCs validate page bytes, not their graph: this also rejects multi-page
// cycles without unbounded recursion or an object-count-sized visited set.
func checkTreeChild(read func(uint64) (treeNode, error), parent treeNode, off uint64) error {
	child, err := read(off)
	if err != nil {
		return err
	}
	return validateTreeChild(parent, child)
}

func validateTreeChild(parent, child treeNode) error {
	if parent.level == 0 || child.level != parent.level-1 || child.kind != parent.kind {
		return ErrCorrupt
	}
	return nil
}

func (v *Volume) node(off uint64) (treeNode, error) {
	tag := v.metadataIdentity(off)
	if n, ok := v.nodes.getTagged(off, tag); ok {
		return n, nil
	}
	b, e := v.readOnlyPage(off)
	if e != nil {
		return treeNode{}, e
	}
	n, e := decodeNode(b, v.sb.Identity.VolumeID)
	if e == nil {
		v.nodes.putTagged(off, n, tag)
	}
	return n, e
}

// readNode borrows immutable cached entries for inspection only. Its result must
// never be edited or retained past the enclosing volume operation. Transaction
// page/spill overlays keep their existing precedence and full page validation.
func (t *transaction) readNode(off uint64) (treeNode, error) {
	return t.loadNode(off, false)
}

// node gives mutation paths private entries; committed cache slices never leak
// into an edit. Decoded dirty pages already have private entry slices.
func (t *transaction) node(off uint64) (treeNode, error) {
	return t.loadNode(off, true)
}

// nodePage selects only transaction-local overlays; committed pages retain the
// existing bounded decoded-node cache. Readers and editors share this ordering.
func (t *transaction) nodePage(off uint64) ([]byte, bool, error) {
	_, spilled := t.spilled[off]
	if t.acceptedPages != nil {
		flag, err := t.acceptedPages.flag(off)
		if err != nil {
			return nil, false, err
		}
		spilled = spilled || flag != 0
	}
	if t.pages[off] != nil || spilled {
		b, err := t.page(off)
		return b, true, err
	}
	return nil, false, nil
}

// inspectNode reports ownership AT LOAD. Recursive edits may later dirty this
// address, but cannot turn an earlier borrowed cached slice into owned memory.
func (t *transaction) inspectNode(off uint64) (treeNode, bool, error) {
	b, overlay, err := t.nodePage(off)
	if err != nil {
		return treeNode{}, false, err
	}
	if overlay {
		n, err := decodeNode(b, t.sb.Identity.VolumeID)
		return n, false, err
	}
	n, err := t.v.node(off)
	return n, true, err
}
func ownNodeEntries(n *treeNode, borrowed bool) {
	if borrowed {
		n.entries = append([]treeEntry(nil), n.entries...)
	}
}
func (t *transaction) loadNode(off uint64, mutable bool) (treeNode, error) {
	n, borrowed, err := t.inspectNode(off)
	if err == nil && mutable {
		ownNodeEntries(&n, borrowed)
	}
	return n, err
}

func (t *transaction) putNode(off uint64, n treeNode) {
	delete(t.prepaidPages, off) // Re-encoding allocates a new image; external preimages remain owned.
	if t.reservePage(off) != nil {
		return
	}
	t.pages[off] = encodeNode(n, t.sb.Identity.VolumeID, t.sb.Generation+1)
}
func childIndex(n treeNode, key indexKey) int {
	i := sort.Search(len(n.entries), func(i int) bool { return lessKey(key, n.entries[i].key) }) - 1
	if i < 0 {
		i = 0
	}
	return i
}
func (t *transaction) summary(off uint64, n treeNode) treeEntry {
	e := treeEntry{value: off}
	if len(n.entries) == 0 {
		return e
	}
	e.key = n.entries[0].key
	if n.kind == treeFree {
		for _, x := range n.entries {
			if n.level == 0 {
				start := keyOffset(x.key)
				e.maximum = max(e.maximum, x.value)
				if align(start) < start+x.value {
					e.aligned = max(e.aligned, start+x.value-align(start))
				}
			} else {
				e.maximum = max(e.maximum, x.maximum)
				e.aligned = max(e.aligned, x.aligned)
			}
		}
	}
	return e
}
func (t *transaction) insertAt(off uint64, key indexKey, value uint64) (treeEntry, *treeEntry, error) {
	n, borrowed, e := t.inspectNode(off)
	if e != nil {
		return treeEntry{}, nil, e
	}
	if n.level == 0 {
		i := sort.Search(len(n.entries), func(i int) bool { return !lessKey(n.entries[i].key, key) })
		if i < len(n.entries) && n.entries[i].key == key {
			if n.entries[i].value == value {
				return t.summary(off, n), nil, nil
			}
			ownNodeEntries(&n, borrowed)
			n.entries[i].value = value
		} else {
			ownNodeEntries(&n, borrowed)
			n.entries = append(n.entries, treeEntry{})
			copy(n.entries[i+1:], n.entries[i:])
			n.entries[i] = treeEntry{key: key, value: value}
		}
	} else {
		i := childIndex(n, key)
		if e := checkTreeChild(t.readNode, n, n.entries[i].value); e != nil {
			return treeEntry{}, nil, e
		}
		a, b, e := t.insertAt(n.entries[i].value, key, value)
		if e != nil {
			return treeEntry{}, nil, e
		}
		if b == nil && n.entries[i] == a {
			return t.summary(off, n), nil, nil
		}
		ownNodeEntries(&n, borrowed)
		n.entries[i] = a
		if b != nil {
			n.entries = append(n.entries, treeEntry{})
			copy(n.entries[i+2:], n.entries[i+1:])
			n.entries[i+1] = *b
		}
	}
	if len(n.entries) <= n.capacity() {
		t.putNode(off, n)
		return t.summary(off, n), nil, nil
	}
	rightOff, e := t.metaPage()
	if e != nil {
		return treeEntry{}, nil, e
	}
	mid := len(n.entries) / 2
	right := treeNode{kind: n.kind, level: n.level, entries: append([]treeEntry(nil), n.entries[mid:]...)}
	n.entries = n.entries[:mid]
	t.putNode(off, n)
	t.putNode(rightOff, right)
	if n.kind == treeFree {
		t.freeSiblings = append(t.freeSiblings, rightOff)
	}
	r := t.summary(rightOff, right)
	return t.summary(off, n), &r, nil
}
func (t *transaction) set(root *uint64, key indexKey, value uint64) (err error) {
	defer func() {
		if t.resourceErr != nil {
			err = t.resourceErr
		}
	}()
	if t.resourceErr != nil {
		return t.resourceErr
	}
	if root == &t.sb.ObjectRoot {
		t.v.addMembershipKey(key)
		if t.changed == nil {
			t.changed = make(map[indexKey]bool)
		}
		t.changed[key] = true
	}
	count := len(t.freeSiblings)
	defer func() { t.freeSiblings = t.freeSiblings[:count] }()
	left, right, e := t.insertAt(*root, key, value)
	if e != nil {
		return e
	}
	if right != nil {
		old, e := t.readNode(*root)
		if e != nil {
			return e
		}
		off, e := t.metaPage()
		if e != nil {
			return e
		}
		t.putNode(off, treeNode{kind: old.kind, level: old.level + 1, entries: []treeEntry{left, *right}})
		*root = off
	}
	return nil
}

// replaceKeyAt changes one free-range boundary without changing the number of
// entries. The caller has checked its global predecessor/successor bounds.
func (t *transaction) replaceKeyAt(off uint64, key, next indexKey, value uint64) (treeEntry, error) {
	n, e := t.node(off)
	if e != nil {
		return treeEntry{}, e
	}
	if n.kind != treeFree {
		return treeEntry{}, ErrCorrupt
	}
	if n.level == 0 {
		i := sort.Search(len(n.entries), func(i int) bool { return !lessKey(n.entries[i].key, key) })
		if i == len(n.entries) || n.entries[i].key != key {
			return treeEntry{}, ErrCorrupt
		}
		if i > 0 && !lessKey(n.entries[i-1].key, next) || i+1 < len(n.entries) && !lessKey(next, n.entries[i+1].key) {
			return treeEntry{}, ErrCorrupt
		}
		n.entries[i].key = next
		n.entries[i].value = value
	} else {
		if len(n.entries) == 0 {
			return treeEntry{}, ErrCorrupt
		}
		i := childIndex(n, key)
		if e := checkTreeChild(t.readNode, n, n.entries[i].value); e != nil {
			return treeEntry{}, e
		}
		entry, e := t.replaceKeyAt(n.entries[i].value, key, next, value)
		if e != nil {
			return treeEntry{}, e
		}
		n.entries[i] = entry
	}
	t.putNode(off, n)
	return t.summary(off, n), nil
}
func (t *transaction) deleteAt(off uint64, key indexKey) (treeEntry, error) {
	n, e := t.node(off)
	if e != nil {
		return treeEntry{}, e
	}
	if n.level == 0 {
		i := sort.Search(len(n.entries), func(i int) bool { return !lessKey(n.entries[i].key, key) })
		if i == len(n.entries) || n.entries[i].key != key {
			return t.summary(off, n), nil
		}
		n.entries = append(n.entries[:i], n.entries[i+1:]...)
	} else {
		if len(n.entries) == 0 {
			return treeEntry{}, ErrCorrupt
		}
		i := childIndex(n, key)
		if e := checkTreeChild(t.readNode, n, n.entries[i].value); e != nil {
			return treeEntry{}, e
		}
		entry, e := t.deleteAt(n.entries[i].value, key)
		if e != nil {
			return treeEntry{}, e
		}
		child, e := t.readNode(entry.value)
		if e != nil {
			return treeEntry{}, e
		}
		if len(child.entries) == 0 {
			t.release(entry.value, PageSize, true)
			n.entries = append(n.entries[:i], n.entries[i+1:]...)
		} else {
			n.entries[i] = entry
			// A claim can replace one free extent with two remainders. Merging
			// here and immediately splitting again creates new pending metadata
			// claims faster than finalize can consume them.
			if len(n.entries) > 1 && !(n.kind == treeFree && t.inClaim) {
				j := i + 1
				if j >= len(n.entries) {
					j = i - 1
				}
				a, b := i, j
				if a > b {
					a, b = b, a
				}
				if e := checkTreeChild(t.readNode, n, n.entries[j].value); e != nil {
					return treeEntry{}, e
				}
				ln, e := t.readNode(n.entries[a].value)
				if e != nil {
					return treeEntry{}, e
				}
				rn, e := t.readNode(n.entries[b].value)
				if e != nil {
					return treeEntry{}, e
				}
				if len(ln.entries)+len(rn.entries) <= ln.capacity() {
					// Sibling inspection borrows cached entries; only an actual
					// merge owns a combined slice before changing the left page.
					entries := make([]treeEntry, 0, len(ln.entries)+len(rn.entries))
					entries = append(entries, ln.entries...)
					ln.entries = append(entries, rn.entries...)
					t.putNode(n.entries[a].value, ln)
					t.release(n.entries[b].value, PageSize, true)
					n.entries[a] = t.summary(n.entries[a].value, ln)
					n.entries = append(n.entries[:b], n.entries[b+1:]...)
				}
			}
		}
	}
	if len(n.entries) == 0 {
		n.level = 0
	}
	t.putNode(off, n)
	return t.summary(off, n), nil
}
func (t *transaction) remove(root *uint64, key indexKey) (err error) {
	defer func() {
		if t.resourceErr != nil {
			err = t.resourceErr
		}
	}()
	if t.resourceErr != nil {
		return t.resourceErr
	}
	if root == &t.sb.ObjectRoot {
		if t.changed == nil {
			t.changed = make(map[indexKey]bool)
		}
		t.changed[key] = true
	}
	_, e := t.deleteAt(*root, key)
	if e != nil {
		return e
	}
	n, e := t.readNode(*root)
	if e != nil {
		return e
	}
	if n.level > 0 && len(n.entries) == 1 && !(n.kind == treeFree && t.inClaim) {
		old := *root
		*root = n.entries[0].value
		t.release(old, PageSize, true)
	}
	return nil
}
func treeLookup(read func(uint64) (treeNode, error), root uint64, key indexKey) (uint64, error) {
	n, err := read(root)
	if err != nil {
		return 0, err
	}
	return lookupFromNode(read, n, key, nil)
}

func lookupFromNode(read func(uint64) (treeNode, error), n treeNode, key indexKey, rawLeaf func(uint64, indexKey) (uint64, error)) (uint64, error) {
	for depth := 0; depth < 33; depth++ {
		if len(n.entries) == 0 {
			return 0, nil
		}
		if n.level == 0 {
			i := sort.Search(len(n.entries), func(i int) bool { return !lessKey(n.entries[i].key, key) })
			if i < len(n.entries) && n.entries[i].key == key {
				return n.entries[i].value, nil
			}
			return 0, nil
		}
		off := n.entries[childIndex(n, key)].value
		if n.level == 1 && rawLeaf != nil {
			return rawLeaf(off, key)
		}
		child, err := read(off)
		if err != nil {
			return 0, err
		}
		if err = validateTreeChild(n, child); err != nil {
			return 0, err
		}
		n = child
	}
	return 0, ErrCorrupt
}
func treeWalk(read func(uint64) (treeNode, error), root uint64, fn func(treeEntry) error) error {
	n, e := read(root)
	if e != nil {
		return e
	}
	for _, x := range n.entries {
		if n.level == 0 {
			e = fn(x)
		} else {
			if e := checkTreeChild(read, n, x.value); e != nil {
				return e
			}
			e = treeWalk(read, x.value, fn)
		}
		if e != nil {
			return e
		}
	}
	return nil
}
func (v *Volume) lookup(key indexKey) (uint64, error) {
	if key[0] == 1 && v.sb.Format >= 6 && !v.sb.UpgradePending {
		if v.sb.ReceiptRoot == 0 {
			return 0, nil
		}
		var id ID
		copy(id[:], key[1:17])
		return treeLookup(v.node, v.sb.ReceiptRoot, receiptKey(id))
	}
	// Published views identify each canonical or overlay page by its
	// immutable metadata tag. Uncached readers keep the raw page walk.
	if key[0] == 0 && v.immutableMetadata {
		pages := v.nodes.capacity()
		if pages <= 0 {
			return v.lookupView(key)
		}
		root, err := v.node(v.sb.ObjectRoot)
		if err != nil {
			return 0, err
		}
		if root.kind != treeObjects {
			return 0, ErrCorrupt
		}
		// If even full leaves cannot fit, keep the branch pages hot
		// and search the mapped leaf directly without allocating its entries.
		if v.sb.Objects > uint64(pages)*uint64(root.capacity()) {
			return lookupFromNode(v.node, root, key, v.lookupObjectLeaf)
		}
		return lookupFromNode(v.node, root, key, nil)
	}
	return v.lookupView(key)
}
func (v *Volume) walkIndex(fn func(indexEntry) error) error {
	return v.walkIndexBounds(indexKey{}, indexKey{0xff}, fn)
}

// neighbor descends only the search path (and, at a boundary, its neighboring
// subtree). Freelist coalescing and exact claims do not scan the directory.
func treeNeighbor(read func(uint64) (treeNode, error), root uint64, key indexKey, ceil bool) (treeEntry, bool, error) {
	n, e := read(root)
	if e != nil {
		return treeEntry{}, false, e
	}
	if n.level == 0 {
		i := sort.Search(len(n.entries), func(i int) bool { return !lessKey(n.entries[i].key, key) })
		if ceil {
			if i < len(n.entries) {
				return n.entries[i], true, nil
			}
		} else {
			if i < len(n.entries) && n.entries[i].key == key {
				return n.entries[i], true, nil
			}
			if i > 0 {
				return n.entries[i-1], true, nil
			}
		}
		return treeEntry{}, false, nil
	}
	i := childIndex(n, key)
	if ceil {
		for ; i < len(n.entries); i++ {
			if e := checkTreeChild(read, n, n.entries[i].value); e != nil {
				return treeEntry{}, false, e
			}
			x, ok, e := treeNeighbor(read, n.entries[i].value, key, ceil)
			if e != nil || ok {
				return x, ok, e
			}
		}
	} else {
		for ; i >= 0; i-- {
			if e := checkTreeChild(read, n, n.entries[i].value); e != nil {
				return treeEntry{}, false, e
			}
			x, ok, e := treeNeighbor(read, n.entries[i].value, key, ceil)
			if e != nil || ok {
				return x, ok, e
			}
		}
	}
	return treeEntry{}, false, nil
}

// walkIndexBounds seeks to the lower bound before traversing leaves. Paged
// migration/cleanup must not rescan every preceding object or another bucket
// on every page. Bounds are inclusive lower / exclusive upper.
func (v *Volume) walkIndexBounds(lower, upper indexKey, fn func(indexEntry) error) error {
	if v.sb.Format < 6 || v.sb.UpgradePending || v.sb.ReceiptRoot == 0 || !lessKey(lower, upper) {
		return v.walkIndexView(&lower, &upper, fn)
	}
	requests, replicas := indexKey{1}, indexKey{2}
	if lessKey(lower, requests) {
		end := upper
		if lessKey(requests, end) {
			end = requests
		}
		if err := v.walkIndexView(&lower, &end, fn); err != nil {
			return err
		}
	}
	if lessKey(lower, replicas) && lessKey(requests, upper) {
		var from indexKey
		if !lessKey(lower, requests) {
			copy(from[:16], lower[1:17])
		}
		var to indexKey
		for i := 0; i < 16; i++ {
			to[i] = 0xff
		}
		to[16] = 1 // Strictly beyond the largest 16-byte receipt ID.
		if lessKey(upper, replicas) {
			copy(to[:16], upper[1:17])
			to[16] = 1 // Include the boundary ID; filter its full synthetic key below.
		}
		if err := treeWalkBounds(v.node, v.sb.ReceiptRoot, from, to, 0, func(x treeEntry) error {
			var id ID
			copy(id[:], x.key[:16])
			key := requestKey(id)
			if !lessKey(key, lower) && lessKey(key, upper) {
				return fn(indexEntry{Key: key, Value: x.value})
			}
			return nil
		}); err != nil {
			return err
		}
	}
	if lessKey(replicas, upper) {
		start := lower
		if lessKey(start, replicas) {
			start = replicas
		}
		return v.walkIndexView(&start, &upper, fn)
	}
	return nil
}
func treeWalkBounds(read func(uint64) (treeNode, error), root uint64, lower, upper indexKey, depth int, fn func(treeEntry) error) error {
	n, err := read(root)
	if err != nil {
		return err
	}
	return treeWalkBoundsNode(read, n, lower, upper, depth, fn)
}

// Carry the checked page into recursion: a bounded scan reads each selected
// page once, rather than reading the child again after topology validation.
func treeWalkBoundsNode(read func(uint64) (treeNode, error), n treeNode, lower, upper indexKey, depth int, fn func(treeEntry) error) error {
	if depth > 32 {
		return ErrCorrupt
	}
	if len(n.entries) == 0 {
		return nil
	}
	if n.level == 0 {
		start := sort.Search(len(n.entries), func(i int) bool { return !lessKey(n.entries[i].key, lower) })
		for _, entry := range n.entries[start:] {
			if !lessKey(entry.key, upper) {
				break
			}
			if err := fn(entry); err != nil {
				return err
			}
		}
		return nil
	}
	for _, entry := range n.entries[childIndex(n, lower):] {
		if !lessKey(entry.key, upper) {
			break
		}
		child, err := read(entry.value)
		if err != nil {
			return err
		}
		if err := validateTreeChild(n, child); err != nil {
			return err
		}
		if err := treeWalkBoundsNode(read, child, lower, upper, depth+1, fn); err != nil {
			return err
		}
	}
	return nil
}
