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

const maxTreeEntries = (PageSize - 36) / 16

type treeEntry struct {
	key                     indexKey
	value, maximum, aligned uint64
}
type treeNode struct {
	kind, level uint8
	entries     []treeEntry
	nextFree    uint64
}

func treeStride(kind, level uint8) int {
	if kind == treeFree && level > 0 {
		return 32
	}
	return treeKeyBytes(kind) + 8
}
func (n treeNode) capacity() int {
	return (PageSize - 36) / treeStride(n.kind, n.level)
}
func encodeNode(n treeNode, id ID, generation uint64) []byte {
	if n.kind == treeObjects && len(n.entries) > n.capacity() {
		return encodeCompact(n, id, generation)
	}
	return encodeLegacyNode(n, id, generation)
}
func encodeLegacyNode(n treeNode, id ID, generation uint64) []byte {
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
	page, err := parseRawTreePage(b, id)
	if err != nil {
		return treeNode{}, err
	}
	return page.decode(nil), nil
}

func (p rawTreePage) decode(entries []treeEntry) treeNode {
	if cap(entries) < p.count {
		entries = make([]treeEntry, p.count)
	}
	entries = entries[:p.count]
	for i := range entries {
		entries[i] = p.entry(i)
	}
	return treeNode{kind: p.kind, level: p.level, entries: entries, nextFree: p.nextFree}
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
	if e == nil && string(b[:4]) != "BPT3" {
		v.nodes.putTagged(off, n, tag)
	}
	return n, e
}

// readNode borrows immutable cached entries for inspection only. Its result must
// never be edited or retained past the enclosing volume operation. Transaction
// page/spill overlays keep their existing precedence and full page validation.
func (t *transaction) readNode(off uint64) (treeNode, error) {
	b, local, err := t.nodePage(off)
	if err != nil {
		return treeNode{}, err
	}
	if local {
		return decodeNode(b, t.sb.Identity.VolumeID)
	}
	return t.v.node(off)
}

// node gives mutation paths private entries; committed cache slices never leak
// into an edit.
func (t *transaction) node(off uint64) (treeNode, error) {
	p, err := t.readTreeView(off)
	if err != nil {
		return treeNode{}, err
	}
	return p.editable(nil), nil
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

func (t *transaction) putNode(off uint64, n treeNode) {
	delete(t.prepaidPages, off) // Re-encoding allocates a new image; external preimages remain owned.
	if t.reservePage(off) != nil {
		return
	}
	if t.nativeObjects(n.kind) {
		t.pages[off] = encodeCompact(n, t.sb.Identity.VolumeID, t.sb.Generation+1)
		return
	}
	// An existing directory is already a sparse index of byte ranges.
	// Upgrade just its edited leaves. Each child is a self-contained list
	// until the last branch collapses and the root can grow by links.
	if t.sb.Format >= 9 && n.kind == treeFree && n.level == 0 {
		b := make([]byte, PageSize)
		for i, x := range n.entries {
			putSpan(b, i, allocation{off: keyOffset(x.key), n: x.value})
		}
		t.finishList(b, len(n.entries), n.nextFree)
		t.pages[off] = b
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
	return t.insertChild(off, key, value, transactionTreeView{})
}

func (t *transaction) insertChild(off uint64, key indexKey, value uint64, parent transactionTreeView) (treeEntry, *treeEntry, error) {
	p, err := t.readChildView(off, parent)
	if err != nil {
		return treeEntry{}, nil, err
	}
	if parent.level() > 0 && !treeViewChildValid(parent, p) {
		return treeEntry{}, nil, ErrCorrupt
	}
	var i int
	entry := treeEntry{key: key, value: value}
	var split *treeEntry
	if p.level() == 0 {
		i = p.lower(key, false)
	} else {
		i = max(0, p.lower(key, true)-1)
		entry, split, err = t.insertChild(p.entry(i).value, key, value, p)
		if err != nil {
			return treeEntry{}, nil, err
		}
	}
	// Retain the lower fence across changes to the first live child key.
	if t.nativeObjects(p.kind()) && p.level() > 0 && lessKey(p.entry(i).key, entry.key) {
		entry.key = p.entry(i).key
	}
	if p.kind() != treeFree && split == nil && i < p.count() && p.entry(i) == entry {
		return treeEntry{key: p.entry(0).key, value: off}, nil, nil
	}
	if p.raw.width != 0 && p.level() == 0 && t.nativeObjects(p.kind()) {
		if out, done, err := t.editCompactLeaf(off, p.raw, i, entry, false); done {
			return out, nil, err
		}
	}
	return t.editNode(off, p, i, entry, split)
}

// Decode into one bounded stack frame after descent. The smallest entry is
// a free extent (16 bytes). One extra slot holds the entry before a split.
// putNode encodes both halves before this scratch space goes out of scope.
func (t *transaction) editNode(off uint64, p transactionTreeView, i int, entry treeEntry, split *treeEntry) (treeEntry, *treeEntry, error) {
	var scratch [maxTreeEntries + 1]treeEntry
	n := p.editable(scratch[:0])
	if n.level == 0 && (i == len(n.entries) || n.entries[i].key != entry.key) {
		split = &entry
	} else {
		if split == nil && n.entries[i] == entry {
			return t.summary(off, n), nil, nil
		}
		n.entries[i] = entry
		i++
	}
	if split != nil {
		n.entries = append(n.entries, treeEntry{})
		copy(n.entries[i+1:], n.entries[i:])
		n.entries[i] = *split
	}
	if t.fitsNode(n) {
		t.putNode(off, n)
		return t.summary(off, n), nil, nil
	}
	rightOff, e := t.metaPage()
	if e != nil {
		return treeEntry{}, nil, e
	}
	mid := len(n.entries) / 2
	right := treeNode{kind: n.kind, level: n.level, entries: n.entries[mid:]}
	n.entries = n.entries[:mid]
	t.putNode(off, n)
	t.putNode(rightOff, right)
	if n.kind == treeFree {
		t.freeSiblings = append(t.freeSiblings, rightOff)
	}
	r := t.summary(rightOff, right)
	if t.nativeObjects(n.kind) && n.level == 0 {
		r.key = splitFence(n.entries[mid-1].key, r.key)
	}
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
		if t.nativeObjects(old.kind) {
			// The first child covers everything before the second fence, so its
			// lower bound may drop the same trailing bytes as the second.
			left.key = splitFence(right.key, left.key)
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
func (t *transaction) deleteLeaf(off uint64, p transactionTreeView, key indexKey) (treeEntry, error) {
	var scratch [maxTreeEntries]treeEntry
	n := p.editable(scratch[:0])
	i := p.lower(key, false)
	if i < p.count() && n.entries[i].key == key {
		n.entries = append(n.entries[:i], n.entries[i+1:]...)
		t.putNode(off, n)
	}
	return t.summary(off, n), nil
}

func (t *transaction) deleteAt(off uint64, key indexKey) (treeEntry, error) {
	return t.deleteChild(off, key, transactionTreeView{})
}
func (t *transaction) deleteChild(off uint64, key indexKey, parent transactionTreeView) (treeEntry, error) {
	page, e := t.readChildView(off, parent)
	if e != nil {
		return treeEntry{}, e
	}
	if parent.level() > 0 && !treeViewChildValid(parent, page) {
		return treeEntry{}, ErrCorrupt
	}
	if page.level() == 0 {
		if page.raw.width != 0 && t.nativeObjects(page.kind()) {
			if out, done, err := t.editCompactLeaf(off, page.raw, page.lower(key, false), treeEntry{key: key}, true); done {
				return out, err
			}
		}
		return t.deleteLeaf(off, page, key)
	}
	i := max(0, page.lower(key, true)-1)
	entry, e := t.deleteChild(page.entry(i).value, key, page)
	if e != nil {
		return treeEntry{}, e
	}
	child, e := t.readTreeView(entry.value)
	if e != nil {
		return treeEntry{}, e
	}
	if child.count() > 0 && t.nativeObjects(page.kind()) {
		// Deletion never lowers an existing fence. Leave nonempty nodes
		// in place, avoiding churn and parent separator growth on delete.
		return treeEntry{key: page.entry(0).key, value: off}, nil
	}
	n := page.editable(nil)
	if child.count() == 0 {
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
	n, e := t.readTreeView(*root)
	if e != nil {
		return e
	}
	if n.level() > 0 && n.count() == 1 && !(n.kind() == treeFree && t.inClaim) {
		old := *root
		*root = n.entry(0).value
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

func lookupFromNode(read func(uint64) (treeNode, error), n treeNode, key indexKey, rawLeaf func(uint64) (rawTreePage, error)) (uint64, error) {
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
			page, err := rawLeaf(off)
			if err != nil {
				return 0, err
			}
			if page.level != 0 || page.kind != n.kind {
				return 0, ErrCorrupt
			}
			return page.find(key), nil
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
	if n.nextFree != 0 {
		return walkList(read, n, fn)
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
		return v.lookupReceipt(id)
	}
	// Published views identify each canonical or overlay page by its
	// immutable metadata tag. Uncached readers keep the raw page walk.
	if key[0] == 0 && v.immutableMetadata && v.sb.Format < compactFormat {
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
			return lookupFromNode(v.node, root, key, v.rawTreePage)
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
	if n.nextFree != 0 {
		return listNeighbor(read, n, key, ceil)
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
