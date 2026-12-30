// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"sort"
)

// A transaction borrows cached entries or encoded bytes until its next
// edit. Only materialize entries when an edit actually changes the page.
type transactionTreeView struct {
	decoded treeNode
	raw     rawTreePage
}

func (t *transaction) readTreeView(off uint64) (transactionTreeView, error) {
	return t.readChildView(off, transactionTreeView{})
}
func (t *transaction) readChildView(off uint64, parent transactionTreeView) (transactionTreeView, error) {
	b, overlay, err := t.nodePage(off)
	if err != nil {
		return transactionTreeView{}, err
	}
	if !overlay {
		if t.sb.Format < compactFormat || (off != t.sb.ObjectRoot && parent.kind() != treeObjects) {
			if n, ok := t.v.nodes.getTagged(off, t.v.metadataIdentity(off)); ok {
				return transactionTreeView{decoded: n}, nil
			}
		}
		b, err = t.v.readOnlyPage(off)
		if err != nil {
			return transactionTreeView{}, err
		}
	}
	p, err := parseRawTreePage(b, t.sb.Identity.VolumeID)
	return transactionTreeView{raw: p}, err
}

func (p transactionTreeView) editable(dst []treeEntry) treeNode {
	if p.raw.data != nil {
		return p.raw.decode(dst)
	}
	n := p.decoded
	n.entries = append(dst, n.entries...)
	return n
}
func (p transactionTreeView) count() int {
	if p.raw.data != nil {
		return p.raw.count
	}
	return len(p.decoded.entries)
}
func (p transactionTreeView) kind() uint8 {
	if p.raw.data != nil {
		return p.raw.kind
	}
	return p.decoded.kind
}
func (p transactionTreeView) level() uint8 {
	if p.raw.data != nil {
		return p.raw.level
	}
	return p.decoded.level
}
func (p transactionTreeView) entry(i int) treeEntry {
	if p.raw.data != nil {
		return p.raw.entry(i)
	}
	return p.decoded.entries[i]
}
func (p transactionTreeView) lower(key indexKey, strict bool) int {
	if p.raw.data != nil {
		// Encoded keys may be shorter than indexKey. Decoded keys have a zero
		// suffix. Preserve full indexKey comparisons even for noncanonical probes.
		for _, b := range key[p.raw.keyBytes:] {
			if b != 0 {
				strict = true
				break
			}
		}
		return p.raw.lower(key, strict)
	}
	return sort.Search(len(p.decoded.entries), func(i int) bool {
		c := lessKey(p.decoded.entries[i].key, key)
		return !c && (!strict || p.decoded.entries[i].key != key)
	})
}
func treeViewChildValid(parent, child transactionTreeView) bool {
	return parent.level() > 0 && child.level() == parent.level()-1 && parent.kind() == child.kind()
}
func (t *transaction) neighbor(root uint64, key indexKey, ceil bool) (treeEntry, bool, error) {
	p, err := t.readTreeView(root)
	if err != nil {
		return treeEntry{}, false, err
	}
	return transactionViewNeighbor(t.readTreeView, p, key, ceil, 0)
}
func transactionViewNeighbor(read func(uint64) (transactionTreeView, error), p transactionTreeView, key indexKey, ceil bool, depth int) (treeEntry, bool, error) {
	if p.link() != 0 {
		return listNeighborView(read, p, key, ceil)
	}
	if depth > 32 {
		return treeEntry{}, false, ErrCorrupt
	}
	if p.level() == 0 {
		i := p.lower(key, false)
		if ceil {
			if i < p.count() {
				return p.entry(i), true, nil
			}
		} else {
			if i < p.count() && p.entry(i).key == key {
				return p.entry(i), true, nil
			}
			if i > 0 {
				return p.entry(i - 1), true, nil
			}
		}
		return treeEntry{}, false, nil
	}
	i := max(0, p.lower(key, true)-1)
	step := -1
	if ceil {
		step = 1
	}
	for ; i >= 0 && i < p.count(); i += step {
		child, err := read(p.entry(i).value)
		if err != nil {
			return treeEntry{}, false, err
		}
		if !treeViewChildValid(p, child) {
			return treeEntry{}, false, ErrCorrupt
		}
		x, ok, err := transactionViewNeighbor(read, child, key, ceil, depth+1)
		if err != nil || ok {
			return x, ok, err
		}
	}
	return treeEntry{}, false, nil
}
func (t *transaction) freeContains(root, off, n uint64) (bool, error) {
	span, ok, err := t.neighbor(root, spaceKey(off), false)
	if err != nil {
		return false, err
	}
	start := keyOffset(span.key)
	return ok && start <= off && off-start <= span.value && n <= span.value-(off-start), nil
}

// Clone borrowed and prepaid images before editing a shared redo page.
func (t *transaction) editableTreePage(at uint64, p transactionTreeView) ([]byte, error) {
	if b := t.pages[at]; b != nil && !t.prepaidPages[at] && !t.prepaid && t.acceptedPages == nil {
		return b, nil
	}
	delete(t.prepaidPages, at)
	if err := t.reservePage(at); err != nil {
		return nil, err
	}
	var b []byte
	if p.raw.data != nil {
		b = bytes.Clone(p.raw.data)
	} else {
		b = encodeNode(p.decoded, t.sb.Identity.VolumeID, t.sb.Generation+1)
	}
	t.pages[at] = b
	return b, nil
}
