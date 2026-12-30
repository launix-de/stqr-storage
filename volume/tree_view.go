// SPDX-License-Identifier: GPL-3.0-only
package volume

import "bytes"

// rawTreePage borrows the encoded page rather than building a []treeEntry for
// every read. Compact leaf edits update a private redo image. Validation
// checks bytes, key ordering and bounded topology exactly as the decoded path.
type rawTreePage struct {
	data                    []byte
	kind, level             uint8
	count, keyBytes, stride int
	prefix, width           int // width is nonzero only for BPT3
	nextFree                uint64
}

func (v *Volume) rawTreePage(off uint64) (rawTreePage, error) {
	data, err := v.readOnlyPage(off)
	if err != nil {
		return rawTreePage{}, err
	}
	return parseRawTreePage(data, v.sb.Identity.VolumeID)
}

func parseRawTreePage(data []byte, id ID) (rawTreePage, error) {
	var p rawTreePage
	if len(data) == PageSize && string(data[:4]) == "FSL9" {
		return parseFreeList(data, id)
	}
	if len(data) != PageSize || !bytes.Equal(data[16:32], id[:]) {
		return p, ErrCorrupt
	}
	p = rawTreePage{data: data, kind: data[4], level: data[5], count: int(diskOrder.Uint16(data[6:]))}
	p.keyBytes, p.stride = treeKeyBytes(p.kind), treeStride(p.kind, p.level)
	if p.kind < treeObjects || p.kind > treeOutcomes || p.level > 32 || p.level > 0 && p.count == 0 {
		return rawTreePage{}, ErrCorrupt
	}
	switch string(data[:4]) {
	case "BPT3":
		p.prefix, p.width = int(data[32]), int(data[33])
		p.stride = p.width - p.prefix - 2
		if !p.validCompact() {
			return rawTreePage{}, ErrCorrupt
		}
		return p, nil
	case "BPT2":
		if p.count > (PageSize-36)/p.stride || checksum(data[:PageSize-4]) != diskOrder.Uint32(data[PageSize-4:]) {
			return rawTreePage{}, ErrCorrupt
		}
	default:
		return rawTreePage{}, ErrCorrupt
	}
	for i := 1; i < p.count; i++ {
		if bytes.Compare(p.key(i-1), p.key(i)) >= 0 {
			return rawTreePage{}, ErrCorrupt
		}
	}
	return p, nil
}

func (p rawTreePage) key(i int) []byte { at := 32 + i*p.stride; return p.data[at : at+p.keyBytes] }
func (p rawTreePage) value(i int) uint64 {
	if p.width != 0 {
		if p.level > 0 {
			return diskOrder.Uint64(p.data[suffixStart+8*i:])
		}
		return diskOrder.Uint64(p.data[ptrAt(i):])
	}
	return diskOrder.Uint64(p.data[32+i*p.stride+p.keyBytes:])
}
func (p rawTreePage) entry(i int) treeEntry {
	if p.width != 0 {
		return treeEntry{key: p.compactKey(i), value: p.value(i)}
	}
	var e treeEntry
	copy(e.key[:], p.key(i))
	e.value = p.value(i)
	if p.kind == treeFree && p.level > 0 {
		at := 32 + i*p.stride + p.keyBytes + 8
		e.maximum = diskOrder.Uint64(p.data[at:])
		e.aligned = diskOrder.Uint64(p.data[at+8:])
	}
	return e
}
func (p rawTreePage) lower(key indexKey, strict bool) int {
	if p.width != 0 {
		return p.compactLower(&key, strict, useCompactSIMD)
	}
	lo, hi := 0, p.count
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		c := bytes.Compare(p.key(mid), key[:p.keyBytes])
		if c < 0 || strict && c == 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}
func rawChildValid(parent, child rawTreePage) bool {
	return parent.level > 0 && child.level == parent.level-1 && child.kind == parent.kind
}

func (page rawTreePage) find(key indexKey) uint64 {
	i := page.lower(key, false)
	if page.width != 0 {
		if i < page.count && page.compactKey(i) == key {
			return page.value(i)
		}
		return 0
	}
	if i < page.count && bytes.Equal(page.key(i), key[:page.keyBytes]) {
		return page.value(i)
	}
	return 0
}

func (v *Volume) lookupView(key indexKey) (uint64, error) {
	if v.immutableMetadata && v.checkedIndex != nil && v.checkedIndex.Load() && v.sb.Format >= compactFormat {
		return v.lookupClean(key)
	}
	return v.lookupChecked(key)
}

// Clean mapped lookups skip whole-page validation. Keep bounds on all
// slice and address calculations, even for malformed bytes on disk.
func (v *Volume) lookupClean(key indexKey) (uint64, error) {
	off := v.sb.ObjectRoot
	for level := -1; ; {
		data, err := v.readOnlyPage(off)
		if err != nil {
			return 0, err
		}
		if string(data[:4]) != "BPT3" {
			return v.lookupChecked(key)
		}
		p := rawTreePage{data: data, kind: data[4], level: data[5], count: int(diskOrder.Uint16(data[6:])), prefix: int(data[32]), width: int(data[33])}
		p.stride = p.width - p.prefix - 2
		if !p.compactBounds() || int(p.level) > 32 || level >= 0 && int(p.level) != level {
			return 0, ErrCorrupt
		}
		if p.level == 0 {
			return p.find(key), nil
		}
		if p.count == 0 {
			return 0, ErrCorrupt
		}
		off = p.value(max(0, p.lower(key, true)-1))
		level = int(p.level) - 1
	}
}

func (v *Volume) lookupChecked(key indexKey) (uint64, error) {
	page, err := v.rawTreePage(v.sb.ObjectRoot)
	if err != nil {
		return 0, err
	}
	if page.kind != treeObjects {
		return 0, ErrCorrupt
	}
	for depth := 0; depth < 33; depth++ {
		if page.count == 0 {
			return 0, nil
		}
		if page.level == 0 {
			return page.find(key), nil
		}
		i := max(0, page.lower(key, true)-1)
		child, err := v.rawTreePage(page.value(i))
		if err != nil {
			return 0, err
		}
		if !rawChildValid(page, child) {
			return 0, ErrCorrupt
		}
		page = child
	}
	return 0, ErrCorrupt
}

func (v *Volume) walkIndexView(lower, upper *indexKey, fn func(indexEntry) error) error {
	return v.walkRawIndex(lower, upper, func(key []byte, value uint64) error {
		var x indexEntry
		copy(x.Key[:], key)
		x.Value = value
		return fn(x)
	})
}

// key borrows a protected leaf or the scan scratch and is valid only during the callback.
func (v *Volume) walkRawIndex(lower, upper *indexKey, fn func([]byte, uint64) error) error {
	page, err := v.rawTreePage(v.sb.ObjectRoot)
	if err != nil {
		return err
	}
	if page.kind != treeObjects {
		return ErrCorrupt
	}
	var scratch indexKey
	var walk func(rawTreePage, int) error
	walk = func(p rawTreePage, depth int) error {
		if depth > 32 {
			return ErrCorrupt
		}
		start := 0
		if lower != nil {
			start = p.lower(*lower, p.level > 0)
			if p.level > 0 {
				start = max(0, start-1)
			}
		}
		for i := start; i < p.count; i++ {
			var current []byte
			if p.width != 0 {
				scratch = p.compactKey(i)
				current = scratch[:p.keyBytes]
			} else {
				current = p.key(i)
			}
			if upper != nil && bytes.Compare(current, upper[:p.keyBytes]) >= 0 {
				break
			}
			if p.level == 0 {
				if err := fn(current, p.value(i)); err != nil {
					return err
				}
			} else {
				child, err := v.rawTreePage(p.value(i))
				if err != nil {
					return err
				}
				if !rawChildValid(p, child) {
					return ErrCorrupt
				}
				if err = walk(child, depth+1); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return walk(page, 0)
}
