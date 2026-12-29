// SPDX-License-Identifier: GPL-3.0-only
package volume

import "bytes"

func (p *readPins) overlaps(off, n, through uint64) []allocation {
	if p == nil || n == 0 {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []allocation
	end := off + n
	for token, ranges := range p.active {
		if token > through {
			continue
		}
		for _, r := range ranges {
			start, stop := max(off, r.off), min(end, r.off+r.n)
			if start < stop {
				out = append(out, allocation{start, stop - start, false})
			}
		}
	}
	return mergeAllocations(out)
}

// changedPinnedWrites waits only for bytes which would actually change. A COW
// source may share a packed page with unrelated target metadata. Rewriting that
// neighbour must not wait for the caller to close its still-in-use source.
func (v *Volume) changedPinnedWrites(cut uint64, root *immutablePages, writes []allocation) ([]allocation, error) {
	var changed []allocation
	for _, write := range writes {
		ext := pageLookupNode(root, write.off)
		if ext == nil || ext.page == nil {
			continue
		}
		for _, pinned := range v.readPins.overlaps(write.off, write.n, cut) {
			old := make([]byte, pinned.n)
			if err := readFullAt(v.dev, old, pinned.off); err != nil {
				return nil, err
			}
			at := pinned.off - ext.off
			if !bytes.Equal(old, ext.page[at:at+pinned.n]) {
				changed = append(changed, pinned)
			}
		}
	}
	return changed, nil
}

// writeAroundPins does not even rewrite identical borrowed bytes. This matters
// on RAM backends as well as mmap: a whole-page memcpy of identical bytes would
// still race a borrowed slice reader. The physical checkpoint retains its full
// redo image; only the live application is split around unchanged pinned runs.
func (v *Volume) writeAroundPins(data []byte, off uint64) error {
	pinned := v.readPins.overlaps(off, uint64(len(data)), ^uint64(0))
	if len(pinned) == 0 {
		return writeFullAt(v.dev, data, off)
	}
	for _, r := range pinned {
		old := make([]byte, r.n)
		if err := readFullAt(v.dev, old, r.off); err != nil {
			return err
		}
		at := r.off - off
		if !bytes.Equal(old, data[at:at+r.n]) {
			return ErrBusy
		}
	}
	cursor := off
	for _, r := range pinned {
		if cursor < r.off {
			if err := writeFullAt(v.dev, data[cursor-off:r.off-off], cursor); err != nil {
				return err
			}
		}
		cursor = r.off + r.n
	}
	if cursor < off+uint64(len(data)) {
		return writeFullAt(v.dev, data[cursor-off:], cursor)
	}
	return nil
}
