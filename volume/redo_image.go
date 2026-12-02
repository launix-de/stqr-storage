// SPDX-License-Identifier: GPL-3.0-only
package volume

import "io"

// redoImage is a virtual encoding over immutable, already owned pages. Its
// ReaderAt assembles only the requested native WAL frame; it never duplicates
// a protected tail into another RAM/file spool.
type redoImage struct {
	header  []byte
	offsets []uint64
	page    func(uint64) ([]byte, error)
	size    int64
}

func newRedoImage(header []byte, offsets []uint64, page func(uint64) ([]byte, error)) *redoImage {
	return &redoImage{header: header, offsets: offsets, page: page, size: int64(len(header)+8) + int64(len(offsets))*(PageSize+8)}
}
func (r *redoImage) ReadAt(dst []byte, off int64) (int, error) {
	if off < 0 {
		return 0, ErrRange
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if off >= r.size {
		return 0, io.EOF
	}
	n := 0
	for n < len(dst) && off < r.size {
		var source []byte
		var raw [8]byte
		switch {
		case off < int64(len(r.header)):
			source = r.header[off:]
		case off < int64(len(r.header)+8):
			diskOrder.PutUint64(raw[:], uint64(len(r.offsets)))
			source = raw[off-int64(len(r.header)):]
		default:
			at := off - int64(len(r.header)+8)
			record, within := at/(PageSize+8), at%(PageSize+8)
			if within < 8 {
				diskOrder.PutUint64(raw[:], r.offsets[record])
				source = raw[within:]
			} else {
				page, err := r.page(r.offsets[record])
				if err != nil {
					return n, err
				}
				if len(page) != PageSize {
					return n, ErrCorrupt
				}
				source = page[within-8:]
			}
		}
		copied := copy(dst[n:], source)
		n += copied
		off += int64(copied)
	}
	if n < len(dst) {
		return n, io.EOF
	}
	return n, nil
}
