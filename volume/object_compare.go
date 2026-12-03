// SPDX-License-Identifier: GPL-3.0-only
package volume

import "bytes"

// compareObject uses an immutable snapshot or a caller-owned metadata cut and never retains a
// borrowed mmap/overlay slice. Construct the entire checked view before testing
// equality: corruption in a later chunk must still win over an earlier byte
// mismatch, exactly as the previous readObject-then-Equal comparison did.
func (v *Volume) compareObject(o *object, offset uint64, expected []byte) (bool, error) {
	if offset > o.Info.Length || uint64(len(expected)) > o.Info.Length-offset {
		return false, ErrRange
	}
	equal := true
	for at := uint64(0); at < uint64(len(expected)); {
		n := min(uint64(BlockSize), uint64(len(expected))-at)
		credit, err := v.reserveReadView(o, offset+at, n)
		if err != nil {
			return false, err
		}
		view, err := v.objectReadView(o, offset+at, n)
		if err != nil {
			if credit != nil {
				credit.Release()
			}
			return false, err
		}
		if view.Length != n {
			if credit != nil {
				credit.Release()
			}
			return false, ErrCorrupt
		}
		consumed := uint64(0)
		for _, part := range view.Segments {
			if part.Length > n-consumed {
				if credit != nil {
					credit.Release()
				}
				return false, ErrCorrupt
			}
			want := expected[at+consumed : at+consumed+part.Length]
			if part.Data != nil {
				if uint64(len(part.Data)) != part.Length {
					if credit != nil {
						credit.Release()
					}
					return false, ErrCorrupt
				}
				equal = bytes.Equal(part.Data, want) && equal
			} else {
				for _, b := range want {
					equal = (b == 0) && equal
				}
			}
			consumed += part.Length
		}
		if credit != nil {
			credit.Release()
		}
		if consumed != n {
			return false, ErrCorrupt
		}
		at += n
	}
	return equal, nil
}

// compareObjectZeroExtended compares the selected stored prefix with the same
// corruption checks as ordinary CAS, then compares the virtual zero tail.
// It never allocates or reads the gap between EOF and a sparse write offset.
func (v *Volume) compareObjectZeroExtended(o *object, offset uint64, expected []byte) (bool, error) {
	if _, err := add(offset, uint64(len(expected))); err != nil {
		return false, err
	}
	present := uint64(0)
	if offset < o.Info.Length {
		present = min(uint64(len(expected)), o.Info.Length-offset)
	}
	if present > 0 {
		equal, err := v.compareObject(o, offset, expected[:int(present)])
		if err != nil || !equal {
			return equal, err
		}
	}
	for _, b := range expected[int(present):] {
		if b != 0 {
			return false, nil
		}
	}
	return true, nil
}
