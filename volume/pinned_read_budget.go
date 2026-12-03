// SPDX-License-Identifier: GPL-3.0-only
package volume

import "github.com/launix-de/stqr-storage/internal/memorybudget"

// A borrowed raw view needs only segment descriptors. A decoded view also
// retains selected output and temporarily owns one decoder/chunk workspace.
// Reserve before touching payload; capacity pressure is retryable, never Sync.
func (v *Volume) reserveReadView(o *object, offset, length uint64) (*memorybudget.Credit, error) {
	if v.memoryBudget.Load() == nil || length == 0 {
		return nil, nil
	}
	length = min(length, o.Info.Length-min(offset, o.Info.Length))
	if length == 0 {
		return nil, nil
	}
	end := offset + length
	cost := uint64(512)
	decoded := false
	for _, span := range o.Spans {
		from, to := max(offset, span.Offset), min(end, span.Offset+span.Length)
		if from >= to {
			continue
		}
		// CRC verification may inspect the enclosing full native chunk. Account
		// for both intermediate and returned segment slices before they grow.
		checked := to - from
		if span.Direct {
			checked = span.Stored
		} else {
			checked = min(span.Stored, checked+2*BlockSize)
		}
		cost += 256 + (checked/PageSize+2)*128
		decoded = decoded || span.Codec != Raw
	}
	if decoded {
		cost += length + 6*BlockSize
	}
	if meter, ok := v.dev.(*meteredIO); ok {
		if _, borrow := meter.VolumeIO.(interface {
			borrowAt(uint64, int) ([]byte, int, error)
		}); !borrow {
			cost += length + BlockSize
		}
	}
	return v.reserveControl(cost)
}
