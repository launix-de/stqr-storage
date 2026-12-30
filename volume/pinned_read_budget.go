// SPDX-License-Identifier: GPL-3.0-only
package volume

import "github.com/launix-de/stqr-storage/internal/memorybudget"

// A borrowed raw view needs only segment descriptors.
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
	for _, span := range o.spansFrom(offset) {
		if span.Offset >= end {
			break
		}
		from, to := max(offset, span.Offset), min(end, span.Offset+span.Length)
		if from >= to {
			continue
		}
		checked := to - from
		cost += 256 + (checked/PageSize+2)*128
	}
	if meter, ok := v.dev.(*meteredIO); ok {
		if _, borrow := meter.VolumeIO.(interface {
			borrowAt(uint64, int) ([]byte, int, error)
		}); !borrow {
			cost += length
		}
	}
	return v.reserveControl(cost)
}
