// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/volume"
	"io"
	"math"
)

// A follower's seek-to-zero addresses the mutation input's original cursor,
// never an unrelated prefix of the caller's file or immutable COW source.
// Calls are sequential: preparePeers never shares a mutable cursor concurrently.
type relativeReplayReader struct {
	io.ReadSeeker
	base, length int64
}

func (r *relativeReplayReader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		current, err := r.ReadSeeker.Seek(0, io.SeekCurrent)
		if err != nil {
			return 0, err
		}
		current -= r.base
		if offset > 0 && current > math.MaxInt64-offset || offset < 0 && current < math.MinInt64-offset {
			return 0, volume.ErrRange
		}
		offset += current
	case io.SeekEnd:
		if offset > 0 && r.length > math.MaxInt64-offset || offset < 0 && r.length < math.MinInt64-offset {
			return 0, volume.ErrRange
		}
		offset += r.length
	default:
		return 0, volume.ErrRange
	}
	if offset < 0 || offset > r.length || offset > math.MaxInt64-r.base {
		return 0, volume.ErrRange
	}
	absolute, err := r.ReadSeeker.Seek(r.base+offset, io.SeekStart)
	return absolute - r.base, err
}
