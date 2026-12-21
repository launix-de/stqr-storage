// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"crypto/sha256"
	"errors"
	"io"

	"github.com/launix-de/stqr-storage/volume"
)

const rangeDeltaPage = 4096
const rangeDeltaMaxPages = 16384 // Bounded optional manifest: at most 512 KiB.

// Catch-up compares logical pages of the previously imported shadow. The exact
// shadow content digest fences the eventual in-place patch. Sparse objects and
// oversized manifests retain the general extent transfer path.
func (r *rangeManager) deltaHashes(t *rangeTxn, key volume.Key, source volume.Info, replacing bool, previous uint64) ([][32]byte, [32]byte, error) {
	store, err := r.destination(t.plan)
	if err != nil {
		return nil, [32]byte{}, err
	}
	h, err := store.Open(false)
	if err != nil {
		return nil, [32]byte{}, err
	}
	defer h.Close()
	info, err := h.RecordInfo(key)
	if errors.Is(err, volume.ErrNotFound) && previous == 0 {
		return nil, [32]byte{}, nil
	}
	if err != nil {
		return nil, [32]byte{}, err
	}
	if replacing && info.Length != previous {
		return nil, [32]byte{}, errControlConflict
	}
	if info.Length != source.Length || info.Deleted || source.Deleted || source.Length == 0 || source.Length > rangeDeltaPage*rangeDeltaMaxPages {
		return nil, [32]byte{}, nil
	}
	extents, err := h.Extents(key)
	if err != nil {
		return nil, [32]byte{}, err
	}
	for _, e := range extents {
		if e.Zero {
			return nil, [32]byte{}, nil
		}
	}
	hash := sha256.New()
	sums := make([][32]byte, 0, (source.Length+rangeDeltaPage-1)/rangeDeltaPage)
	// Read storage blocks once, then hash their 4-KiB logical pages in memory.
	for off := uint64(0); off < info.Length; {
		data := make([]byte, int(min(info.Length-off, uint64(volume.BlockSize))))
		n, e := h.ReadAt(key, data, off)
		if e != nil && e != io.EOF {
			return nil, [32]byte{}, e
		}
		if n != len(data) {
			return nil, [32]byte{}, io.ErrUnexpectedEOF
		}
		hash.Write(data)
		for at := 0; at < len(data); at += rangeDeltaPage {
			sums = append(sums, sha256.Sum256(data[at:min(at+rangeDeltaPage, len(data))]))
		}
		off += uint64(n)
	}
	var digest [32]byte
	copy(digest[:], hash.Sum(nil))
	return sums, digest, nil
}
