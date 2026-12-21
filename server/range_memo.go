// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"crypto/sha256"

	"github.com/launix-de/stqr-storage/volume"
)

// Legacy imports left advisory records in a private bucket. Never use them
// to establish content or ownership, and never walk unrelated journal rows.
var rangeMemoBucket = func() volume.ID {
	sum := sha256.Sum256([]byte("STQR private range transfer memos v1"))
	var id volume.ID
	copy(id[:], sum[:16])
	return id
}()

// The private memo bucket has no writers or readers left. A successful
// purge advances the cursor by removing the first page. Ownership and
// replay receipts live in separate journals and indexes.
func (r *rangeManager) collectMemos() error {
	h, err := r.journal.store.Open(false)
	if err != nil {
		return err
	}
	rows, err := h.ScanBucketObjects(rangeMemoBucket, nil, 128)
	h.Close()
	if err != nil || len(rows) == 0 {
		return err
	}
	r.journal.mu.Lock()
	defer r.journal.mu.Unlock()
	h, err = r.journal.store.Open(true)
	if err != nil {
		return err
	}
	defer h.Close()
	return h.PurgeBatch(rows)
}
