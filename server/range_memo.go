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

// collectMemos reclaims one bounded page after completed handoffs. It never
// deletes active progress and does not put a per-object fsync on the DONE path.
// The cursor is advisory too: a restart can scan the private index from zero.
func (r *rangeManager) collectMemos() error {
	r.mu.Lock()
	cursor := r.memoCursor
	r.mu.Unlock()
	h, err := r.journal.store.Open(false)
	if err != nil {
		return err
	}
	records, err := h.ScanBucketObjects(rangeMemoBucket, cursor, 128)
	if err != nil {
		h.Close()
		return err
	}
	var candidates []struct {
		record volume.ObjectRecord
		id     [32]byte
	}
	for _, record := range records {
		var id [32]byte
		n, err := h.ReadAt(record.Key, id[:], 0)
		if err != nil || n != len(id) {
			h.Close()
			if err != nil {
				return err
			}
			return volume.ErrCorrupt
		}
		candidates = append(candidates, struct {
			record volume.ObjectRecord
			id     [32]byte
		}{record, id})
	}
	h.Close()
	var obsolete []volume.ObjectRecord
	r.mu.Lock()
	for _, candidate := range candidates {
		txn := r.txns[candidate.id]
		if txn != nil && (txn.aborted || txn.targetDone.RecordSequence != 0 || txn.sourceDone.RecordSequence != 0) {
			obsolete = append(obsolete, candidate.record)
		}
	}
	r.mu.Unlock()
	if len(obsolete) > 0 {
		r.journal.mu.Lock()
		h, err = r.journal.store.Open(true)
		if err == nil {
			err = h.PurgeBatch(obsolete)
			h.Close()
		}
		r.journal.mu.Unlock()
		if err != nil {
			return err
		}
	}
	r.mu.Lock()
	if len(records) == 0 {
		r.memoCursor = nil
	} else {
		next := records[len(records)-1].Key.Object
		r.memoCursor = &next
	}
	r.mu.Unlock()
	return nil
}
