// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"io"

	"github.com/launix-de/stqr-storage/volume"
)

// The bulk pass is provisional; source-range writes are fenced before the
// final pass (range_move.go). Each final relevant receipt is immutable while
// this cursor advances. Unrelated buckets may still change the shared index;
// ascending request-ID cursors do not require holding native locks over RPCs.
// A changed provisional inventory is reconciled by the existing final pass.
// This is an explicit continuable migration scan, never placement estimation.
func (r *rangeManager) sendSnapshotReceipts(ctx context.Context, p rangePlan, v *volume.Volume, seed *rangeAccountingSeed, learnOnly bool, digest io.Writer) error {
	pool := r.server.memoryBudgetPool()
	_, limit := pool.Usage()
	const capacity = 64 * rangeReceiptBytes
	credit, ok := pool.TryReserveFloor(nil, 128*512+2*capacity+4096, min(limit/8, 1<<20))
	if !ok {
		return fail(503, "receipt transfer memory budget busy; retry")
	}
	defer credit.Release()
	batch := make([]byte, 0, capacity)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		e := rangeMessage(peerRangeReceipts, p.id())
		e.V(uint64(len(batch) / rangeReceiptBytes))
		e.B = append(e.B, batch...)
		if _, err := r.call(ctx, p.Target, peerRangeReceipts, e.B); err != nil {
			return err
		}
		for i := 0; i < len(batch); i += rangeReceiptBytes {
			if _, err := digest.Write([]byte{1}); err != nil {
				return err
			}
			if _, err := digest.Write(batch[i : i+rangeReceiptBytes]); err != nil {
				return err
			}
		}
		batch = batch[:0]
		return nil
	}
	var cursor *volume.ID
	for {
		if err := r.server.waitForUserIO(ctx); err != nil {
			return err
		}
		h, err := v.Open(false)
		if err != nil {
			return err
		}
		records, err := h.ScanRequestRecords(cursor, 128)
		if err == nil && seed != nil && seed.needed {
			for _, record := range records {
				if record.Key.Bucket == volume.ID(p.Before.Bucket) && p.contains(record.Key.Object) {
					row, e := h.AccountingForRequest(record.ID)
					if e != nil {
						err = e
						break
					}
					seed.add(row)
				}
			}
		}
		h.Close()
		if err != nil {
			return err
		}
		if len(records) == 0 {
			return flush()
		}
		if !learnOnly {
			for _, record := range records {
				if record.Key.Bucket != volume.ID(p.Before.Bucket) || !p.contains(record.Key.Object) {
					continue
				}
				owner, err := r.snapshotReceiptOwner(p, record)
				if err != nil {
					return err
				}
				if owner != v {
					continue
				}
				batch = append(batch, encodeRangeReceipt(record)...)
				if len(batch) == capacity {
					if err := flush(); err != nil {
						return err
					}
				}
			}
		}
		next := records[len(records)-1].ID
		cursor = &next
	}
}
