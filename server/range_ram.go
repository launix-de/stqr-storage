// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Namespaces start distinct RAM eras even on the same host. A successful
// relocation retains the entire era via the target journal below.
func ramIdentity(boot, bucket client.ID) client.ID {
	var data [32]byte
	copy(data[:], boot[:])
	copy(data[16:], bucket[:])
	digest := sha256.Sum256(data[:])
	return client.ID(digest[:16])
}
func (r *rangeManager) ramAvailable(bucket volume.ID, object volume.ObjectID, entry client.RangeEntry) bool {
	if entry.Runtime == ramIdentity(r.server.boot, client.ID(bucket)) {
		return true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ramAvailableLocked(bucket, object, entry)
}

// The caller may own an object/identity guard. Never turn manager contention
// into a missing RAM era, or wait for a control journal's colliding stripe.
func (r *rangeManager) tryRAMAvailable(bucket volume.ID, object volume.ObjectID, entry client.RangeEntry) (bool, error) {
	if entry.Runtime == ramIdentity(r.server.boot, client.ID(bucket)) {
		return true, nil
	}
	if !r.mu.TryLock() {
		return false, &rangeSnapshotWait{manager: r}
	}
	defer r.mu.Unlock()
	return r.ramAvailableLocked(bucket, object, entry), nil
}
func (r *rangeManager) ramAvailableLocked(bucket volume.ID, object volume.ObjectID, entry client.RangeEntry) bool {
	if entry.Runtime == ramIdentity(r.server.boot, client.ID(bucket)) {
		return true
	}
	for _, txn := range r.txns {
		if txn.aborted || txn.decision == nil && txn.forcePromotion == nil || txn.plan.Target != r.node || txn.targetBoot != r.server.boot || txn.plan.Before.Bucket != client.ID(bucket) || !txn.plan.contains(object) {
			continue
		}
		for _, location := range entry.Locations {
			if location.Role == 0 && location.Node == r.node && location.Volume == client.ID(txn.plan.Volume) {
				for _, moved := range txn.plan.After.Entries {
					if moved.Start == txn.plan.Moving.Start && moved.PrefixBits == txn.plan.Moving.PrefixBits && moved.Runtime == entry.Runtime {
						return true
					}
				}
			}
		}
	}
	return false
}

// A single authoritative RAM copy lost with its owning process cannot be
// restored from an obsolete pre-cutover source. Retire only the old transfer
// claim; the next explicit runtime-reset scope establishes the fresh empty era.
// The durable historical COMMIT remains idempotent for the returning source.
func (r *rangeManager) retireLostRAMTargets() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, id := range r.order {
		txn := r.txns[id]
		if !txn.plan.ram() || txn.plan.Target != r.node || txn.decision == nil || txn.targetBoot == r.server.boot || txn.targetDone.RecordSequence != 0 {
			continue
		}
		proof, err := r.persist(rangeRAMTargetLost, rangeEvent{ID: id, Boot: r.server.boot})
		if err != nil {
			return err
		}
		if err := r.releaseReserveLocked(txn); err != nil {
			return err
		}
		if txn.plan.Source == r.node && txn.sourceDone.RecordSequence == 0 {
			if _, err := r.persist(rangeSourceDone, rangeEvent{ID: id, TargetDone: proof}); err != nil {
				return err
			}
		}
	}
	return nil
}

// A different primary/volume or a fresh runtime must not inherit abandoned RAM
// objects whose version counters belong to an older era. The BEFORE claim and
// opMu/r.mu exclusion prove this target slice is unowned; preserve local data
// only when it is part of the same live source pool.
func (r *rangeManager) clearRAMStagingLocked(store *volume.Volume, p rangePlan) error {
	h, err := store.Open(true)
	if err != nil {
		return err
	}
	defer h.Close()
	var after *volume.ObjectID
	for {
		records, err := p.scanObjects(h, after, 128)
		if err != nil {
			return err
		}
		if len(records) == 0 {
			break
		}
		r.server.noteRecordUsagePublication(records)
		if err = h.PurgeBatch(records); err != nil {
			return err
		}
		next := records[len(records)-1].Key.Object
		after = &next
	}
	var cursor *volume.RequestRecord
	for {
		records, err := h.ScanRequestRange(accountingPrefix(p), cursor, 128)
		if err != nil {
			return err
		}
		if len(records) == 0 {
			break
		}
		for _, record := range records {
			if record.Key.Bucket == volume.ID(p.Before.Bucket) && p.contains(record.Key.Object) {
				if err := h.ForgetRequest(record.ID); err != nil {
					return err
				}
			}
		}
		next := records[len(records)-1]
		cursor = &next
	}
	return nil
}

func (r *rangeManager) lostRAM(x placementShape, entry client.RangeEntry) client.ID {
	if entry.State == 0 && entry.Runtime != (client.ID{}) && len(entry.Locations) == 1 && entry.Locations[0].Node == r.node && !r.ramAvailable(volume.ID(x.bucket), volume.ObjectID(x.start), entry) {
		return ramIdentity(r.server.boot, x.bucket)
	}
	return client.ID{}
}

// Volatile staging cannot authorize reads after a target restart. Keep OLD
// authoritative until READY and revisit only keys changed during transfer.
// The mutex never covers storage, object admission or a peer call.
type ramChanges struct {
	mu      sync.Mutex
	writers int
	changed chan struct{}
	closing bool
	keys    map[volume.ObjectID]struct{}
}

func (c *ramChanges) begin() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing {
		return false
	}
	c.writers++
	return true
}
func (c *ramChanges) finish(id volume.ObjectID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.keys == nil {
		c.keys = make(map[volume.ObjectID]struct{})
	}
	c.keys[id] = struct{}{}
	c.writers--
	if c.changed != nil {
		close(c.changed)
		c.changed = nil
	}
}
func (c *ramChanges) reopen() { c.mu.Lock(); c.closing = false; c.mu.Unlock() }

func (r *rangeManager) flushRAMChanges(ctx context.Context, t *rangeTxn) error {
	c := &t.ramChanges
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.mu.Lock()
		keys := c.keys
		c.keys = nil
		if len(keys) == 0 && c.writers == 0 {
			c.closing = true
			c.mu.Unlock()
			return nil
		}
		if len(keys) == 0 {
			if c.changed == nil {
				c.changed = make(chan struct{})
			}
			changed := c.changed
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-changed:
			}
			continue
		}
		c.mu.Unlock()
		stores := r.sourceVolumes(t.plan)
		if len(stores) == 0 {
			return fail(503, "handoff source unavailable")
		}
		for _, v := range stores {
			for id := range keys {
				key := volume.Key{Bucket: volume.ID(t.plan.Before.Bucket), Object: id}
				h, err := v.Open(false)
				if err != nil {
					return err
				}
				info, err := h.RecordInfo(key)
				h.Close()
				if errors.Is(err, volume.ErrNotFound) {
					continue
				}
				if err != nil {
					return err
				}
				if err = r.sendRecord(ctx, t.plan, v, key, info); err != nil {
					return err
				}
				if err = r.sendReceipts(ctx, t.plan, v, nil, id); err != nil {
					return err
				}
			}
		}
	}
}
