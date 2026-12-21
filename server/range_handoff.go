// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Keep a single replayable receipt stream per move. The retire pass is
// permitted only after the destination has acknowledged the decision.
func (r *rangeManager) walkReceipts(ctx context.Context, p rangePlan, v *volume.Volume, visit func([]volume.RequestRecord) error) error {
	// Every receipt adds a record without adding a live object. Exact
	// equality, even for an ancestor, excludes receipts for this prefix.
	basis, known, err := v.QueryAccountingRangeBasis(accountingPrefix(p))
	if err != nil {
		return err
	}
	counts := basis.Totals
	if known && counts.Ordinary.Records == counts.Ordinary.Objects && counts.Imported.Records == counts.Imported.Objects {
		return nil
	}
	var after *volume.ID
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		h, err := v.Open(false)
		if err != nil {
			return err
		}
		page, err := h.ScanRequestRecords(after, 128)
		h.Close()
		if err != nil || len(page) == 0 {
			return err
		}
		last := page[len(page)-1].ID
		after = &last
		selected := page[:0]
		for _, receipt := range page {
			if receipt.Key.Bucket == volume.ID(p.Before.Bucket) && p.contains(receipt.Key.Object) {
				selected = append(selected, receipt)
			}
		}
		if len(selected) > 0 {
			if err = visit(selected); err != nil {
				return err
			}
		}
	}
}
func (r *rangeManager) retireMovedReceipts(ctx context.Context, p rangePlan, v *volume.Volume) error {
	return r.walkReceipts(ctx, p, v, func(records []volume.RequestRecord) error {
		ids := make([]volume.ID, len(records))
		for i, rec := range records {
			ids[i] = rec.ID
		}
		return r.cleanupBatch(ctx, p, v, nil, ids)
	})
}

func (r *rangeManager) sendRecord(ctx context.Context, p rangePlan, v *volume.Volume, key volume.Key, info volume.Info) error {
	var pin *volume.PinnedRead
	if !info.Deleted {
		var err error
		pin, err = v.PinRead(key, 0, math.MaxUint64, nil)
		if err != nil {
			return err
		}
		defer pin.Close()
		info = pin.Info()
	}
	return r.sendPinnedRecord(ctx, p, v, key, info, pin)
}

func (r *rangeManager) sendPinnedRecord(ctx context.Context, p rangePlan, v *volume.Volume, key volume.Key, info volume.Info, pin *volume.PinnedRead) error {
	transfer := client.NewRequestID()
	call := func(op uint16, fill func(*client.Encoder)) error {
		e := rangeMessage(op, p.id())
		e.ID(transfer)
		fill(&e)
		_, err := r.call(ctx, p.Target, op, e.B)
		return err
	}
	if err := call(peerRangeObject, func(e *client.Encoder) { encodeRangeInfo(e, key, info) }); err != nil {
		return err
	}
	if err := r.server.walkRangePin(ctx, v, pin, func(at uint64, data []byte) error {
		return call(peerRangeChunk, func(e *client.Encoder) { e.U64(at); e.Blob(data) })
	}); err != nil {
		return err
	}
	return call(peerRangeObjectEnd, func(e *client.Encoder) { e.ID(client.ID(key.Bucket)); e.B = append(e.B, key.Object[:]...) })
}

func (r *rangeManager) receiveKeyHandoff(m client.Message, actor client.ID, force *controlClaim) ([]byte, error) {
	d := client.Decoder{B: m.Body}
	if d.U16() != 1 {
		return nil, client.ErrProtocol
	}
	var id [32]byte
	copy(id[:], d.Take(32))
	r.mu.Lock()
	t := r.txns[id]
	if d.Err != nil || t == nil || t.aborted || t.forceRetired || t.plan.Source != actor || t.plan.Target != r.node || t.decision != nil {
		r.mu.Unlock()
		return nil, errControlConflict
	}
	if t.snapshot == nil {
		t.snapshot = &rangeSnapshot{}
	}
	snap := t.snapshot
	r.mu.Unlock()
	snap.mu.Lock()
	defer snap.mu.Unlock()
	r.mu.Lock()
	cut := t.cut
	valid := t.snapshot == snap && t.decision == nil && !t.aborted && !t.forceRetired
	r.mu.Unlock()
	if !valid {
		return nil, errControlConflict
	}
	p := t.plan
	store, err := r.destination(p)
	if err != nil {
		return nil, err
	}
	allowed, err := r.allowance(t, force)
	if err != nil {
		return nil, err
	}
	opt := volume.Options{ImportShadow: true, InFlightAllowance: allowed, Accepted: true}
	owns := func(k volume.Key) bool {
		return k.Bucket == volume.ID(p.Before.Bucket) && p.contains(k.Object) && !cut.owns(k.Object)
	}
	checkpoint := func() error {
		if snap.generation == 0 {
			return nil
		}
		return store.CheckpointThrough(snap.generation)
	}
	if m.Opcode == peerRangeSnapshotEnd {
		used, quota := d.U64(), d.U64()
		if d.Done() != nil || snap.object != nil {
			return nil, client.ErrProtocol
		}
		if err := checkpoint(); err != nil {
			return nil, err
		}
		if err := r.checkPhysicalActivation(t, quota); err != nil {
			return nil, err
		}
		proof, err := r.readyWithForce(id, id, false, force, used, quota)
		if err != nil {
			return nil, err
		}
		snap.final = true
		return proof.MarshalBinary()
	}
	if snap.final {
		return nil, errControlConflict
	}
	if m.Opcode == peerRangeSnapshot {
		if d.Done() != nil {
			return nil, client.ErrProtocol
		}
		if err := checkpoint(); err != nil {
			return nil, err
		}
		// Once acknowledged, OLD can durably release a page even if the
		// notification is lost. Probe OLD on ambiguous keys until it arrives.
		if p.Source != p.Target && !p.ram() && !p.ReplicaAdd && !p.ReplicaRelocate {
			r.mu.Lock()
			t.checkCut = true
			r.mu.Unlock()
		}
		return nil, nil
	}
	before := store.ImportReservedPhysical()
	defer r.consumed(t, store, before)
	publish := func(write func(*volume.Handle) error) error {
		h, err := store.Open(true)
		if err != nil {
			return err
		}
		defer h.Close()
		if err = write(h); err != nil {
			return err
		}
		snap.generation, err = h.Generation()
		return err
	}
	if m.Opcode == peerRangeReceipts {
		for len(d.B) > 0 {
			rec := decodeRangeReceipt(&d)
			if d.Err != nil || rec.Key.Bucket != volume.ID(p.Before.Bucket) || !p.contains(rec.Key.Object) {
				return nil, client.ErrProtocol
			}
			if cut.owns(rec.Key.Object) {
				continue
			}
			if err := publish(func(h *volume.Handle) error { return h.RestoreRequestWithOptions(rec, opt) }); err != nil {
				return nil, err
			}
		}
		return nil, d.Done()
	}
	transfer := d.ID()
	if transfer == (client.ID{}) {
		return nil, client.ErrProtocol
	}
	if m.Opcode == peerRangeObject {
		key, info := decodeRangeInfo(&d)
		if d.Done() != nil || !owns(key) {
			return nil, errControlConflict
		}
		if snap.object != nil {
			snap.object.close()
			snap.object = nil
		}
		reservation, err := store.BeginImport(key, info, opt, nil)
		if err != nil {
			return nil, err
		}
		snap.object = &rangeIncomingObject{transfer: transfer, key: key, info: info, store: store, reservation: reservation}
		return nil, nil
	}
	o := snap.object
	if o == nil || o.transfer != transfer || !owns(o.key) {
		return nil, errControlConflict
	}
	switch m.Opcode {
	case peerRangeChunk:
		at, data := d.U64(), d.Blob()
		if d.Done() != nil || at < o.last || at > o.info.Length || len(data) == 0 || uint64(len(data)) > o.info.Length-at {
			return nil, client.ErrProtocol
		}
		part, err := o.reservation.BeginExtent(at, uint64(len(data)))
		if err != nil {
			return nil, err
		}
		if _, err = part.WriteAt(data, 0); err != nil {
			return nil, err
		}
		o.last = at + uint64(len(data))
		return nil, nil
	case peerRangeObjectEnd:
		key := volume.Key{Bucket: volume.ID(d.ID())}
		copy(key.Object[:], d.Take(32))
		if d.Done() != nil || key != o.key {
			return nil, client.ErrProtocol
		}
		defer o.close()
		snap.object = nil
		if err = o.reservation.Seal(); err != nil {
			return nil, err
		}
		return nil, publish(func(h *volume.Handle) error {
			return h.Restore(key, o.info, o.reservation.Source(), opt.WithImportReservation(o.reservation))
		})
	}
	return nil, client.ErrProtocol
}

func (r *rangeManager) guardMutationHandoff(bucket volume.ID, id volume.ObjectID, opcode uint16, request volume.ID) (func(), error) {
	release, err := r.guardSnapshot(bucket, id)
	if err != nil {
		return nil, err
	}
	if !r.mu.TryLock() {
		release()
		return nil, &rangeSnapshotWait{manager: r}
	}
	defer r.mu.Unlock()
	for _, t := range r.activeBucketLocked(bucket) {
		if t.plan.Source != r.node || !t.plan.contains(id) || t.decision != nil || t.cut.owns(id) || !r.active(t) {
			continue
		}
		if !t.sourceClosed() && !t.fencing && opcode == 0x0106 && request != (volume.ID{}) && t.directDelete && !t.copying.owns(id) {
			t.deleting.Add(1)
			return func() { t.deleting.Done(); release() }, nil
		}
		wait := r.prioritize(t, id)
		release()
		return nil, wait
	}
	// Bridge the interval between checking the route and creating the
	// native pending record. Reserve inspects only active publications.
	key := volume.Key{Bucket: bucket, Object: id}
	r.publishing.Store(key, struct{}{})
	return func() { r.publishing.Delete(key); release() }, nil
}

// Caller holds r.mu. Only unvisited keys need priority slots.
func (r *rangeManager) prioritize(t *rangeTxn, id volume.ObjectID) *rangeSnapshotWait {
	if t.priority == nil {
		t.priority = make(map[volume.ObjectID]struct{})
	}
	if len(t.priority) < 256 {
		t.priority[id] = struct{}{}
	}
	if t.changed == nil {
		t.changed = make(chan struct{})
	}
	r.pgRuntime.executionsMu.Lock()
	e := r.pgRuntime.executions[t.plan.id()]
	r.pgRuntime.executionsMu.Unlock()
	return &rangeSnapshotWait{activation: t.changed, execution: e}
}

// The local deletion has already released its write guards. OLD can now
// hand off the hole, then give the client a temporary redirect to NEW.
func (r *rangeManager) finishDelete(ctx context.Context, bucket volume.ID, id volume.ObjectID) error {
	for {
		r.mu.Lock()
		var wait *rangeSnapshotWait
		for _, t := range r.activeBucketLocked(bucket) {
			if t.plan.Source == r.node && t.plan.Target != r.node && t.plan.contains(id) && t.decision == nil && !t.cut.owns(id) && !t.aborted && !t.forceRetired {
				wait = r.prioritize(t, id)
				break
			}
		}
		r.mu.Unlock()
		if wait == nil {
			return r.server.checkObjectOwner(bucket, id)
		}
		if err := wait.wait(ctx); err != nil {
			return err
		}
	}
}

func (r *rangeManager) transferPage(ctx context.Context, p rangePlan, t *rangeTxn, v *volume.Volume, rows []volume.ObjectRecord, cut *keyCut) error {
	for _, row := range rows {
		if err := r.sendRecord(ctx, p, v, row.Key, row.Info); err != nil {
			return err
		}
	}
	e := rangeMessage(peerRangeSnapshot, p.id())
	if _, err := r.call(ctx, p.Target, peerRangeSnapshot, e.B); err != nil {
		return err
	}
	if cut == nil {
		return nil
	}
	r.mu.Lock()
	err := r.recordCut(t, p.id(), cut)
	if t.changed != nil {
		close(t.changed)
		t.changed = nil
	}
	r.mu.Unlock()
	if err != nil {
		return err
	}
	return r.sendCut(ctx, p, cut)
}

// End the admission interval before choosing the next page. Deletes already
// admitted on OLD finish without any manager lock or peer round trip.
func (r *rangeManager) closeDeleteWindow(t *rangeTxn) bool {
	r.mu.Lock()
	open := t.directDelete
	t.directDelete = false
	r.mu.Unlock()
	t.deleting.Wait()
	return open
}

func (r *rangeManager) streamDiff(ctx context.Context, p rangePlan, t *rangeTxn) error {
	stores := r.sourceVolumes(p)
	if len(stores) == 0 {
		return fail(503, "handoff source unavailable")
	}
	if p.ReplicaRemove || p.ReplicaPromote || p.PolicyOnly {
		return r.sendReplicaAbortHistory(ctx, p)
	}
	r.mu.Lock()
	prior := t.cut
	sealed, fenced := t.sourceReady.RecordSequence != 0, t.fenced
	r.mu.Unlock()
	if sealed && !p.ram() {
		return nil
	}
	if prior != nil {
		if err := r.sendCut(ctx, p, prior); err != nil {
			return err
		}
	}
	var seed *rangeAccountingSeed
	if len(stores) == 1 && p.Moving.PrefixBits > p.Before.Entries[0].PrefixBits {
		v := stores[0]
		var err error
		seed, err = observeRangeAccounting(v, p, true)
		if err != nil {
			return err
		}
		defer v.ReleaseAccountingRange(seed.token)
	}
	if prior != nil && prior.Through == p.lastKey() && (seed == nil || !seed.needed) {
		return nil
	}
	for _, v := range stores {
		err := r.walkReceipts(ctx, p, v, func(records []volume.RequestRecord) error {
			if seed != nil && seed.needed {
				h, e := v.Open(false)
				if e != nil {
					return e
				}
				for _, rec := range records {
					a, e := h.AccountingForRequest(rec.ID)
					if e != nil {
						h.Close()
						return e
					}
					seed.add(a)
				}
				h.Close()
			}
			e := rangeMessage(peerRangeReceipts, p.id())
			for _, rec := range records {
				e.B = append(e.B, encodeRangeReceipt(rec)...)
			}
			_, err := r.call(ctx, p.Target, peerRangeReceipts, e.B)
			return err
		})
		if err != nil {
			return err
		}
	}
	if err := r.sendReplicaAbortHistory(ctx, p); err != nil {
		return err
	}
	incremental := !fenced && len(stores) == 1 && !p.ram() && !p.ReplicaRelocate && (p.Source != p.Target || p.localMove())
	for _, v := range stores {
		var after *volume.ObjectID
		if prior != nil && (seed == nil || !seed.needed) {
			after = &prior.Through
		}
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			allowDelete := r.closeDeleteWindow(t)
			rows, err := p.inventoryPage(v, seed, after)
			if err != nil {
				return err
			}
			last := p.lastKey()
			if len(rows) == 32 {
				last = rows[len(rows)-1].Key.Object
			}
			if seed != nil && seed.needed && last == p.lastKey() {
				if err = v.SeedAccountingRange(seed.token, seed.totals); err != nil {
					return err
				}
			}
			if prior != nil && bytes.Compare(last[:], prior.Through[:]) <= 0 {
				if last == p.lastKey() {
					return nil
				}
				after = &last
				continue
			}
			var cut *keyCut
			if incremental {
				cut = &keyCut{Through: last}
				if prior != nil {
					for _, k := range prior.Ahead {
						if !cut.owns(k) {
							cut.Ahead = append(cut.Ahead, k)
						}
					}
					rows = slices.DeleteFunc(rows, func(row volume.ObjectRecord) bool { return prior.owns(row.Key.Object) })
				}
				r.mu.Lock()
				var priority []volume.ObjectID
				for k := range t.priority {
					if !cut.owns(k) && len(cut.Ahead) < 256 {
						priority = append(priority, k)
						cut.Ahead = append(cut.Ahead, k)
					}
					if cut.owns(k) {
						delete(t.priority, k)
					}
				}
				r.mu.Unlock()
				for _, k := range priority {
					key := volume.Key{Bucket: volume.ID(p.Before.Bucket), Object: k}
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
					rows = append(rows, volume.ObjectRecord{Key: key, Info: info})
				}
			}
			if allowDelete && cut != nil && last != p.lastKey() {
				r.mu.Lock()
				t.copying = cut
				t.directDelete = true
				r.mu.Unlock()
			}
			if err = r.transferPage(ctx, p, t, v, rows, cut); err != nil {
				return err
			}
			after = &last
			prior = cut
			if last == p.lastKey() {
				break
			}
		}
	}
	return nil
}

func (r *rangeManager) finishTransfer(ctx context.Context, p rangePlan, used, quota uint64) (client.Proof, error) {
	e := rangeMessage(peerRangeSnapshotEnd, p.id())
	e.U64(used)
	e.U64(quota)
	raw, err := r.call(ctx, p.Target, peerRangeSnapshotEnd, e.B)
	if err != nil {
		return client.Proof{}, err
	}
	proof, err := client.DecodeProof(raw)
	if err != nil || proof.Node != p.Target {
		return client.Proof{}, client.ErrProtocol
	}
	return proof, nil
}
func (r *rangeManager) executePlacementDiff(ctx context.Context, p rangePlan, t *rangeTxn) error {
	defer func() {
		r.mu.Lock()
		if t.changed != nil {
			close(t.changed)
			t.changed = nil
		}
		r.mu.Unlock()
	}()
	decision, err := r.preparePlacementDiff(ctx, p)
	if err != nil {
		return err
	}
	_, err = r.commitWithForce(decision, forceScopeContext(ctx))
	return err
}

func (r *rangeManager) preparePlacementDiff(ctx context.Context, p rangePlan) (rangeCommit, error) {
	r.mu.Lock()
	t := r.txns[p.id()]
	valid := t != nil && !t.aborted && !t.forceRetired && p.Source == r.node
	r.mu.Unlock()
	if !valid {
		return rangeCommit{}, errControlConflict
	}
	b, err := r.server.Bucket(volume.ID(p.Before.Bucket))
	if err != nil {
		return rangeCommit{}, err
	}
	d := b.storageDescription()
	inherited := slices.ContainsFunc(d.ClonePeers, func(edge BucketClonePeer) bool { return edge.Direction != "child" })
	logical := inherited && p.Source != p.Target && !p.ReplicaAdd && !p.ReplicaRemove && !p.ReplicaRelocate && (r.server.requiresUserQuotaLogicalHandoff(d) || !d.Policy.Limits.Unlimited && d.Policy.Limits.Accounting == "logical")
	if logical && p.Moving.PrefixBits != 0 {
		return rangeCommit{}, fail(503, "inherited usage needs exact prefix coverage")
	}
	if err := r.streamDiff(ctx, p, t); err != nil {
		return rangeCommit{}, err
	}
	// READY transfers quota credit. Planner estimates cannot certify it.
	var used uint64
	if logical {
		used, err = b.observedLogicalUsage()
		if err != nil {
			return rangeCommit{}, err
		}
	} else {
		stores := r.sourceVolumes(p)
		if len(stores) == 0 {
			return rangeCommit{}, errControlConflict
		}
		for _, store := range stores {
			usage, known, e := store.QueryAccountingRangeUsage(accountingPrefix(p), true)
			if e != nil {
				return rangeCommit{}, e
			}
			if !known {
				return rangeCommit{}, fail(503, "handoff usage unavailable")
			}
			used, err = costAdd(used, usage.Logical)
			if err != nil {
				return rangeCommit{}, err
			}
		}
	}
	quota, err := r.physicalFootprint(p)
	if err != nil {
		return rangeCommit{}, err
	}
	r.mu.Lock()
	if !t.sourceClosed() {
		_, err = r.persist(rangeFenced, rangeEvent{ID: p.id()})
	}
	r.mu.Unlock()
	if err != nil {
		return rangeCommit{}, err
	}
	target, err := r.finishTransfer(ctx, p, used, quota)
	if err != nil {
		return rangeCommit{}, err
	}
	id := p.id()
	source, err := r.readyWithForce(id, id, true, forceScopeContext(ctx), used, quota)
	if err != nil {
		return rangeCommit{}, err
	}
	return rangeCommit{ID: id, Digest: id, Source: source, Target: target, LogicalUsed: used, QuotaUsed: quota}, nil
}

func (r *rangeManager) resumeRAMHandoff(ctx context.Context, p rangePlan, c *rangeCommit) ([32]byte, client.Proof, error) {
	id := p.id()
	r.mu.Lock()
	t := r.txns[id]
	valid := t != nil && t.sourceBoot == r.server.boot && t.fenced && t.decision != nil && *t.decision == *c && c.ID == id && p.ram()
	r.mu.Unlock()
	if !valid {
		return id, client.Proof{}, errControlConflict
	}
	if err := r.streamDiff(ctx, p, t); err != nil {
		return id, client.Proof{}, err
	}
	proof, err := r.finishTransfer(ctx, p, c.LogicalUsed, c.QuotaUsed)
	return id, proof, err
}
