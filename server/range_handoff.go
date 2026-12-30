// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"sync"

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
	if err := v.EnsureOutcomeIndex(ctx); err != nil {
		return err
	}
	var after *volume.RequestRecord
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		h, err := v.Open(false)
		if err != nil {
			return err
		}
		page, err := h.ScanRequestRange(accountingPrefix(p), after, 128)
		h.Close()
		if err != nil || len(page) == 0 {
			return err
		}
		last := page[len(page)-1]
		after = &last
		if err = visit(page); err != nil {
			return err
		}
	}
}
func (r *rangeManager) retireMovedReceipts(ctx context.Context, p rangePlan, v *volume.Volume, window *purgeWindow) error {
	return r.walkReceipts(ctx, p, v, func(records []volume.RequestRecord) error {
		ids := make([]volume.ID, len(records))
		for i, rec := range records {
			ids[i] = rec.ID
		}
		return r.cleanupBatch(ctx, p, v, nil, ids, window)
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
	// One ordered sender. Blob copies the data before the next disk read.
	// Always join the last RPC, including on read failure and cancellation.
	done := make(chan error, 1)
	send := func(op uint16, fill func(*client.Encoder)) {
		e := rangeMessage(op, p.id())
		e.ID(transfer)
		fill(&e)
		go func() { _, err := r.call(ctx, p.Target, op, e.B); done <- err }()
	}
	send(peerRangeObject, func(e *client.Encoder) { encodeRangeInfo(e, key, info) })
	readErr := r.server.walkRangePin(ctx, v, pin, func(at uint64, data []byte) error {
		if err := <-done; err != nil {
			done <- err // keep the terminal result for the join below
			return err
		}
		send(peerRangeChunk, func(e *client.Encoder) { e.U64(at); e.Blob(data) })
		return nil
	})
	if err := <-done; err != nil {
		return err
	}
	if readErr != nil {
		return readErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e := rangeMessage(peerRangeObjectEnd, p.id())
	e.ID(transfer)
	e.ID(client.ID(key.Bucket))
	e.B = append(e.B, key.Object[:]...)
	_, err := r.call(ctx, p.Target, peerRangeObjectEnd, e.B)
	return err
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
		if p.ram() && d.ID() != r.server.boot {
			return nil, errControlConflict
		}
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
		if p.Source != p.Target && !p.ReplicaAdd && !p.ReplicaRelocate {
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

func (p rangePlan) changesReplicas() bool {
	return p.ReplicaAdd || p.ReplicaRelocate || p.ReplicaRemove || p.ReplicaPromote
}

func (r *rangeManager) guardMutationHandoff(bucket volume.ID, id volume.ObjectID, opcode uint16, request volume.ID) (func(), error) {
	if !r.mu.TryLock() {
		return nil, &rangeSnapshotWait{manager: r}
	}
	defer r.mu.Unlock()
	// Validate the route and register the write in the same critical
	// section. A cut cannot slip between observation and admission.
	release, err := r.guardSnapshotLocked(bucket, id)
	if err != nil {
		return nil, err
	}
	for _, t := range r.activeBucketLocked(bucket) {
		if t.plan.Source != r.node || !t.plan.contains(id) || t.decision != nil || t.cut.owns(id) || !r.active(t) {
			continue
		}
		online := t.plan.changesReplicas() || t.plan.ram() && t.sourceBoot == r.server.boot
		if online && !t.sourceClosed() && t.ramChanges.begin(id) {
			return func() { t.ramChanges.finish(id); release() }, nil
		}
		if !t.sourceClosed() && opcode == 0x0106 && request != (volume.ID{}) && t.directDelete && !t.copying.owns(id) {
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
		t.priority = make(map[volume.ObjectID]uint64)
	}
	// Keep a bounded backlog beyond the 256 entries allowed on the wire.
	// Overflow callers still wait for progress and retry through the usual path.
	if _, ok := t.priority[id]; !ok && len(t.priority) < 1024 {
		r.nextTicket++
		t.priority[id] = r.nextTicket
		t.pendingKeys = append(t.pendingKeys, id)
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
			if !t.plan.ram() && !t.plan.changesReplicas() && t.plan.Source == r.node && t.plan.Target != r.node && t.plan.contains(id) && t.decision == nil && !t.cut.owns(id) && !t.aborted && !t.forceRetired {
				wait = r.prioritize(t, id)
				break
			}
		}
		r.mu.Unlock()
		if wait == nil {
			// The range lock can be taken again between unlock and the
			// ownership probe. Retry routing only, never the local DELETE.
			err := r.server.checkObjectOwner(bucket, id)
			if !errors.As(err, &wait) {
				return err
			}
		}
		if err := wait.wait(ctx); err != nil {
			return err
		}
	}
}

func (r *rangeManager) transferPage(ctx context.Context, p rangePlan, t *rangeTxn, v *volume.Volume, rows []volume.ObjectRecord, cut *keyCut) error {
	if v.Identity().Class == volume.HDD {
		volume.OrderForRead(rows)
	}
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
	if p.changesReplicas() {
		return r.releaseChangedKeys(ctx, t, []*volume.Volume{v}, cut, nil)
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
	if len(stores) == 0 && !r.retainsLocal(p) {
		return fail(503, "handoff source unavailable")
	}

	r.mu.Lock()
	prior := t.cut
	sealed, fenced := t.sourceReady.RecordSequence != 0, t.fenced
	r.mu.Unlock()
	if sealed && !p.ram() {
		return nil
	}
	if p.ram() {
		prior = nil
	}
	if prior != nil {
		if err := r.sendCut(ctx, p, prior); err != nil {
			return err
		}
	}
	if prior != nil && prior.Through == p.lastKey() {
		return nil
	}
	if p.ReplicaRemove || p.ReplicaPromote || p.PolicyOnly {
		return r.sendReplicaAbortHistory(ctx, p)
	}
	incremental := !fenced && len(stores) == 1 && !p.ram() && (p.Source != p.Target || p.localMove())
	for _, v := range stores {
		ms := []handoffMember{{rangeTxn: t, store: v}}
		var g *cowTopologySnapshot
		if incremental && p.familyMove() {
			var err error
			g, err = r.server.cowTopology()
			if err != nil {
				return err
			}
			bucket := volume.ID(p.Before.Bucket)
			for _, id := range g.graph.component(bucket) {
				if id == bucket {
					continue
				}
				other, err := r.familyMember(ctx, p, id)
				if err != nil {
					return err
				}
				src := r.sourceVolumes(other.plan)
				if len(src) != 1 {
					return errControlConflict
				}
				ms = append(ms, handoffMember{rangeTxn: other, store: src[0]})
			}
		}
		if err := r.streamPages(ctx, ms, g, prior, incremental); err != nil {
			return err
		}
	}
	return nil
}

func (r *rangeManager) sendReceipts(ctx context.Context, p rangePlan, v *volume.Volume, seed *rangeAccountingSeed, only ...volume.ObjectID) error {
	scan := p
	if len(only) > 0 {
		scan.Moving.Start = client.ObjectID(only[0])
		scan.Moving.PrefixBits = 256
	}
	return r.walkReceipts(ctx, scan, v, func(records []volume.RequestRecord) error {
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
}
func (p rangePlan) familyMove() bool {
	return !p.ram() && p.Source != p.Target && len(p.Before.Entries[0].Locations) == 1 && !p.ReplicaAdd && !p.ReplicaRemove && !p.ReplicaPromote && !p.PolicyOnly && !p.ReplicaRelocate
}

type handoffMember struct {
	*rangeTxn
	store *volume.Volume
	seed  *rangeAccountingSeed
	rows  []volume.ObjectRecord
}

func (r *rangeManager) familyMember(ctx context.Context, p rangePlan, id volume.ID) (*rangeTxn, error) {
	var q rangePlan
	r.mu.Lock()
	for _, m := range r.activeBucketLocked(id) {
		if r.active(m) && m.plan.Moving.Start == p.Moving.Start && m.plan.Moving.PrefixBits == p.Moving.PrefixBits {
			q = m.plan
			break
		}
	}
	r.mu.Unlock()
	if q.Source == (client.ID{}) {
		var ok bool
		q, ok = r.server.publishedKeyStep(volume.Key{Bucket: id, Object: volume.ObjectID(p.Moving.Start)})
		if !ok {
			return nil, errControlConflict
		}
		var err error
		q.Physical, _, err = r.policyPlacementCost(q.Before, q.Moving, q.Target, q.Volume)
		if err != nil {
			return nil, err
		}
	}
	if !q.familyMove() || q.Source != p.Source || q.Target != p.Target || q.Moving.Start != p.Moving.Start || q.Moving.PrefixBits != p.Moving.PrefixBits {
		return nil, errControlConflict
	}
	if err := r.reserve(q); err != nil {
		return nil, err
	}
	if err := r.sendPredecessors(ctx, q); err != nil {
		return nil, err
	}
	if _, err := r.call(ctx, q.Target, peerRangeReserve, mustRangeWire(q)); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.txns[q.id()], nil
}

// Resolve each distinct object once per namespace using only the metadata
// already needed for the transfer. Tombstones terminate inheritance.
func (g *cowTopologySnapshot) creditPage(ms []handoffMember, cut, prior *keyCut) error {
	keys := map[volume.ObjectID]map[volume.ID]volume.Info{}
	for _, m := range ms {
		part := cutCredit{ID: m.plan.id()}
		if prior != nil {
			for _, prev := range prior.Family {
				if prev.ID == part.ID {
					part.Logical = prev.Logical
				}
			}
		}
		cut.Family = append(cut.Family, part)
		for _, row := range m.rows {
			k := row.Key.Object
			if keys[k] == nil {
				keys[k] = map[volume.ID]volume.Info{}
			}
			keys[k][row.Key.Bucket] = row.Info
		}
	}
	for _, infos := range keys {
		var visible func(volume.ID, int) (volume.Info, bool)
		visible = func(id volume.ID, depth int) (volume.Info, bool) {
			if info, ok := infos[id]; ok {
				return info, true
			}
			if depth < len(ms) {
				for _, parent := range g.readPeers[id] {
					if info, ok := visible(parent, depth+1); ok && g.inherits(id, info) {
						infos[id] = info
						return info, true
					}
				}
			}
			return volume.Info{}, false
		}
		for i, m := range ms {
			if info, ok := visible(volume.ID(m.plan.Before.Bucket), 0); ok && !info.Deleted {
				part := &cut.Family[i]
				total, err := costAdd(part.Logical, info.Length)
				if err != nil {
					return err
				}
				part.Logical = total
			}
		}
	}
	return nil
}

// FIFO across COW siblings. Leave room for ordered progress on every page.
// Called under r.mu. Keys already covered by a sibling consume no extra slot.
func takePriority(ms []handoffMember, cut *keyCut) []volume.ObjectID {
	var keys []volume.ObjectID
	for len(keys) < 4 && len(cut.Ahead) < 256 {
		var first *rangeTxn
		var ticket uint64
		for _, m := range ms {
			t := m.rangeTxn
			for len(t.pendingKeys) > 0 {
				k := t.pendingKeys[0]
				if !cut.owns(k) {
					if first == nil || t.priority[k] < ticket {
						first, ticket = t, t.priority[k]
					}
					break
				}
				delete(t.priority, k)
				t.pendingKeys = t.pendingKeys[1:]
			}
		}
		if first == nil {
			break
		}
		k := first.pendingKeys[0]
		first.pendingKeys = first.pendingKeys[1:]
		delete(first.priority, k)
		keys = append(keys, k)
		cut.Ahead = append(cut.Ahead, k)
	}
	return keys
}

func (r *rangeManager) streamPages(ctx context.Context, ms []handoffMember, g *cowTopologySnapshot, prior *keyCut, incremental bool) error {
	p := ms[0].plan
	var after *volume.ObjectID
	if prior != nil {
		after = &prior.Through
	}
	for i := range ms {
		m := &ms[i]
		if m.plan.Moving.PrefixBits > 0 {
			seed, err := observeRangeAccounting(m.store, m.plan, true)
			if err != nil {
				return err
			}
			defer m.store.ReleaseAccountingRange(seed.token)
			m.seed = seed
			if seed.needed {
				after = nil
			}
		}
		if err := r.sendReceipts(ctx, m.plan, m.store, m.seed); err != nil {
			return err
		}
		if err := r.sendReplicaAbortHistory(ctx, m.plan); err != nil {
			return err
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		pageSize := 32
		if incremental && (prior == nil || len(prior.Ahead) < 256) {
			r.mu.Lock()
			for _, m := range ms {
				if len(m.pendingKeys) > 0 {
					pageSize = 2
					break
				}
			}
			r.mu.Unlock()
		}
		last := p.lastKey()
		allowDelete := false
		for i := range ms {
			m := &ms[i]
			allowDelete = r.closeDeleteWindow(m.rangeTxn)
			rows, err := m.plan.inventoryPage(m.store, after, pageSize)
			if err != nil {
				return err
			}
			m.rows = rows
			if len(rows) == pageSize && bytes.Compare(rows[pageSize-1].Key.Object[:], last[:]) < 0 {
				last = rows[pageSize-1].Key.Object
			}
		}
		for i := range ms {
			m := &ms[i]
			m.rows = slices.DeleteFunc(m.rows, func(row volume.ObjectRecord) bool { return bytes.Compare(row.Key.Object[:], last[:]) > 0 })
			if m.seed != nil && m.seed.needed {
				h, err := m.store.Open(false)
				if err != nil {
					return err
				}
				for _, row := range m.rows {
					a, e := h.AccountingForObject(row.Key)
					if e != nil {
						h.Close()
						return e
					}
					m.seed.add(a)
				}
				h.Close()
				if last == p.lastKey() {
					if err = m.store.SeedAccountingRange(m.seed.token, m.seed.totals); err != nil {
						return err
					}
				}
			}
		}
		after = &last
		if prior != nil && bytes.Compare(last[:], prior.Through[:]) <= 0 {
			if last == p.lastKey() {
				return nil
			}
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
			}
			r.mu.Lock()
			priority := takePriority(ms, cut)
			r.mu.Unlock()
			for i := range ms {
				m := &ms[i]
				if prior != nil {
					m.rows = slices.DeleteFunc(m.rows, func(row volume.ObjectRecord) bool { return prior.owns(row.Key.Object) })
				}
				for _, k := range priority {
					key := volume.Key{Bucket: volume.ID(m.plan.Before.Bucket), Object: k}
					h, err := m.store.Open(false)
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
					m.rows = append(m.rows, volume.ObjectRecord{Key: key, Info: info})
				}
			}
			if len(ms) > 1 {
				if err := g.creditPage(ms, cut, prior); err != nil {
					return err
				}
			} else if allowDelete && last != p.lastKey() {
				r.mu.Lock()
				ms[0].copying = cut
				ms[0].directDelete = true
				r.mu.Unlock()
			}
		}
		// Checkpoint every dependency before a single release on both nodes.
		for i := len(ms) - 1; i >= 0; i-- {
			m := ms[i]
			var publish *keyCut
			if i == 0 {
				publish = cut
			}
			if err := r.transferPage(ctx, m.plan, m.rangeTxn, m.store, m.rows, publish); err != nil {
				return err
			}
		}
		if last == p.lastKey() {
			return nil
		}
		prior = cut
	}
}

func (r *rangeManager) finishTransfer(ctx context.Context, p rangePlan, used, quota uint64, boot client.ID) (client.Proof, error) {
	e := rangeMessage(peerRangeSnapshotEnd, p.id())
	e.U64(used)
	e.U64(quota)
	if p.ram() {
		e.ID(boot)
	}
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
	logical := inherited && p.Source != p.Target && !p.ReplicaAdd && !p.ReplicaRemove && !p.ReplicaRelocate && r.server.requiresLogicalHandoff(d)
	var boot client.ID
	if p.ram() {
		state, e := r.targetRAMState(ctx, p)
		if e != nil {
			return rangeCommit{}, e
		}
		boot = state.boot
	}
	if err := r.streamDiff(ctx, p, t); err != nil {
		return rangeCommit{}, err
	}
	// READY transfers quota credit. Planner estimates cannot certify it.
	var used uint64
	var usage func() (uint64, error)
	if logical && (p.ram() || p.ReplicaPromote) {
		usage = func() (uint64, error) { return r.inheritedPrefixUsage(ctx, p, b) }
	}
	if p.ram() {
		if usage == nil {
			err = r.flushRAMChanges(ctx, t)
		} else {
			final := &keyCut{Through: p.lastKey()}
			err = r.releaseChangedKeys(ctx, t, r.sourceVolumes(p), final, usage)
			used = final.Used
		}
		if err != nil {
			return rangeCommit{}, err
		}
		defer t.ramChanges.reopen()
	}
	if p.ReplicaPromote || p.ReplicaRemove {
		// Once the cut is visible, the retained source can be modified by
		// NEW as a follower. Capture the old debit before releasing it.
		if usage == nil {
			usage = func() (uint64, error) { return r.sourcePrefixUsage(p) }
		}
		r.mu.Lock()
		closed, cut := t.sourceClosed(), t.cut
		r.mu.Unlock()
		if !closed {
			cut = &keyCut{Through: p.lastKey()}
			if err := r.releaseChangedKeys(ctx, t, r.sourceVolumes(p), cut, usage); err != nil {
				return rangeCommit{}, err
			}
		}
		if cut != nil {
			used = cut.Used
		} else {
			// Recover an undecided legacy transfer with no release record.
			used, err = usage()
			if err != nil {
				return rangeCommit{}, err
			}
		}
	}
	if logical && usage == nil {
		r.mu.Lock()
		cut := t.cut
		r.mu.Unlock()
		if cut == nil || len(cut.Family) == 0 {
			return rangeCommit{}, errControlConflict
		}
		i := slices.IndexFunc(cut.Family, func(part cutCredit) bool { return part.ID == p.id() })
		if i < 0 {
			return rangeCommit{}, errControlConflict
		}
		used = cut.Family[i].Logical
	} else if !logical && !p.ReplicaPromote && !p.ReplicaRemove && !r.retainsLocal(p) {
		used, err = r.sourcePrefixUsage(p)
		if err != nil {
			return rangeCommit{}, err
		}
	}
	quota, err := r.physicalFootprint(p)
	if err != nil {
		return rangeCommit{}, err
	}
	r.mu.Lock()
	if !t.sourceClosed() {
		err = r.recordCut(t, p.id(), &keyCut{Through: p.lastKey(), Used: used, Quota: quota, Boot: boot})
	}
	r.mu.Unlock()
	if err != nil {
		return rangeCommit{}, err
	}
	target, err := r.finishTransfer(ctx, p, used, quota, boot)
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

func (r *rangeManager) resumeRAMHandoff(ctx context.Context, p rangePlan, c *rangeCommit, boot client.ID) ([32]byte, client.Proof, error) {
	id := p.id()
	r.mu.Lock()
	t := r.txns[id]
	valid := t != nil && t.sourceBoot == r.server.boot && t.sourceClosed() && t.decision != nil && *t.decision == *c && c.ID == id && p.ram()
	r.mu.Unlock()
	if !valid {
		return id, client.Proof{}, errControlConflict
	}
	if err := r.streamDiff(ctx, p, t); err != nil {
		return id, client.Proof{}, err
	}
	proof, err := r.finishTransfer(ctx, p, c.LogicalUsed, c.QuotaUsed, boot)
	return id, proof, err
}

// Keep one entry per changed, unreleased key. Admission also holds r.mu.
// Completion takes only this short local mutex, even under object guards.
type handoffChanges struct {
	mu      sync.Mutex
	closing bool
	keys    map[volume.ObjectID]handoffWrite
}
type handoffWrite struct {
	version uint64
	writers int
}

func (c *handoffChanges) begin(id volume.ObjectID) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing {
		return false
	}
	if c.keys == nil {
		c.keys = make(map[volume.ObjectID]handoffWrite)
	}
	w := c.keys[id]
	w.writers++
	w.version++
	c.keys[id] = w
	return true
}
func (c *handoffChanges) finish(id volume.ObjectID) {
	c.mu.Lock()
	w := c.keys[id]
	w.writers--
	c.keys[id] = w
	c.mu.Unlock()
}
func (c *handoffChanges) reopen() { c.mu.Lock(); c.closing = false; c.mu.Unlock() }

func (c *handoffChanges) page(cut *keyCut) (map[volume.ObjectID]handoffWrite, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	dirty := make(map[volume.ObjectID]handoffWrite)
	for k, w := range c.keys {
		if !cut.owns(k) {
			continue
		}
		if w.writers != 0 {
			return nil, volume.ErrBusy
		}
		dirty[k] = w
	}
	return dirty, nil
}

// Called under r.mu, immediately before installing the pending release.
func (c *handoffChanges) unchanged(cut *keyCut, dirty map[volume.ObjectID]handoffWrite, ram bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, w := range c.keys {
		if cut.owns(k) && dirty[k] != w {
			return false
		}
	}
	for k := range dirty {
		delete(c.keys, k)
	}
	c.closing = ram
	return true
}

// A native PREPARED record can outlive the short mutation admission guard.
// Revisit complete records, receipts and abort evidence before publishing.
func (r *rangeManager) refreshChangedKey(ctx context.Context, p rangePlan, v *volume.Volume, k volume.ObjectID) error {
	key := volume.Key{Bucket: volume.ID(p.Before.Bucket), Object: k}
	h, err := v.Open(false)
	if err != nil {
		return err
	}
	if p.changesReplicas() {
		pending, e := h.HasPendingReplica(key)
		if e != nil || pending {
			h.Close()
			if e != nil {
				return e
			}
			return volume.ErrBusy
		}
	}
	info, err := h.RecordInfo(key)
	h.Close()
	if err != nil && !errors.Is(err, volume.ErrNotFound) {
		return err
	}
	if p.ram() || p.ReplicaAdd || p.ReplicaRelocate {
		if err == nil {
			if err = r.sendRecord(ctx, p, v, key, info); err != nil {
				return err
			}
		}
		if err = r.sendReceipts(ctx, p, v, nil, k); err != nil {
			return err
		}
	}
	return r.sendReplicaAbortHistory(ctx, p, k)
}

// OLD stays writable throughout the copy. A racing mutation invalidates only
// the tentative page. Revalidate under the same mutex used to admit writes.
func (r *rangeManager) releaseChangedKeys(ctx context.Context, t *rangeTxn, stores []*volume.Volume, cut *keyCut, logical func() (uint64, error)) error {
	p := t.plan
	if len(stores) == 0 {
		return fail(503, "handoff source unavailable")
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		dirty, err := t.ramChanges.page(cut)
		if err != nil {
			return err
		}
		for _, v := range stores {
			for k := range dirty {
				if err = r.refreshChangedKey(ctx, p, v, k); err != nil {
					return err
				}
			}
		}
		if len(dirty) > 0 && !p.ReplicaRemove {
			e := rangeMessage(peerRangeSnapshot, p.id())
			if _, err := r.call(ctx, p.Target, peerRangeSnapshot, e.B); err != nil {
				return err
			}
		}
		if logical != nil {
			cut.Used, err = logical()
			if err != nil {
				return err
			}
		}
		r.mu.Lock()
		if !t.ramChanges.unchanged(cut, dirty, p.ram()) {
			r.mu.Unlock()
			continue
		}
		if p.ram() {
			r.mu.Unlock()
			return nil
		}
		err = r.recordCut(t, p.id(), cut)
		r.mu.Unlock()
		if err != nil {
			return err
		}
		return r.sendCut(ctx, p, cut)
	}
}
