// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"hash"
	"math"
	"sort"
)

func accountingPrefix(p rangePlan) volume.AccountingRange {
	return volume.AccountingRange{Bucket: volume.ID(p.Before.Bucket), Start: volume.ObjectID(p.Moving.Start), PrefixBits: p.Moving.PrefixBits}
}

type rangeAccountingSeed struct {
	token    volume.AccountingRangeToken
	totals   volume.AccountingRangeTotals
	needed   bool
	retained bool
}

// The active transfer is already in the immutable accounting partition. The
// observation protects the baseline while the existing fenced transfer pass
// collects it; releasing it does not remove the still-active scope.
func observeRangeAccounting(v *volume.Volume, p rangePlan, source bool) (*rangeAccountingSeed, error) {
	token, err := v.ObserveAccountingRange(accountingPrefix(p))
	if err != nil {
		return nil, err
	}
	state := &rangeAccountingSeed{token: token}
	totals, known, err := v.QueryAccountingRange(token.Range)
	if err != nil {
		v.ReleaseAccountingRange(token)
		return nil, err
	}
	if known {
		state.totals = totals
		return state, nil
	}
	if !source {
		v.ReleaseAccountingRange(token)
		return nil, fail(503, "incoming range accounting is not yet established")
	}
	parent := p.Before.Entries[0]
	totals, known, err = v.QueryAccountingRange(volume.AccountingRange{Bucket: token.Range.Bucket, Start: volume.ObjectID(parent.Start), PrefixBits: parent.PrefixBits})
	if err != nil {
		v.ReleaseAccountingRange(token)
		return nil, err
	}
	if !known {
		// An exact zero terminal-record count for the whole bucket is also
		// a proof for this child, even when an earlier split left its current
		// parent unmeasured. No other parent count is inferred from the root.
		totals, known, err = v.QueryAccountingRange(volume.AccountingRange{Bucket: token.Range.Bucket})
		if err != nil {
			v.ReleaseAccountingRange(token)
			return nil, err
		}
	}
	// The object/request snapshot does not enumerate terminal replica metadata.
	// Only an exact zero in the registered parent proves it contributes nothing
	// to this child. Never replace already-known child counts with a partial sum.
	if !known || totals.Ordinary.ReplicaRecords != 0 || totals.Imported.ReplicaRecords != 0 {
		v.ReleaseAccountingRange(token)
		return nil, fail(503, "range accounting awaits existing replica metadata coverage")
	}
	state.needed = true
	return state, nil
}

func (s *rangeAccountingSeed) add(record volume.AccountingRecord) {
	if !s.needed {
		return
	}
	t := &s.totals.Ordinary
	if record.Imported {
		t = &s.totals.Imported
	}
	t.Logical += record.Totals.Logical
	t.Payload += record.Totals.Payload
	t.Metadata += record.Totals.Metadata
	t.Records += record.Totals.Records
	t.Objects += record.Totals.Objects
	t.ReplicaRecords += record.Totals.ReplicaRecords
}

// One learned capacity-failure child per currently authoritative parent/volume.
// The live volume token keeps it exact across retries; replacing it transfers
// the new token first and retires the old token outside all node/range locks.
type rangeAccountingHintKey struct {
	Parent volume.AccountingRange
	Volume volume.ID
}
type rangeAccountingHint struct {
	store  *volume.Volume
	token  volume.AccountingRangeToken
	before client.RangeEntry
}

func (r *rangeManager) publishAccountingHintsLocked() {
	scopes := make([]volume.AccountingRange, 0, len(r.learned))
	for _, hint := range r.learned {
		scopes = append(scopes, hint.token.Range)
	}
	r.learnedScopes.Store(&scopes)
}
func (r *rangeManager) retainAccountingHint(p rangePlan, v *volume.Volume, seed *rangeAccountingSeed) {
	r.pruneAccountingHints()
	parent := p.Before.Entries[0]
	key := rangeAccountingHintKey{Parent: volume.AccountingRange{Bucket: volume.ID(p.Before.Bucket), Start: volume.ObjectID(parent.Start), PrefixBits: parent.PrefixBits}, Volume: v.Identity().VolumeID}
	r.learnedMu.Lock()
	if r.learned == nil {
		r.learned = map[rangeAccountingHintKey]rangeAccountingHint{}
	}
	old, replaced := r.learned[key]
	r.learned[key] = rangeAccountingHint{store: v, token: seed.token, before: parent}
	r.publishAccountingHintsLocked()
	r.learnedMu.Unlock()
	seed.retained = true
	r.mu.Lock()
	r.publishActivityLocked()
	r.mu.Unlock()
	if replaced {
		_ = old.store.ReleaseAccountingRange(old.token)
	}
}
func (r *rangeManager) pruneAccountingHints() {
	var retired []rangeAccountingHint
	r.learnedMu.Lock()
	image := r.server.placement.Load()
	for key, hint := range r.learned {
		keep := false
		if image != nil {
			if entry, ok := image.lookup(client.ID(key.Parent.Bucket), client.ObjectID(key.Parent.Start)); ok {
				keep = sameRangeAuthority(entry, hint.before)
			}
		}
		if !keep {
			delete(r.learned, key)
			retired = append(retired, hint)
		}
	}
	if len(retired) > 0 {
		r.publishAccountingHintsLocked()
	}
	r.learnedMu.Unlock()
	if len(retired) > 0 {
		r.mu.Lock()
		r.publishActivityLocked()
		r.mu.Unlock()
	}
	for _, hint := range retired {
		_ = hint.store.ReleaseAccountingRange(hint.token)
	}
}

// Ownership must never be published first and only then discover that its
// exact quota predicate is unknown. This applies to logical/unlimited buckets
// and no-copy replica transitions too, not just physical-quota handoffs.
// Caller holds node opMu, but never r.mu or a volume handle.
func (r *rangeManager) checkAccountingActivation(p rangePlan) error {
	for _, v := range r.server.quotaVolumes() {
		stamp := r.server.quotaOwnership(v)
		if stamp.standalone {
			continue
		}
		var changes []volume.AccountingOwnershipChange
		for _, after := range p.After.Entries {
			k := volume.Key{Bucket: volume.ID(p.Before.Bucket), Object: volume.ObjectID(after.Start)}
			before := p.Before.Entries[0]
			c := volume.AccountingOwnershipChange{Range: volume.AccountingRange{Bucket: k.Bucket, Start: k.Object, PrefixBits: after.PrefixBits}, BeforeOrdinary: stamp.includesEntry(k, false, before), BeforeImported: stamp.includesEntry(k, true, before), AfterOrdinary: stamp.includesEntry(k, false, after), AfterImported: stamp.includesEntry(k, true, after)}
			if c.BeforeOrdinary == c.AfterOrdinary && c.BeforeImported == c.AfterImported {
				continue
			}
			changes = appendAccountingChange(changes, c)
		}
		for _, change := range changes {
			if _, known, err := v.QueryAccountingRange(change.Range); err != nil {
				return err
			} else if !known {
				return fail(503, "ownership activation awaits exact range accounting")
			}
		}
	}
	return nil
}

func appendAccountingChange(out []volume.AccountingOwnershipChange, c volume.AccountingOwnershipChange) []volume.AccountingOwnershipChange {
	out = append(out, c)
	for len(out) > 1 {
		a, b := out[len(out)-2], out[len(out)-1]
		if a.Range.Bucket != b.Range.Bucket || a.Range.PrefixBits == 0 || a.Range.PrefixBits != b.Range.PrefixBits || a.BeforeOrdinary != b.BeforeOrdinary || a.BeforeImported != b.BeforeImported || a.AfterOrdinary != b.AfterOrdinary || a.AfterImported != b.AfterImported {
			break
		}
		bit := a.Range.PrefixBits - 1
		right := a.Range.Start
		mask := byte(1 << (7 - bit%8))
		if right[bit/8]&mask != 0 {
			break
		}
		right[bit/8] |= mask
		if right != b.Range.Start {
			break
		}
		a.Range.PrefixBits--
		out = append(out[:len(out)-2], a)
	}
	return out
}

// A local destination is an existing physical source too. It is deliberately
// absent from sourceVolumes because its canonical bytes must never be purged
// and imported onto themselves. Inventory it last, after other local volumes'
// imports, and acknowledge canonical objects/receipts without rewriting them.
func (r *rangeManager) sendLocalSnapshotInventory(ctx context.Context, p rangePlan, store *volume.Volume, seed *rangeAccountingSeed, digest hash.Hash, metadataOnly bool) (uint64, error) {
	var used uint64
	var after *volume.ObjectID
	for {
		if err := r.server.waitForUserIO(ctx); err != nil {
			return 0, err
		}
		h, err := store.Open(false)
		if err != nil {
			return 0, err
		}
		records, err := p.scanObjects(h, after, 128)
		if err == nil && seed.needed {
			for _, record := range records {
				row, e := h.AccountingForObject(record.Key)
				if e != nil {
					err = e
					break
				}
				seed.add(row)
			}
		}
		h.Close()
		if err != nil {
			return 0, err
		}
		if len(records) == 0 {
			break
		}
		if !metadataOnly {
			for _, record := range records {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
				selected, err := r.selectSnapshotSource(p, record.Key)
				if err != nil {
					return 0, err
				}
				if selected != store {
					continue
				}
				header, sum, info, err := r.ackLocalSnapshotObject(ctx, p, store, record.Key)
				if err != nil {
					return 0, err
				}
				digest.Write([]byte{0})
				digest.Write(header)
				digest.Write(sum[:])
				if !info.Deleted {
					if info.Length > math.MaxUint64-used {
						return 0, volume.ErrRange
					}
					used += info.Length
				}
			}
		}
		next := records[len(records)-1].Key.Object
		after = &next
	}
	var cursor *volume.ID
	for {
		if err := r.server.waitForUserIO(ctx); err != nil {
			return 0, err
		}
		h, err := store.Open(false)
		if err != nil {
			return 0, err
		}
		records, err := h.ScanRequestRecords(cursor, 128)
		if err == nil && seed.needed {
			for _, record := range records {
				if record.Key.Bucket != volume.ID(p.Before.Bucket) || !p.contains(record.Key.Object) {
					continue
				}
				row, e := h.AccountingForRequest(record.ID)
				if e != nil {
					err = e
					break
				}
				seed.add(row)
			}
		}
		h.Close()
		if err != nil {
			return 0, err
		}
		if len(records) == 0 {
			break
		}
		if !metadataOnly {
			for _, record := range records {
				if record.Key.Bucket != volume.ID(p.Before.Bucket) || !p.contains(record.Key.Object) {
					continue
				}
				owner, err := r.snapshotReceiptOwner(p, record)
				if err != nil {
					return 0, err
				}
				if owner != store {
					continue
				}
				if err = r.ackLocalSnapshotReceipt(p, store, record); err != nil {
					return 0, err
				}
				digest.Write([]byte{1})
				digest.Write(encodeRangeReceipt(record))
			}
		}
		next := records[len(records)-1].ID
		cursor = &next
	}
	return used, nil
}

func (r *rangeManager) ackLocalSnapshotObject(ctx context.Context, p rangePlan, store *volume.Volume, key volume.Key) ([]byte, [32]byte, volume.Info, error) {
	_, snapshot, err := r.snapshot(p.id())
	if err != nil {
		return nil, [32]byte{}, volume.Info{}, err
	}
	if p.Source != r.node || p.Target != r.node || snapshot == nil {
		return nil, [32]byte{}, volume.Info{}, errControlConflict
	}
	snapshot.mu.Lock()
	defer snapshot.mu.Unlock()
	h, err := store.Open(false)
	if err != nil {
		return nil, [32]byte{}, volume.Info{}, err
	}
	defer h.Close()
	info, err := h.RecordInfo(key)
	if err != nil {
		return nil, [32]byte{}, info, err
	}
	shadow, err := h.ImportShadow(key)
	if err != nil {
		return nil, [32]byte{}, info, err
	}
	if shadow && p.Before.Entries[0].Locations[0].Volume == (client.ID{}) {
		return nil, [32]byte{}, info, fail(503, "local snapshot no longer has canonical source bytes")
	}
	sum, err := rangeObjectDigest(ctx, h, key, info)
	if err != nil {
		return nil, [32]byte{}, info, err
	}
	e := client.Encoder{}
	encodeRangeInfo(&e, key, info)
	snapshot.digest.Write([]byte{0})
	snapshot.digest.Write(e.B)
	snapshot.digest.Write(sum[:])
	if !info.Deleted {
		if info.Length > math.MaxUint64-snapshot.logicalUsed {
			return nil, [32]byte{}, info, volume.ErrRange
		}
		snapshot.logicalUsed += info.Length
	}
	generation, err := h.Generation()
	if err != nil {
		return nil, [32]byte{}, info, err
	}
	snapshot.generation = max(snapshot.generation, generation)
	return e.B, sum, info, nil
}

// Request IDs have their own index. A bounded point lookup avoids keeping a
// per-request seen set while choosing one authoritative copy for the digest.
func snapshotRequest(h *volume.Handle, id volume.ID) (volume.RequestRecord, bool, error) {
	cursor := id
	for i := len(cursor) - 1; i >= 0; i-- {
		if cursor[i] != 0 {
			cursor[i]--
			break
		}
		cursor[i] = 255
	}
	records, err := h.ScanRequestRecords(&cursor, 1)
	if err != nil {
		return volume.RequestRecord{}, false, err
	}
	if len(records) == 0 || records[0].ID != id {
		return volume.RequestRecord{}, false, nil
	}
	return records[0], true, nil
}
func snapshotAuthoritativeRequest(h *volume.Handle, p rangePlan, id volume.ID) (volume.RequestRecord, bool, error) {
	record, found, err := snapshotRequest(h, id)
	if err != nil || !found {
		return record, found, err
	}
	if p.Before.Entries[0].Locations[0].Volume == (client.ID{}) {
		row, e := h.AccountingForRequest(id)
		if e != nil {
			return volume.RequestRecord{}, false, e
		}
		if row.Imported {
			return volume.RequestRecord{}, false, nil
		}
	}
	return record, true, nil
}
func (r *rangeManager) snapshotReceiptOwner(p rangePlan, record volume.RequestRecord) (*volume.Volume, error) {
	if selected, err := r.selectSnapshotSource(p, record.Key); err == nil {
		h, e := selected.Open(false)
		if e != nil {
			return nil, e
		}
		actual, found, e := snapshotAuthoritativeRequest(h, p, record.ID)
		h.Close()
		if e != nil {
			return nil, e
		}
		if found {
			if actual != record {
				return nil, volume.ErrRequestID
			}
			return selected, nil
		}
	} else if !errors.Is(err, volume.ErrNotFound) {
		return nil, err
	}
	stores := r.sourceVolumes(p)
	if p.Source == p.Target {
		local, err := r.destination(p)
		if err != nil {
			return nil, err
		}
		stores = append(stores, local)
	}
	sort.Slice(stores, func(i, j int) bool {
		return stores[i].Identity().VolumeID.String() < stores[j].Identity().VolumeID.String()
	})
	for _, store := range stores {
		h, err := store.Open(false)
		if err != nil {
			return nil, err
		}
		found, ok, err := snapshotAuthoritativeRequest(h, p, record.ID)
		h.Close()
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		if found != record {
			return nil, volume.ErrRequestID
		}
		return store, nil
	}
	return nil, volume.ErrNotFound
}
func (r *rangeManager) ackLocalSnapshotReceipt(p rangePlan, store *volume.Volume, record volume.RequestRecord) error {
	_, snapshot, err := r.snapshot(p.id())
	if err != nil {
		return err
	}
	if p.Source != r.node || p.Target != r.node || snapshot == nil {
		return errControlConflict
	}
	snapshot.mu.Lock()
	defer snapshot.mu.Unlock()
	h, err := store.Open(false)
	if err != nil {
		return err
	}
	defer h.Close()
	actual, ok, err := snapshotRequest(h, record.ID)
	if err != nil {
		return err
	}
	if !ok || actual != record {
		return volume.ErrBusy
	}
	snapshot.digest.Write([]byte{1})
	snapshot.digest.Write(encodeRangeReceipt(record))
	return nil
}
