// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"io"
)

// ReplicaBinding fences a write against a different range incarnation or replica
// set. SetHash covers the ordered set, its policy version and RAM boot evidence.
// Sequence is assigned by the primary; a timeout never changes this binding.
type ReplicaBinding struct {
	Epoch, Sequence uint64
	SetHash         [32]byte
}

type ReplicaState uint8

// ReplicaAbortError is a retained failed outcome, validated against the
// original request fingerprint before it is returned, across policy changes.
type ReplicaAbortError struct{ Status uint16 }

func (e *ReplicaAbortError) Error() string { return "replica write was aborted before commit" }
func (e *ReplicaAbortError) Unwrap() error { return ErrPrecondition }

const (
	ReplicaPrepared ReplicaState = iota + 1
	ReplicaDecided
	ReplicaPublished
	ReplicaAborted
)

// ReplicaRecord is durable protocol evidence, not a visible object version.
type ReplicaRecord struct {
	Request               RequestRecord
	Binding               ReplicaBinding
	State                 ReplicaState
	NeedsDelivery         bool // published primary still indexed by pendingKey
	AbortStatus           uint16
	PreviousLength        uint64
	operation             uint8
	whole                 bool
	offset, length        uint64
	base, object, receipt uint64
}

// IsSnapshot identifies physical snapshot installation, whose publication does
// not represent an application-level content mutation.
func (r ReplicaRecord) IsSnapshot() bool { return r.operation == opSnapshot }
func (r ReplicaRecord) Operation() uint8 { return r.operation }
func (r ReplicaRecord) IsAppend() bool   { return r.operation == opAppend }

const replicaBytes = 256

func replicaKey(id ID) indexKey   { k := requestKey(id); k[0] = 2; return k }
func cleanupKey(id ID) indexKey   { k := requestKey(id); k[0] = 4; return k }
func pendingKey(key Key) indexKey { k := objectKey(key); k[0] = 3; return k }

func (v *Volume) loadReplica(id ID) (ReplicaRecord, bool, error) {
	// Share the index's bounded membership hint with receipt lookups. A new
	// request normally has neither record: avoid two B-tree walks per write
	// when absence is proven, without weakening retry or outage semantics.
	if !v.MayContainReplica(id) {
		return ReplicaRecord{}, false, nil
	}
	ptr, err := v.lookup(replicaKey(id))
	if err != nil || ptr == 0 {
		return ReplicaRecord{}, false, err
	}
	r, err := v.replicaAt(ptr)
	if err == nil && r.Request.ID != id {
		err = ErrCorrupt
	}
	return r, err == nil, err
}
func (v *Volume) replicaAt(ptr uint64) (ReplicaRecord, error) {
	r := ReplicaRecord{base: ptr}
	b, err := v.descriptorBytes(ptr, replicaBytes)
	if err != nil {
		return r, err
	}
	if string(b[:4]) != "RPL4" || checksum(b[:252]) != diskOrder.Uint32(b[252:]) {
		return r, ErrCorrupt
	}
	r.State = ReplicaState(b[4])
	r.operation, r.whole = b[5], b[6] == 1
	r.offset, r.length = diskOrder.Uint64(b[104:]), diskOrder.Uint64(b[136:])
	r.AbortStatus = diskOrder.Uint16(b[224:])
	copy(r.Request.ID[:], b[8:24])
	copy(r.Request.Key.Bucket[:], b[24:40])
	copy(r.Request.Key.Object[:], b[40:72])
	copy(r.Request.Fingerprint[:], b[72:104])
	if b[128] != 0 {
		return r, ErrCorrupt
	}
	r.Request.Result = Result{Info: Info{Generation: diskOrder.Uint64(b[232:]), Length: diskOrder.Uint64(b[112:]), Deleted: b[129] == 1}, Offset: diskOrder.Uint64(b[120:])}
	r.Binding.Epoch, r.Binding.Sequence = diskOrder.Uint64(b[144:]), diskOrder.Uint64(b[152:])
	copy(r.Binding.SetHash[:], b[160:192])
	r.object = diskOrder.Uint64(b[200:])
	r.receipt = diskOrder.Uint64(b[208:])
	r.PreviousLength = diskOrder.Uint64(b[216:])
	if r.State < ReplicaPrepared || r.State > ReplicaAborted || r.Request.ID == (ID{}) || (r.State >= ReplicaPublished) != (r.object == 0) || r.Binding.Epoch == 0 || r.Binding.Sequence == 0 || r.Binding.SetHash == ([32]byte{}) {
		return r, ErrCorrupt
	}
	return r, nil
}
func (t *transaction) saveReplica(r *ReplicaRecord) error {
	t.sb.ReplicaSequence = max(t.sb.ReplicaSequence, r.Binding.Sequence)
	if r.base == 0 {
		ptr, err := t.alloc(replicaBytes, true)
		if err != nil {
			return err
		}
		r.base = ptr
	}
	b := make([]byte, replicaBytes)
	copy(b, "RPL4")
	b[4] = byte(r.State)
	b[5] = r.operation
	if r.whole {
		b[6] = 1
	}
	diskOrder.PutUint64(b[104:], r.offset)
	diskOrder.PutUint64(b[136:], r.length)
	copy(b[8:24], r.Request.ID[:])
	copy(b[24:40], r.Request.Key.Bucket[:])
	copy(b[40:72], r.Request.Key.Object[:])
	copy(b[72:104], r.Request.Fingerprint[:])
	diskOrder.PutUint64(b[112:], r.Request.Result.Info.Length)
	diskOrder.PutUint64(b[120:], r.Request.Result.Offset)
	// Byte 128 is deprecated and remains zero.
	if r.Request.Result.Info.Deleted {
		b[129] = 1
	}
	diskOrder.PutUint64(b[144:], r.Binding.Epoch)
	diskOrder.PutUint64(b[152:], r.Binding.Sequence)
	copy(b[160:192], r.Binding.SetHash[:])
	diskOrder.PutUint64(b[200:], r.object)
	diskOrder.PutUint64(b[208:], r.receipt)
	diskOrder.PutUint64(b[216:], r.PreviousLength)
	diskOrder.PutUint16(b[224:], r.AbortStatus)
	diskOrder.PutUint64(b[232:], r.Request.Result.Info.Generation)
	diskOrder.PutUint32(b[252:], checksum(b[:252]))
	if err := t.patch(r.base, b); err != nil {
		return err
	}
	if r.State == ReplicaAborted {
		if err := t.linkOutcome(2, r.Request.Key, r.Request.ID, r.base); err != nil {
			return err
		}
	}
	return t.set(&t.sb.ObjectRoot, replicaKey(r.Request.ID), r.base)
}

func (v *Volume) pending(k Key) (bool, error) {
	ptr, err := v.lookup(pendingKey(k))
	return ptr != 0, err
}

// PrepareMutation supports the six sequenced mutation operations (1=PUT,
// 2=PUT_RANGE, 3=APPEND, 4=TRUNC, 5=DELETE, 6=CAS). It reserves the complete
// replacement and retry evidence in one transaction, without changing readers.
// Payload is streamed and sparse intervals remain sparse. No handle is retained
// while the caller waits for other nodes.
func (h *Handle) PrepareMutation(op uint8, k Key, offset, length uint64, src io.Reader, expected []byte, opts Options, binding ReplicaBinding) (Result, error) {
	if op < opPut || op > opCAS || opts.RequestID == (ID{}) || binding.Epoch == 0 || binding.Sequence == 0 || binding.SetHash == ([32]byte{}) {
		return Result{}, ErrRange
	}
	if op == opCAS && ((!opts.WholeObject && uint64(len(expected)) != length) || opts.WholeObject && offset != 0) {
		return Result{}, ErrRange
	}
	opts.prepare = &binding

	return h.mutate(op, k, offset, length, src, expected, opts)
}

// HasPendingReplica performs one exact-key index lookup. It neither scans
// replica records nor treats a probabilistic membership hint as authority.
func (h *Handle) HasPendingReplica(key Key) (bool, error) {
	return withKeyHandle(h, key, false, ID{}, func(v *Volume) (bool, error) { return v.pending(key) })
}

func (h *Handle) ReplicaStatus(id ID) (ReplicaRecord, bool, error) {
	return h.replicaStatus(id, false)
}

// PendingReplicaStatus ignores settled decisions even if a newer request
// already holds the pending key for the same object.
func (h *Handle) PendingReplicaStatus(id ID) (ReplicaRecord, bool, error) {
	return h.replicaStatus(id, true)
}

func (h *Handle) replicaStatus(id ID, pendingOnly bool) (ReplicaRecord, bool, error) {
	type answer struct {
		r     ReplicaRecord
		found bool
	}
	a, err := withReadResolver(h, func(v *Volume) (answer, error) {
		r, ok, e := v.loadReplica(id)
		if pendingOnly && e == nil && ok {
			ptr, err := v.lookup(pendingKey(r.Request.Key))
			return answer{r, ptr == r.base}, err
		}
		return answer{r, ok}, e
	})
	return a.r, a.found, err
}

// ScanReplicas passes bounded metadata copies to consumers outside volume locks.
func (h *Handle) ScanReplicas(fn func(ReplicaRecord) error) error {
	if fn == nil {
		return ErrRange
	}
	var after *ID
	for {
		rows, err := h.ScanReplicaRecords(after, 128)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		for _, row := range rows {
			if err = fn(row); err != nil {
				return err
			}
		}
		cursor := rows[len(rows)-1].Request.ID
		after = &cursor
	}
}

// RestoreReplicaAbort transfers a terminal failure after a migration fence.
// It cannot import private prepared data or overwrite a published operation.
func (h *Handle) RestoreReplicaAbort(record ReplicaRecord, opts Options) error {
	_, err := withIdentitySetHandle(h, []Key{record.Request.Key}, []ID{record.Request.ID}, false, func(v *Volume) (struct{}, error) {
		return struct{}{}, func() error {
			if err := v.flushDeferred(); err != nil {
				return err
			}
			if record.State != ReplicaAborted || record.AbortStatus < 400 || record.AbortStatus > 599 || record.Request.ID == (ID{}) || record.Binding.Epoch == 0 || record.Binding.Sequence == 0 || record.Binding.SetHash == ([32]byte{}) {
				return ErrRange
			}
			if _, found, err := v.loadDedupe(record.Request.ID); err != nil {
				return err
			} else if found {
				return ErrRequestID
			}
			prior, found, err := v.loadReplica(record.Request.ID)
			if err != nil {
				return err
			}
			if found {
				if prior.State != ReplicaAborted || prior.Request != record.Request || prior.Binding != record.Binding {
					return ErrRequestID
				}
				if prior.AbortStatus == record.AbortStatus {
					return nil
				}
			}
			if pending, err := v.pending(record.Request.Key); err != nil {
				return err
			} else if pending {
				return ErrBusy
			}
			record.base, record.object, record.receipt = prior.base, 0, 0
			t := v.transaction()
			t.admissionTag = opts.AdmissionTag
			defer t.close()
			if err := t.saveReplica(&record); err != nil {
				return err
			}
			return t.commitReserved(opts.UseGuaranteed, opts.InFlightAllowance, opts.GuaranteedAllowance)
		}()
	})
	return err
}

// ScanPendingReplicas preserves key ordering without retaining a metadata lock
// across callbacks. Concurrent settlement can remove a later record naturally.
func (h *Handle) ScanPendingReplicas(fn func(ReplicaRecord) error) error {
	return h.scanReplicaWork(4, fn)
}

// ScanReplicaWork includes the primary's pending cleanup receipts. Neither
// index contains terminal APPEND receipts or settled aborts.
func (h *Handle) ScanReplicaWork(fn func(ReplicaRecord) error) error {
	return h.scanReplicaWork(5, fn)
}
func (h *Handle) scanReplicaWork(end byte, fn func(ReplicaRecord) error) error {
	if fn == nil {
		return ErrRange
	}
	var after *indexKey
	for {
		rows, err := withReadResolver(h, func(v *Volume) ([]ReplicaRecord, error) {
			lower, upper := indexKey{3}, indexKey{end}
			if after != nil {
				lower = *after
			}
			var out []ReplicaRecord
			stop := errors.New("pending replica page complete")
			err := v.walkIndexBounds(lower, upper, func(x indexEntry) error {
				if after != nil && !lessKey(lower, x.Key) {
					return nil
				}
				r, e := v.replicaAt(x.Value)
				if e != nil {
					return e
				}
				// An aborted primary retains its pending index as an outbox until
				// every replica learns the abort. It is valid recovery evidence.
				if x.Key[0] == 4 {
					if r.State != ReplicaPublished || r.IsAppend() || x.Key != cleanupKey(r.Request.ID) {
						return ErrCorrupt
					}
				} else if x.Key != pendingKey(r.Request.Key) {
					return ErrCorrupt
				}
				r.NeedsDelivery = x.Key[0] == 3 && r.State == ReplicaPublished
				out = append(out, r)
				if len(out) == 128 {
					return stop
				}
				return nil
			})
			if errors.Is(err, stop) {
				err = nil
			}
			return out, err
		})
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		for _, row := range rows {
			if err = fn(row); err != nil {
				return err
			}
		}
		last := rows[len(rows)-1]
		cursor := pendingKey(last.Request.Key)
		if last.State == ReplicaPublished && !last.NeedsDelivery {
			cursor = cleanupKey(last.Request.ID)
		}
		after = &cursor
	}
}

func (h *Handle) DecideReplica(id ID, binding ReplicaBinding) error {
	return h.DecideReplicaWithOptions(id, binding, Options{})
}
func (h *Handle) DecideReplicaWithOptions(id ID, binding ReplicaBinding, opts Options) error {
	err := withReplicaMutation(h, id, opts.Accepted, func(v *Volume, r ReplicaRecord) error {
		if r.Binding != binding {
			return ErrPrecondition
		}
		if r.State == ReplicaAborted {
			return ErrPrecondition
		}
		if r.State >= ReplicaDecided {
			return nil
		}
		r.State = ReplicaDecided
		t := v.transaction()
		defer t.close()
		if err := t.saveReplica(&r); err != nil {
			return err
		}
		return t.commit(true)
	})
	return err
}
func (h *Handle) PublishReplica(id ID, binding ReplicaBinding) (Result, error) {
	return h.PublishReplicaWithOptions(id, binding, Options{})
}

// PublishReplicaWithOptions supplies transient admission identity at actual commit.
func (h *Handle) PublishReplicaWithOptions(id ID, binding ReplicaBinding, opts Options) (Result, error) {
	return h.publishReplica(id, binding, opts, false, ReplicaDecided)
}

// PublishPrimaryReplica schedules receipt cleanup in the publication transaction.
func (h *Handle) PublishPrimaryReplica(id ID, binding ReplicaBinding, opts Options) (Result, error) {
	return h.publishReplica(id, binding, opts, true, ReplicaDecided)
}

// PublishForDelivery keeps the existing pending key until required copies
// catch up. This pins write ordering across restart and placement changes.
func (h *Handle) PublishForDelivery(id ID, binding ReplicaBinding, opts Options) (Result, error) {
	return h.publishReplica(id, binding, opts, true, ReplicaPrepared)
}

func (h *Handle) FinishDelivery(id ID, binding ReplicaBinding) error {
	return withReplicaMutation(h, id, true, func(v *Volume, r ReplicaRecord) error {
		if r.State != ReplicaPublished || r.Binding != binding {
			return ErrPrecondition
		}
		ptr, err := v.lookup(pendingKey(r.Request.Key))
		if err != nil || ptr != r.base {
			return err
		}
		t := v.transaction()
		defer t.close()
		if err = t.remove(&t.sb.ObjectRoot, pendingKey(r.Request.Key)); err != nil {
			return err
		}
		if !r.IsAppend() {
			if err = t.set(&t.sb.ObjectRoot, cleanupKey(id), r.base); err != nil {
				return err
			}
		}
		return t.commit(true)
	})
}

// ApplyReplicaCommit consumes an authenticated decision from the owner.
// A follower never issues decisions. Publish both the data and the receipt in
// one step. If publication fails the old prepare can receive the same decision.
func (h *Handle) ApplyReplicaCommit(id ID, binding ReplicaBinding, opts Options) (Result, error) {
	return h.publishReplica(id, binding, opts, false, ReplicaPrepared)
}

func (h *Handle) publishReplica(id ID, binding ReplicaBinding, opts Options, primary bool, minimum ReplicaState) (Result, error) {
	// Keep PREPARE isolated. Only after DECIDE may we turn its immutable
	// bytes into redo images at the visible object's existing addresses.
	var patch *preparedPatch
	before := func(r ReplicaRecord, g *stripelock.Guard) error {
		if r.State < minimum || r.State > ReplicaDecided || r.Binding != binding || r.whole || (r.operation != opPutRange && r.operation != opCAS) {
			return nil
		}
		v, err := h.operationVolume(true)
		if err != nil {
			return err
		}
		pin, err := v.PinReplicaRead(r.Request.Key, id, g)
		if errors.Is(err, ErrNotFound) {
			return nil // concurrent publication
		}
		if err != nil {
			return err
		}
		defer pin.Close()
		n := r.length
		if n == 0 && r.operation == opCAS {
			n = pin.Length() // imported complete primary result
		}
		patch, err = v.prepareRawPatch(r.Request.Key, opPutRange, r.offset, n, io.NewSectionReader(pin, int64(r.offset), int64(n)), nil, Options{}, g)
		return err
	}
	return withReplicaPreparation(h, id, opts.Accepted, before, func() { patch.close(); patch = nil }, func(v *Volume, r ReplicaRecord) (Result, error) {
		if r.Binding != binding || r.State < minimum || r.State == ReplicaAborted {
			return Result{}, ErrPrecondition
		}
		if r.State == ReplicaPublished {
			return r.Request.Result, nil
		}
		old, err := v.loadObject(r.Request.Key)
		if errors.Is(err, ErrNotFound) {
			old = nil
		} else if err != nil {
			return Result{}, err
		}
		pending, err := v.lookup(pendingKey(r.Request.Key))
		if err != nil {
			return Result{}, err
		}
		if pending != r.base {
			return Result{}, ErrPrecondition
		}
		o, err := v.loadObjectAt(r.object)
		if err != nil {
			return Result{}, err
		}
		t := v.transaction()
		t.admissionTag = opts.AdmissionTag
		defer t.close()
		if patch != nil && old != nil && old.Info.Length == o.Info.Length {
			if !patch.valid.Load() {
				return Result{}, ErrBusy
			}
			if err = t.adoptPatch(patch); err != nil {
				return Result{}, err
			}
			releaseUnsharedData(t, o, old)
			t.release(o.Base, o.Size, true)
			patch.object.Info = o.Info
			o = patch.object
			if err = t.writeObject(o); err != nil {
				return Result{}, err
			}
		} else {
			releaseUnsharedData(t, old, o)
			if old != nil {
				t.release(old.Base, old.Size, true)
			}
		}
		if old != nil {
			if !old.Info.Deleted {
				t.sb.Objects--
				t.sb.LogicalBytes -= old.Info.Length
			}
		}
		if !o.Info.Deleted {
			t.sb.Objects++
			t.sb.LogicalBytes, err = add(t.sb.LogicalBytes, o.Info.Length)
			if err != nil {
				return Result{}, err
			}
		}
		t.sb.ArenaUnused = arenaAfter(t.sb.ArenaUnused, old, o)
		if err = t.set(&t.sb.ObjectRoot, objectKey(r.Request.Key), o.Base); err != nil {
			return Result{}, err
		}
		if r.receipt != 0 {
			if err = t.linkReceipt(id, r.receipt, r.Request.Key); err != nil {
				return Result{}, err
			}
		}
		r.State, r.object, r.receipt = ReplicaPublished, 0, 0
		if err = t.saveReplica(&r); err != nil {
			return Result{}, err
		}
		if !(primary && minimum == ReplicaPrepared) {
			if primary && !r.IsAppend() {
				if err = t.set(&t.sb.ObjectRoot, cleanupKey(id), r.base); err != nil {
					return Result{}, err
				}
			}
			if err = t.remove(&t.sb.ObjectRoot, pendingKey(r.Request.Key)); err != nil {
				return Result{}, err
			}
		}
		if err = t.commit(true); err != nil {
			return Result{}, err
		}
		v.cache.remove(r.Request.Key)
		return r.Request.Result, nil
	})
}

// AbortReplica requires an explicit primary abort. Absence of a commit response
// or expiry of a timeout is never authorization to call it.
func (h *Handle) AbortReplica(id ID, binding ReplicaBinding) error {
	return h.abortReplica(id, binding, false, 412)
}

// AbortReplicaPending retains an outbox reference until ALL peers have learned
// the primary's durable abort. Status is the retained original failure code.
func (h *Handle) AbortReplicaPending(id ID, binding ReplicaBinding, status uint16) error {
	if status < 400 || status > 599 {
		return ErrRange
	}
	return h.abortReplica(id, binding, true, status)
}
func (h *Handle) abortReplica(id ID, binding ReplicaBinding, hold bool, status uint16) error {
	err := withReplicaMutation(h, id, false, func(v *Volume, r ReplicaRecord) error {
		if r.Binding == binding && r.State == ReplicaAborted {
			return nil
		}
		if r.Binding != binding || r.State != ReplicaPrepared {
			return ErrPrecondition
		}
		o, err := v.loadObjectAt(r.object)
		if err != nil {
			return err
		}
		t := v.transaction()
		defer t.close()
		old, err := v.loadObject(r.Request.Key)
		if errors.Is(err, ErrNotFound) {
			old = nil
		} else if err != nil {
			return err
		}
		releaseUnsharedData(t, o, old)
		t.release(o.Base, o.Size, true)
		if r.receipt != 0 {
			t.release(r.receipt, receiptBytes, true)
		}
		r.State, r.object, r.receipt = ReplicaAborted, 0, 0
		r.AbortStatus = status
		if err := t.saveReplica(&r); err != nil {
			return err
		}
		if !hold {
			if err = t.remove(&t.sb.ObjectRoot, pendingKey(r.Request.Key)); err != nil {
				return err
			}
		}
		return t.commit(true)
	})
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	return err
}

func (h *Handle) FinishReplicaAbort(id ID, binding ReplicaBinding) error {
	err := withReplicaMutation(h, id, false, func(v *Volume, r ReplicaRecord) error {
		if r.Binding != binding || r.State != ReplicaAborted {
			return ErrPrecondition
		}
		ptr, err := v.lookup(pendingKey(r.Request.Key))
		if err != nil || ptr == 0 {
			return err
		}
		if ptr != r.base {
			return ErrPrecondition
		}
		t := v.transaction()
		defer t.close()
		if err = t.remove(&t.sb.ObjectRoot, pendingKey(r.Request.Key)); err != nil {
			return err
		}
		return t.commit(true)
	})
	if errors.Is(err, ErrNotFound) {
		return ErrPrecondition
	}
	return err
}
