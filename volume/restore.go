// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"io"
)

type ExtentSource func(yield func(offset uint64, data io.Reader, length uint64) error) error
type RequestRecord struct {
	ID          ID
	Key         Key
	Fingerprint [32]byte
	Result      Result
}

func (v *Volume) restoreLocked(k Key, info Info, source ExtentSource, opts Options, replayable bool) (err error) {
	if opts.importReservation == nil {
		return ErrPrecondition
	}
	if opts.importReservation != nil {
		r := opts.importReservation
		if err = r.acquire(v, k, info, opts); err != nil {
			return err
		}
		defer func() { r.finish(err == nil) }()
	}
	return v.restoreCoreLocked(k, info, source, opts, replayable)
}
func (v *Volume) restoreCoreLocked(k Key, info Info, source ExtentSource, opts Options, replayable bool) error {
	var prepared ReplicaRecord
	var havePrepared bool
	if opts.prepare != nil {
		if opts.RequestID == (ID{}) || opts.prepare.Epoch == 0 || opts.prepare.Sequence == 0 || opts.prepare.SetHash == ([32]byte{}) {
			return ErrRange
		}
		var err error
		prepared, havePrepared, err = v.loadReplica(opts.RequestID)
		if err != nil {
			return err
		}
	}

	if busy, err := v.pending(k); err != nil {
		return err
	} else if busy && !havePrepared {
		return ErrBusy
	}
	if info.Deleted && info.Length != 0 {
		return ErrRange
	}
	old, e := v.loadObject(k)
	if e == ErrNotFound {
		old = nil
	} else if e != nil {
		return e
	}
	prior, retry := dedupe{}, false
	if opts.replicaPut != nil && opts.replicaPut.operation == opAppend {
		prior, retry, e = v.loadDedupe(opts.RequestID)
		if e != nil {
			return e
		}
	}
	if opts.importReservation.requireShadow && old != nil && !old.importShadow {
		return ErrPrecondition
	}
	if !retry && !havePrepared && opts.replicaPut == nil {
		if e = v.precondition(old, opts); e != nil {
			return e
		}
	}
	h := opts.importReservation.hash
	var fp [32]byte
	copy(fp[:], h.Sum(nil))
	result := Result{Info: info}
	operation := uint8(opSnapshot)
	if put := opts.replicaPut; put != nil {
		if opts.prepare == nil || put.record.ID != opts.RequestID || put.record.Key != k || put.record.Result.Info != info || (put.operation != opAppend && put.operation != opCAS && put.operation != opPutRange && put.operation != opTrunc) {
			return ErrRange
		}
		fp, result, operation = put.record.Fingerprint, put.record.Result, put.operation
	}
	if havePrepared {
		if prepared.Request.Key != k || prepared.Request.Fingerprint != fp || prepared.Binding != *opts.prepare || prepared.Request.Result != result || prepared.operation != operation {
			return ErrRequestID
		}
		if prepared.State == ReplicaAborted {
			return &ReplicaAbortError{Status: prepared.AbortStatus}
		}
		return nil
	}
	if retry {
		if prior.Key != k || prior.Fingerprint != fp {
			return ErrRequestID
		}
		return nil
	}
	t := v.transaction()
	t.admissionTag = opts.AdmissionTag
	defer t.close()
	spans, e := t.adoptImport(opts.importReservation)
	if e != nil {
		return e
	}
	o := &object{importShadow: opts.ImportShadow, Info: info, Spans: spans, Segmented: opts.restoreSegmented}
	if opts.prepare != nil {
		if e = t.writeObject(o); e != nil {
			return e
		}
		record := ReplicaRecord{Request: RequestRecord{ID: opts.RequestID, Key: k, Fingerprint: fp, Result: result}, Binding: *opts.prepare, State: ReplicaPrepared, object: o.Base, operation: operation}
		if old != nil && !old.Info.Deleted {
			record.PreviousLength = old.Info.Length
		}
		if operation == opAppend {
			record.receipt, e = t.writeReceipt(dedupe{Key: k, Fingerprint: fp, Result: result})
			if e != nil {
				return e
			}
		}
		if e = t.saveReplica(&record); e != nil {
			return e
		}
		if e = t.set(&t.sb.ObjectRoot, pendingKey(k), record.base); e != nil {
			return e
		}
		return t.commitReserved(opts.UseGuaranteed, opts.InFlightAllowance, opts.GuaranteedAllowance)
	}

	if old != nil {
		o.Base, o.Size = old.Base, old.Size
	}
	releaseData(t, old)
	if old != nil && !old.Info.Deleted {
		t.sb.Objects--
		t.sb.LogicalBytes -= old.Info.Length
	}
	if !info.Deleted {
		t.sb.Objects++
		var err error
		t.sb.LogicalBytes, err = add(t.sb.LogicalBytes, info.Length)
		if err != nil {
			return err
		}
	}
	t.sb.ArenaUnused = arenaAfter(t.sb.ArenaUnused, old, o)
	if e = t.saveObject(k, o); e != nil {
		return e
	}
	if operation == opAppend {
		if e = t.saveReceipt(opts.RequestID, dedupe{importShadow: opts.ImportShadow, Key: k, Fingerprint: fp, Result: Result{Info: info}}); e != nil {
			return e
		}
	}
	if e = t.commitReserved(opts.UseGuaranteed, opts.InFlightAllowance, opts.GuaranteedAllowance); e != nil {
		return e
	}
	v.cache.remove(k)
	return nil
}
func (v *Volume) restoreRequestLocked(x RequestRecord, opts Options) error {
	if x.ID == (ID{}) {
		return ErrRange
	}
	old, ok, e := v.loadDedupe(x.ID)
	if e != nil {
		return e
	}
	if ok {
		if old.Key != x.Key || old.Fingerprint != x.Fingerprint || old.Result != x.Result {
			return ErrRequestID
		}
		return nil
	}
	t := v.transaction()
	t.admissionTag = opts.AdmissionTag
	defer t.close()
	if e = t.saveReceipt(x.ID, dedupe{importShadow: opts.ImportShadow, Key: x.Key, Fingerprint: x.Fingerprint, Result: x.Result}); e != nil {
		return e
	}
	return t.commitReserved(opts.UseGuaranteed, opts.InFlightAllowance, opts.GuaranteedAllowance)
}
func (v *Volume) scanRequestsLocked(fn func(RequestRecord) error) error {
	return v.walkIndex(func(x indexEntry) error {
		if x.Key[0] != 1 {
			return nil
		}
		var id ID
		copy(id[:], x.Key[1:17])
		d, found, e := v.loadDedupe(id)
		if e != nil {
			return e
		}
		if !found {
			return ErrCorrupt
		}
		return fn(RequestRecord{ID: id, Key: d.Key, Fingerprint: d.Fingerprint, Result: d.Result})
	})
}

// PrepareRestore stages a sparse trusted snapshot using the same durable ALL
// decision protocol as ordinary mutations. No content becomes visible at prepare.
func (h *Handle) PrepareRestore(k Key, info Info, source ExtentSource, opts Options, binding ReplicaBinding) (Result, error) {
	opts.prepare = &binding

	err := h.restoreWithImport(k, info, source, opts)
	return Result{Info: info}, err
}
