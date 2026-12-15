// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"hash/crc32"
	"io"
	"sort"
)

const MaxBufferedRead = 16 << 20
const (
	opPut uint8 = iota + 1
	opPutRange
	opAppend
	opTrunc
	opDelete
	opCAS
	opSnapshot
	opDedupe
	opForget
)

func (v *Volume) Stat(k Key) (Info, error) {
	pin, err := v.PinRead(k, 0, 0, nil)
	if err != nil {
		return Info{}, err
	}
	defer pin.Close()
	return pin.Info(), nil
}
func (v *Volume) statLocked(k Key) (Info, error) {
	if e := v.check(false); e != nil {
		return Info{}, e
	}
	o, e := v.loadObject(k)
	if e != nil {
		return Info{}, e
	}
	if o.Info.Deleted {
		return Info{}, ErrNotFound
	}
	return o.Info, nil
}

func (v *Volume) readAtLocked(k Key, dst []byte, offset uint64) (int, error) {
	if e := v.check(false); e != nil {
		return 0, e
	}
	o, e := v.loadObject(k)
	if e != nil {
		return 0, e
	}
	if o.Info.Deleted {
		return 0, ErrNotFound
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if offset >= o.Info.Length {
		return 0, io.EOF
	}
	n := min(uint64(len(dst)), o.Info.Length-offset)
	if e = v.readObject(o, dst[:n], offset); e != nil {
		return 0, e
	}
	if n < uint64(len(dst)) {
		return int(n), io.EOF
	}
	return int(n), nil
}
func (v *Volume) getRangeLocked(k Key, offset, length uint64) ([]byte, Info, error) {
	if e := v.check(false); e != nil {
		return nil, Info{}, e
	}
	o, e := v.loadObject(k)
	if e != nil {
		return nil, Info{}, e
	}
	if o.Info.Deleted {
		return nil, Info{}, ErrNotFound
	}
	if offset >= o.Info.Length {
		return []byte{}, o.Info, nil
	}
	length = min(length, o.Info.Length-offset)
	if length > MaxBufferedRead {
		return nil, Info{}, ErrRange
	}
	out := make([]byte, int(length))
	e = v.readObject(o, out, offset)
	return out, o.Info, e
}

func (v *Volume) extentsLocked(k Key) ([]Extent, error) {
	if e := v.check(false); e != nil {
		return nil, e
	}
	o, e := v.loadObject(k)
	if e != nil {
		return nil, e
	}
	if o.Info.Deleted {
		return nil, ErrNotFound
	}
	var out []Extent
	var at uint64
	for _, e := range o.Spans {
		if e.Offset > at {
			out = append(out, Extent{at, e.Offset - at, true})
		}
		if len(out) > 0 && !out[len(out)-1].Zero && out[len(out)-1].Offset+out[len(out)-1].Length == e.Offset {
			out[len(out)-1].Length += e.Length
		} else {
			out = append(out, Extent{e.Offset, e.Length, false})
		}
		at = e.Offset + e.Length
	}
	if at < o.Info.Length {
		out = append(out, Extent{at, o.Info.Length - at, true})
	}
	return out, nil
}
func (v *Volume) precondition(old *object, o Options) error {
	exists := old != nil && !old.Info.Deleted
	if o.CreateOnly && exists {
		return ErrPrecondition
	}
	var length uint64
	if exists {
		length = old.Info.Length
	}
	if o.ExpectedLength != nil && *o.ExpectedLength != length {
		return ErrPrecondition
	}
	if o.Compare != nil {
		if !exists || len(o.Compare) > 1<<20 || o.CompareOffset > length || uint64(len(o.Compare)) > length-o.CompareOffset {
			return ErrPrecondition
		}
		equal, err := v.compareObject(old, o.CompareOffset, o.Compare)
		if err != nil {
			return err
		}
		if !equal {
			return ErrPrecondition
		}
	}
	return nil
}
func fingerprintCurrent(op uint8, k Key, offset, length uint64, opts Options, expected []byte) hash.Hash {
	return fingerprintWithDeprecatedRawOption(op, k, offset, length, opts, expected, false)
}
func fingerprintWithDeprecatedRawOption(op uint8, k Key, offset, length uint64, opts Options, expected []byte, deprecatedRaw bool) hash.Hash {
	h := sha256.New()
	h.Write([]byte{op})
	h.Write(k.Bucket[:])
	h.Write(k.Object[:])
	var b [8]byte
	for _, x := range []uint64{offset, length} {
		binary.LittleEndian.PutUint64(b[:], x)
		h.Write(b[:])
	}
	for _, x := range []*uint64{opts.ExpectedLength} {
		if x == nil {
			h.Write([]byte{0})
		} else {
			h.Write([]byte{1})
			binary.LittleEndian.PutUint64(b[:], *x)
			h.Write(b[:])
		}
	}
	flags := byte(0)
	if opts.CreateOnly {
		flags |= 1
	}
	if opts.WholeObject {
		flags |= 2
	}
	h.Write([]byte{flags})
	if deprecatedRaw {
		h.Write([]byte{1, 0}) // Historical explicit raw option.
	} else {
		h.Write([]byte{0}) // Deprecated request option byte.
	}
	binary.LittleEndian.PutUint64(b[:], uint64(len(expected)))
	h.Write(b[:])
	h.Write(expected)
	if opts.Compare == nil {
		h.Write([]byte{0})
	} else {
		h.Write([]byte{1})
		binary.LittleEndian.PutUint64(b[:], opts.CompareOffset)
		h.Write(b[:])
		binary.LittleEndian.PutUint64(b[:], uint64(len(opts.Compare)))
		h.Write(b[:])
		h.Write(opts.Compare)
	}
	return h
}
func validateCAS(offset uint64, expected []byte, length uint64, opts Options) error {
	if length > uint64(^uint64(0)>>1) {
		return ErrRange
	}
	if !opts.WholeObject && uint64(len(expected)) != length {
		return ErrRange
	}
	if opts.WholeObject && offset != 0 {
		return ErrRange
	}
	return nil
}

const receiptBytes = 144

func (v *Volume) loadDedupe(id ID) (dedupe, bool, error) {
	var d dedupe
	if id == (ID{}) {
		return d, false, nil
	}
	// The completed membership filter is maintained before index publication.
	// A negative proves this receipt is absent; it does not prove that the
	// request never executed. Unknown and positive hints still use the index.
	if v.sb.ReceiptRoot == 0 && !v.MayContainRequest(id) {
		return d, false, nil
	}
	ptr, e := v.receiptPointer(id)
	if e != nil || ptr == 0 {
		return d, false, e
	}
	d, e = v.dedupeAt(ptr)
	return d, e == nil, e
}

// dedupeAt decodes an already located receipt without searching its index key
// again. Callers hold the volume lock or use an immutable transaction view.
func (v *Volume) dedupeAt(ptr uint64) (dedupe, error) {
	var d dedupe
	b, e := v.descriptorBytes(ptr, receiptBytes)
	if e != nil {
		return d, e
	}
	if string(b[:4]) != "REQ2" || checksum(b[:140]) != diskOrder.Uint32(b[140:]) {
		return d, ErrCorrupt
	}
	d.importShadow = b[102]&1 != 0
	copy(d.Key.Bucket[:], b[4:20])
	copy(d.Key.Object[:], b[20:52])
	copy(d.Fingerprint[:], b[52:84])
	if b[100] != 0 {
		return d, ErrCorrupt
	}
	d.Result = Result{Info: Info{Length: diskOrder.Uint64(b[92:]), Deleted: b[101] != 0}, Offset: diskOrder.Uint64(b[104:])}
	return d, nil
}
func (t *transaction) saveReceipt(id ID, d dedupe) error {
	if id == (ID{}) {
		return nil
	}
	off, err := t.writeReceipt(d)
	if err != nil {
		return err
	}
	if t.sb.UpgradePending && t.sb.ReceiptRoot == 0 {
		return t.set(&t.sb.ObjectRoot, requestKey(id), off)
	}
	return t.linkReceipt(id, off)
}
func (t *transaction) writeReceipt(d dedupe) (uint64, error) {
	b := make([]byte, receiptBytes)
	copy(b, "REQ2")
	if d.importShadow {
		b[102] = 1
	}
	copy(b[4:20], d.Key.Bucket[:])
	copy(b[20:52], d.Key.Object[:])
	copy(b[52:84], d.Fingerprint[:])
	diskOrder.PutUint64(b[92:], d.Result.Info.Length)
	// Byte 100 is deprecated and remains zero for existing record layout.
	if d.Result.Info.Deleted {
		b[101] = 1
	}
	diskOrder.PutUint64(b[104:], d.Result.Offset)
	diskOrder.PutUint32(b[140:], checksum(b[:140]))
	off, e := t.alloc(receiptBytes, true)
	if e != nil {
		return 0, e
	}
	if e = t.patch(off, b); e != nil {
		return 0, e
	}
	return off, nil
}
func (v *Volume) operationStatusLocked(id ID) (Result, bool, error) {
	d, found, e := v.loadDedupe(id)
	return d.Result, found, e
}
func (v *Volume) forgetRequestLocked(id ID) error { return v.forgetRequestsLocked([]ID{id}) }

// Batch retry-record cleanup shares one WAL commit. No part is published if
// any supplied ID still owns a prepared replica or an unfinished abort fence.
func (v *Volume) forgetRequestsLocked(ids []ID) error {
	if len(ids) > 4096 {
		return ErrRange
	}
	seen := make(map[ID]bool, len(ids))
	t := v.transaction()
	changed := false
	defer t.close()
	for _, id := range ids {
		if seen[id] {
			return ErrRange
		}
		seen[id] = true

		if id == (ID{}) {
			return ErrRange
		}
		r, hasReplica, err := v.loadReplica(id)
		if err != nil {
			return err
		}
		if hasReplica && r.State != ReplicaPublished && r.State != ReplicaAborted {
			return ErrBusy
		}
		if hasReplica && r.State == ReplicaAborted {
			pending, err := v.lookup(pendingKey(r.Request.Key))
			if err != nil {
				return err
			}
			if pending == r.base {
				return ErrBusy
			}
		}
		off, e := v.receiptPointer(id)
		if e != nil {
			return e
		}
		if off == 0 && !hasReplica {
			continue
		}
		if hasReplica {
			t.release(r.base, replicaBytes, true)
			if e = t.remove(&t.sb.ObjectRoot, replicaKey(id)); e != nil {
				return e
			}
		}
		if off != 0 {
			t.release(off, receiptBytes, true)
			inReceiptTree := false
			if t.sb.ReceiptRoot != 0 {
				pointer, lookupErr := treeLookup(t.node, t.sb.ReceiptRoot, receiptKey(id))
				if lookupErr != nil {
					return lookupErr
				}
				inReceiptTree = pointer != 0
			}
			if inReceiptTree {
				if t.changed == nil {
					t.changed = make(map[indexKey]bool)
				}
				t.changed[requestKey(id)] = true
				e = t.remove(&t.sb.ReceiptRoot, receiptKey(id))
			} else {
				e = t.remove(&t.sb.ObjectRoot, requestKey(id))
			}
			if e != nil {
				return e
			}
		}
		changed = true
	}
	if !changed {
		return nil
	}
	return t.commit(false)
}

func oldPieces(v *Volume, o *object, limit, cutStart, cutEnd uint64) []payloadPiece {
	var pieces []payloadPiece
	if o == nil || o.Info.Deleted {
		return pieces
	}
	for _, s := range o.Spans {
		end := min(s.Offset+s.Length, limit)
		start := s.Offset
		if start >= end {
			continue
		}
		if cutStart < cutEnd && start < cutEnd && cutStart < end {
			if start < cutStart {
				n := cutStart - start
				pieces = append(pieces, payloadPiece{start, n, &objectReader{v, o, start, n}})
			}
			start = max(start, cutEnd)
		}
		if start < end {
			pieces = append(pieces, payloadPiece{start, end - start, &objectReader{v, o, start, end - start}})
		}
	}
	return pieces
}
func (v *Volume) mutateWithRetryLocked(op uint8, k Key, offset, length uint64, src io.Reader, expected []byte, opts Options) (Result, error) {
	if !opts.Accepted && opts.prepare == nil && v.readPins.any() {
		opts.Accepted = true
		result, err := v.acceptedMutation(op, k, offset, length, src, expected, opts)
		if err == nil {
			err = publicationFailure(v.flushDeferred())
		}
		return result, err
	}
	if opts.Accepted {
		return v.acceptedMutation(op, k, offset, length, src, expected, opts)
	}
	if err := v.flushDeferred(); err != nil {
		return Result{}, err
	}
	return v.mutateCore(op, k, offset, length, src, expected, opts)
}
func (v *Volume) mutateCore(op uint8, k Key, offset, length uint64, src io.Reader, expected []byte, opts Options) (Result, error) {
	if opts.reservation != nil {
		r := opts.reservation
		if r.knownReplay && opts.RequestID == (ID{}) {
			opts.RequestID = r.opts.RequestID
		}
		if err := r.acquire(v, op, k, offset, length, opts, expected); err != nil {
			return Result{}, err
		}
		published := false
		defer func() { r.finish(published) }()
		result, err := v.mutateCoreBody(op, k, offset, length, src, expected, opts)
		published = err == nil
		return result, err
	}
	return v.mutateCoreBody(op, k, offset, length, src, expected, opts)
}
func (v *Volume) mutateCoreBody(op uint8, k Key, offset, length uint64, src io.Reader, expected []byte, opts Options) (Result, error) {
	if opts.patch != nil && !opts.patch.valid.Load() || opts.conditionProof != nil && !opts.conditionProof.valid.Load() {
		return Result{}, ErrBusy
	}
	var checkErr error
	if opts.Accepted {
		checkErr = v.checkBuffered()
	} else {
		checkErr = v.check(true)
	}
	if checkErr != nil {
		return Result{}, checkErr
	}
	payload := op != opTrunc && op != opDelete
	if payload && (length > uint64(^uint64(0)>>1) || length > 0 && src == nil) {
		return Result{}, ErrRange
	}
	if payload {
		if _, e := add(offset, length); e != nil {
			return Result{}, e
		}
	}
	// Only APPEND needs a durable replay receipt. Prepared replica operations
	// retain their fingerprint until publication; an unrelated idempotent write
	// does not hash its payload merely because the protocol has a request ID.
	var h hash.Hash
	makeHash := func() hash.Hash {
		h = fingerprint(op, k, offset, length, opts, expected)
		if opts.inputHash != nil {
			h = opts.inputHash
		}
		if opts.reservation != nil {
			h = opts.reservation.hash
		}
		if opts.patch != nil {
			h = opts.patch.hash
		}
		return h
	}
	if op == opAppend || opts.prepare != nil {
		makeHash()
	}
	if opts.RequestID != (ID{}) {
		r, found, err := v.loadReplica(opts.RequestID)
		if err != nil {
			return Result{}, err
		}
		// A retry of the same prepare may race with publication. While the
		// replica record still exists, validate its binding and fingerprint
		// before returning the result. The input was already hashed by the
		// handle. Reapplying it would read a spent PUT or recompare a CAS.
		if found && (r.State != ReplicaPublished || opts.prepare != nil && op != opAppend) {
			if h == nil {
				makeHash()
			}
			if r.State != ReplicaAborted && (opts.prepare == nil || r.Binding != *opts.prepare) {
				return Result{}, ErrBusy
			}
			if payload && length > 0 && opts.reservation == nil && opts.patch == nil && opts.inputHash == nil {
				if _, err := io.CopyN(h, src, int64(length)); err != nil {
					return Result{}, err
				}
			}
			var fp [32]byte
			copy(fp[:], h.Sum(nil))
			if r.Request.Key != k || !matchesRequestFingerprint(h, r.Request.Fingerprint) {
				return Result{}, ErrRequestID
			}
			if r.State == ReplicaAborted {
				return Result{}, &ReplicaAbortError{Status: r.AbortStatus}
			}
			return r.Request.Result, nil
		}
	}
	prior, retry := dedupe{}, false
	var e error
	if op == opAppend {
		prior, retry, e = v.loadDedupe(opts.RequestID)
		if e != nil {
			return Result{}, e
		}
	}
	if retry {
		if payload && length > 0 && opts.reservation == nil && opts.patch == nil && opts.inputHash == nil {
			if _, e = io.CopyN(h, src, int64(length)); e != nil {
				return Result{}, e
			}
		}
		var fp [32]byte
		copy(fp[:], h.Sum(nil))
		if prior.Key != k || !matchesRequestFingerprint(h, prior.Fingerprint) {
			return Result{}, ErrRequestID
		}
		return prior.Result, nil
	}
	if busy, err := v.pending(k); err != nil {
		return Result{}, err
	} else if busy {
		return Result{}, ErrBusy
	}
	old, e := v.loadObject(k)
	if errors.Is(e, ErrNotFound) {
		old = nil
	} else if e != nil {
		return Result{}, e
	}
	checkedOpts := opts
	if opts.patch != nil || opts.conditionProof != nil {
		checkedOpts.Compare = nil
	}
	if e = v.precondition(old, checkedOpts); e != nil {
		return Result{}, e
	}
	if opts.prepare == nil && opts.reservation == nil && (op == opPutRange || op == opCAS && !opts.WholeObject) && objectAliases(old) {
		direct := false
		for _, span := range old.Spans {
			direct = direct || span.Direct
		}
		if direct {
			if e = v.rewriteObject(k, old, opts); e != nil {
				return Result{}, e
			}
			old, e = v.loadObject(k)
			if e != nil {
				return Result{}, e
			}
		}
	}
	o := cloneObject(old)
	if opts.patch != nil {
		o = opts.patch.object
	}
	alive := old != nil && !old.Info.Deleted
	if !alive {
		o.Info.Length = 0
		o.Spans = nil
		o.ListBlocks = nil
		o.Segmented = false
	}
	replace := op == opPut || op == opCAS && opts.WholeObject
	if op == opAppend {
		offset = o.Info.Length
	}
	end, e := add(offset, length)
	if e != nil && payload {
		return Result{}, e
	}
	if op == opCAS && opts.WholeObject && !opts.CreateOnly && (opts.conditionProof == nil || !opts.conditionProof.cas) {
		// Whole-object byte CAS includes the old length. The read and update
		// share this volume write handle; no client-side revision is needed.
		if !alive || uint64(len(expected)) != o.Info.Length {
			return Result{}, ErrPrecondition
		}
		equal, err := v.compareObject(o, 0, expected)
		if err != nil {
			return Result{}, err
		}
		if !equal {
			return Result{}, ErrPrecondition
		}
	}
	if op == opCAS && !opts.WholeObject && opts.patch == nil && (opts.conditionProof == nil || !opts.conditionProof.cas) {
		equal, err := v.compareObjectZeroExtended(o, offset, expected)
		if err != nil {
			return Result{}, err
		}
		if !equal {
			return Result{}, ErrPrecondition
		}
	}
	newLength := o.Info.Length
	if replace {
		newLength = length
	} else if payload {
		newLength = max(newLength, end)
	} else if op == opTrunc {
		newLength = length
	} else {
		newLength = 0
	}
	t := v.transaction()
	t.admissionTag = opts.AdmissionTag
	defer t.close()
	if old != nil && old.Inline {
		switch {
		case opts.patch != nil && opts.patch.object.Inline:
			// The prepared small edit owns a complete replacement inline value.
		case replace || op == opDelete || op == opTrunc:
			o.Inline, o.InlineData = false, nil
		default:
			// A retained span must not point into a descriptor which can move or
			// shrink when this mutation publishes. Materialize only that small
			// inline payload in the same atomic transaction.
			materialized := cloneObject(old)
			materialized.Inline, materialized.InlineData = false, nil
			if old.Info.Length != 0 {
				data := make([]byte, old.Info.Length)
				if err := t.readBytes(data, old.Base+16); err != nil {
					return Result{}, err
				}
				at, err := t.alloc(old.Info.Length, false)
				if err != nil {
					return Result{}, err
				}
				if err := t.patch(at, data); err != nil {
					return Result{}, err
				}
				materialized.Spans[0].Location = at
			}
			old, o = materialized, cloneObject(materialized)
		}
	}
	reader := src
	if payload && length > 0 && h != nil && opts.reservation == nil && opts.patch == nil {
		reader = io.TeeReader(src, h)
	}
	if opts.prepare != nil {
		// Prepared writes own their allocations. Never change an arena,
		// checksum table or descriptor still used by readers.
		var pieces []payloadPiece
		cow := !replace && op != opDelete
		switch {
		case replace:
			if length > 0 {
				pieces = []payloadPiece{{0, length, reader}}
			}
		case op == opDelete:
		case op == opTrunc:
			if !cow {
				pieces = oldPieces(v, old, newLength, 0, 0)
			}
		default:
			if !cow {
				pieces = oldPieces(v, old, newLength, offset, end)
			}
			if length > 0 {
				pieces = append(pieces, payloadPiece{offset, length, reader})
			}
			sort.Slice(pieces, func(i, j int) bool { return pieces[i].offset < pieces[j].offset })
		}
		var spans []dataSpan
		var err error
		appendArena := op == opAppend
		if opts.patch != nil {
			t.pageGuard = opts.patch.pageGuard
			opts.patch.pageGuard = nil
			for off, page := range opts.patch.pages {
				if t.prepaidPages == nil {
					t.prepaidPages = make(map[uint64]bool)
				}
				t.prepaidPages[off] = true
				t.pages[off] = page
			}
			for _, part := range opts.patch.parts {
				if _, err = t.adoptPayload(part, 0); err != nil {
					return Result{}, err
				}
			}
			spans = opts.patch.object.Spans
		} else if opts.reservation != nil {
			spans, err = t.adoptPayload(opts.reservation, offset)
		} else if appendArena {
			spans, err = v.stageReplicaAppend(t, old, offset, length, reader)
		} else {
			spans, err = v.stageReplicaPayload(t, pieces)
		}
		if err != nil {
			return Result{}, err
		}
		if cow && opts.patch == nil && (!appendArena || opts.reservation != nil) {
			cutStart, cutEnd := offset, end
			if opts.reservation != nil && opts.reservation.absoluteSpans {
				cutStart, cutEnd = opts.reservation.replaceStart, opts.reservation.replaceEnd
			}
			if op == opTrunc {
				cutStart, cutEnd = 0, 0
			}
			retained, err := v.retainSpans(old, newLength, cutStart, cutEnd)
			if err != nil {
				return Result{}, err
			}
			spans = append(retained, spans...)
			sort.Slice(spans, func(i, j int) bool { return spans[i].Offset < spans[j].Offset })
		}
		o = &object{Info: Info{Length: newLength, Deleted: op == opDelete}, Spans: spans, Segmented: op == opAppend || len(spans) > 1}
		if err = t.writeObject(o); err != nil {
			return Result{}, err
		}
		result := Result{Info: o.Info, Offset: offset}
		var fp [32]byte
		copy(fp[:], h.Sum(nil))
		r := ReplicaRecord{Request: RequestRecord{ID: opts.RequestID, Key: k, Fingerprint: fp, Result: result}, Binding: *opts.prepare, State: ReplicaPrepared, object: o.Base, operation: op, whole: opts.WholeObject, offset: offset, length: length}
		if op == opAppend {
			r.receipt, err = t.writeReceipt(dedupe{Key: k, Fingerprint: fp, Result: result})
			if err != nil {
				return Result{}, err
			}
		}
		if old != nil {
			if !old.Info.Deleted {
				r.PreviousLength = old.Info.Length
			}
		}
		if err = t.saveReplica(&r); err != nil {
			return Result{}, err
		}
		if err = t.set(&t.sb.ObjectRoot, pendingKey(k), r.base); err != nil {
			return Result{}, err
		}
		if err = t.commitReserved(opts.UseGuaranteed, opts.InFlightAllowance, opts.GuaranteedAllowance); err != nil {
			return Result{}, err
		}
		return result, nil
	}
	if old != nil && old.Inline && op == opTrunc && newLength <= 32 {
		data := make([]byte, newLength)
		if old.Info.Length != 0 {
			prefix := min(newLength, old.Info.Length)
			if err := t.readBytes(data[:prefix], old.Base+16); err != nil {
				return Result{}, err
			}
		}
		o.Inline, o.InlineData, o.Spans = true, data, nil
	} else if opts.patch != nil {
		t.pageGuard = opts.patch.pageGuard
		opts.patch.pageGuard = nil
		for off, page := range opts.patch.pages {
			if t.prepaidPages == nil {
				t.prepaidPages = make(map[uint64]bool)
			}
			t.prepaidPages[off] = true
			t.pages[off] = page
		}
		for _, part := range opts.patch.parts {
			if _, err := t.adoptPayload(part, 0); err != nil {
				return Result{}, err
			}
		}
		o.Spans = opts.patch.object.Spans
		o.Segmented = opts.patch.object.Segmented
		o.dirtyFrom = -1
		if op == opTrunc {
			releaseUnsharedData(t, old, o)
		}
	} else if opts.reservation != nil {
		next, err := t.adoptPayload(opts.reservation, offset)
		if err != nil {
			return Result{}, err
		}
		if !replace {
			cutStart, cutEnd := offset, end
			if opts.reservation.absoluteSpans {
				cutStart, cutEnd = opts.reservation.replaceStart, opts.reservation.replaceEnd
			}
			retained, err := v.retainSpans(old, newLength, cutStart, cutEnd)
			if err != nil {
				return Result{}, err
			}
			next = append(retained, next...)
			sort.Slice(next, func(i, j int) bool { return next[i].Offset < next[j].Offset })
		}
		o.Spans = next
		o.Segmented = op == opAppend || len(next) > 1
		o.ListBlocks = nil
		o.ListHead = 0
		o.ListTail = 0
		o.dirtyFrom = -1
		releaseUnsharedData(t, old, o)
	} else if replace && reusableReplacement(old, length) && v.staging == nil {
		if e = t.writeRange(o, 0, length, reader); e != nil {
			return Result{}, e
		}
		spans, err := v.retainSpans(o, newLength, 0, 0)
		if err != nil {
			return Result{}, err
		}
		o.Spans = spans
		for i := range o.Spans {
			if o.Spans[i].Direct {
				continue
			}
			if err := t.trimRawAllocation(&o.Spans[i]); err != nil {
				return Result{}, err
			}
		}
		o.Segmented = len(spans) > 1
		if !o.Segmented {
			o.ListBlocks = nil
			o.ListHead, o.ListTail = 0, 0
		}
		releaseUnsharedData(t, old, o)
		o.dirtyFrom = -1
	} else if op == opAppend {
		o.Segmented = true
		o.dirtyFrom = max(0, len(o.Spans)-1)
		if length > 0 {
			if e = t.appendPayload(o, offset, reader, length); e != nil {
				return Result{}, e
			}
		}
		o.dirtyUntil = len(o.Spans)
	} else if op == opPutRange || op == opCAS && !opts.WholeObject {
		if e = t.writeRange(o, offset, length, reader); e != nil {
			return Result{}, e
		}
		releaseUnsharedData(t, old, o)
	} else {
		var pieces []payloadPiece
		if replace {
			if length > 0 {
				pieces = []payloadPiece{{0, length, reader}}
			}
			o.Segmented = false
		} else if op == opDelete {
			o.Segmented = false
		} else if op == opTrunc {
			pieces = oldPieces(v, old, newLength, 0, 0)
		}
		spans, e := t.storePacked(pieces)
		if e != nil {
			return Result{}, e
		}
		releaseData(t, old)
		o.Spans = spans
		o.ListBlocks = nil
		o.ListHead = 0
		o.ListTail = 0
	}
	o.Info = Info{Length: newLength, Deleted: op == opDelete}
	if old != nil && !old.Info.Deleted {
		t.sb.Objects--
		t.sb.LogicalBytes -= old.Info.Length
	}
	if !o.Info.Deleted {
		if newLength > ^uint64(0)-t.sb.LogicalBytes {
			return Result{}, ErrRange
		}
		t.sb.Objects++
		t.sb.LogicalBytes += newLength
	}
	t.sb.ArenaUnused = arenaAfter(t.sb.ArenaUnused, old, o)
	retireInline := old != nil && old.Inline && o.Inline && o.Base == old.Base
	if retireInline {
		o.Base, o.Size = 0, 0 // Preserve preimages held by pinned readers.
	}
	if e = t.saveObject(k, o); e != nil {
		return Result{}, e
	}
	if retireInline {
		t.release(old.Base, old.Size, true)
	}
	result := Result{Info: o.Info, Offset: offset}
	var fp [32]byte
	if h != nil {
		copy(fp[:], h.Sum(nil))
	}
	if op == opAppend {
		if e = t.saveReceipt(opts.RequestID, dedupe{Key: k, Fingerprint: fp, Result: result}); e != nil {
			return Result{}, e
		}
	}
	if e = t.commitReserved(opts.UseGuaranteed, opts.InFlightAllowance, opts.GuaranteedAllowance); e != nil {
		return Result{}, e
	}
	v.cache.remove(k)
	return result, nil
}

// Accepted whole replacements never reuse the old allocation: the new payload
// gets a fresh reservation written in place, and the same publication releases
// the old bytes. Reuse would turn the overwrite into retained redo pages.
// Reuse independently owned payload allocations under the volume write lock.
// Existing spans stay at their address when the replacement fits.
// Whole RAW PUT/CAS represents one packed payload, not an append arena. Reuse
// an existing contiguous allocation only when the complete replacement fits.
// Extending it via writeRange would append one new span on every small growth,
// making later full reads, comparisons and accounting proportional to its edit
// history. Otherwise allocate one packed replacement and release the old data
// inside the same transaction/volume lock; the public object ID never changes.
// Ranged writes and APPEND keep their existing in-place/arena paths.
func reusableReplacement(o *object, length uint64) bool {
	if !reusableObject(o) {
		return false
	}
	if len(o.Spans) != 1 {
		return false
	}
	span := o.Spans[0]
	return !span.Direct && span.Offset == 0 && span.Skip == 0 && length <= span.Length
}

func reusableObject(o *object) bool {
	if o == nil || o.Info.Deleted || objectAliases(o) {
		return false
	}
	return true
}
func arenaUnused(o *object) uint64 {
	var n uint64
	if o != nil && o.Segmented {
		var regions []allocation
		for _, s := range o.Spans {
			regions = append(regions, allocation{s.Location + s.Stored, s.Capacity - s.Stored, false})
		}
		for _, a := range mergeAllocations(regions) {
			n += a.n
		}
	}
	return n
}
func arenaAfter(total uint64, old, next *object) uint64 {
	return total - arenaUnused(old) + arenaUnused(next)
}
func (t *transaction) appendPayload(o *object, offset uint64, src io.Reader, length uint64) error {
	if len(o.Spans) > 0 {
		last := &o.Spans[len(o.Spans)-1]
		if !last.Direct && last.Skip == 0 && last.Length == last.Stored && last.Offset+last.Length == offset && length <= last.Capacity-last.Stored {
			// Continue the stored CRC with only the new bytes. Reading the old
			// arena would turn each tiny append into an ever larger read.
			oldLength := last.Length
			oldCount := (oldLength + BlockSize - 1) / BlockSize
			count := (oldLength + length + BlockSize - 1) / BlockSize
			oldChecks := checksumsSize(*last)
			oldTable := last.Checksums
			if count > 1 && count*4 != oldChecks {
				next, e := t.alloc(count*4, true)
				if e != nil {
					return e
				}
				if oldChecks > 0 {
					buf := make([]byte, min(uint64(64<<10), oldChecks))
					for off := uint64(0); off < oldChecks; {
						n := min(uint64(len(buf)), oldChecks-off)
						if e = t.readBytes(buf[:n], oldTable+off); e != nil {
							return e
						}
						if e = t.patch(next+off, buf[:n]); e != nil {
							return e
						}
						off += n
					}
					t.release(oldTable, oldChecks, true)
				} else if oldCount == 1 {
					var b [4]byte
					diskOrder.PutUint32(b[:], last.CRC)
					if e = t.patch(next, b[:]); e != nil {
						return e
					}
				}
				last.Checksums = next
			}
			position := oldLength
			remaining := length
			buf := make([]byte, min(uint64(BlockSize), length))
			for remaining > 0 {
				index := position / BlockSize
				within := position % BlockSize
				crc := uint32(0)
				if within > 0 {
					if oldCount == 1 && index == 0 {
						crc = last.CRC
					} else {
						var b [4]byte
						if e := t.readBytes(b[:], last.Checksums+index*4); e != nil {
							return e
						}
						crc = diskOrder.Uint32(b[:])
					}
				}
				n := min(uint64(len(buf)), remaining, uint64(BlockSize)-within)
				raw := buf[:n]
				if _, e := io.ReadFull(src, raw); e != nil {
					return e
				}
				crc = crc32.Update(crc, crcTable, raw)
				if e := t.writeBytes(last.Location+position, raw); e != nil {
					return e
				}
				if count == 1 {
					last.CRC = crc
				} else {
					var b [4]byte
					diskOrder.PutUint32(b[:], crc)
					if e := t.patch(last.Checksums+index*4, b[:]); e != nil {
						return e
					}
				}
				position += n
				remaining -= n
			}
			last.Length += length
			last.Stored += length
			return nil
		}
	}
	capacity := align(length)
	if capacity < PageSize {
		capacity = PageSize
	}
	if n := len(o.Spans); n > 0 {
		capacity = max(capacity, min(o.Spans[n-1].Capacity*2, uint64(BlockSize)))
	}
	base, e := t.alloc(capacity, false)
	if e != nil {
		return e
	}
	s := dataSpan{Offset: offset, Length: length, Location: base, Stored: length, Capacity: capacity}
	count := (length + BlockSize - 1) / BlockSize
	if count > 1 {
		s.Checksums, e = t.alloc(count*4, true)
		if e != nil {
			return e
		}
	}
	buf := make([]byte, BlockSize)
	for i := uint64(0); i < count; i++ {
		n := min(uint64(BlockSize), length-i*BlockSize)
		raw := buf[:n]
		if _, e = io.ReadFull(src, raw); e != nil {
			return e
		}
		if e = t.writeBytes(base+i*BlockSize, raw); e != nil {
			return e
		}
		crc := checksum(raw)
		if count == 1 {
			s.CRC = crc
		} else {
			var b [4]byte
			diskOrder.PutUint32(b[:], crc)
			if e = t.patch(s.Checksums+i*4, b[:]); e != nil {
				return e
			}
		}
	}
	o.Spans = append(o.Spans, s)
	return nil
}
