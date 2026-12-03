// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"io"
	"runtime"
	"sync"
)

// Handle is a closeable operation capability, not a transaction or retained
// volume lock. Metadata methods take the volume mutex only for their own phase;
// keyed methods use the process-wide stripe pool. OpenGuarded propagates an
// explicit existing guard, verifies coverage, and never reacquires it.
//
// Stat followed by CopyTo is not an atomic compound operation. Use PinRead or
// PinReadChecked for an immutable descriptor/range across multiple reads. Data
// consumers, hashing and decompression use pinned storage outside the metadata
// mutex. CopyTo may run repeatedly; neither CopyTo nor Close implies Sync.
//
// Handle methods and Close serialize through a private lifetime mutex. Defer
// Close immediately after Open; AddCleanup is only a fallback, whose execution
// time is not guaranteed. Callbacks must not reenter or close the same handle.
// Handle and Volume must not be copied.
type Handle struct {
	lease   *handleLease
	cleanup runtime.Cleanup
}

// The cleanup owns the lease, never the Handle. Keeping the Handle reachable
// from here (even through a closure) would prevent its cleanup from running.
type handleLease struct {
	mu     sync.Mutex
	v      *Volume
	write  bool
	closed bool
	guard  *stripelock.Guard
	try    bool
}

// Open checks local admission and returns an operation handle. write controls
// mutation permission; no volume lock is retained while this handle is idle.
// Maintenance/private preparation admission may wait without excluding readers.
func (v *Volume) Open(write bool) (*Handle, error) {
	if write && !v.AccountingReady() {
		return nil, ErrAccountingNotReady
	}
	if write {
		v.mu.Lock()
		// Blocking admission waits for exclusive allocator maintenance/private
		// payload staging. Those paths release mu for I/O and broadcast before
		// relinquishing their reservation; exposing their transient ErrBusy
		// here would make concurrent ordinary callers fail nondeterministically.
		// Ordinary checkpoints have neither flag and still admit pipelined writes.
		for v.maintenance != 0 || v.preparing {
			v.prepareCond.Wait()
		}
	} else {
		v.mu.RLock()
	}
	return v.openHandleLocked(write)
}

// TryOpen is for idle maintenance: busy volumes are skipped instead of queuing
// a background writer ahead of foreground requests. acquired=false is not an error.
func (v *Volume) TryOpen(write bool) (h *Handle, acquired bool, err error) {
	if write && !v.AccountingReady() {
		return nil, false, ErrAccountingNotReady
	}
	if write {
		acquired = v.mu.TryLock()
	} else {
		acquired = v.mu.TryRLock()
	}
	if !acquired {
		return nil, false, nil
	}
	if write && v.checkpointing {
		v.mu.Unlock()
		return nil, false, nil
	}
	h, err = v.openHandleLocked(write)
	if h != nil {
		h.lease.try = true
	}
	return h, true, err
}
func (v *Volume) openHandleLocked(write bool) (*Handle, error) {
	defer func() {
		if write {
			v.mu.Unlock()
		} else {
			v.mu.RUnlock()
		}
	}()
	if err := v.checkHandle(write); err != nil {
		return nil, err
	}
	lease := &handleLease{v: v, write: write}
	h := &Handle{lease: lease}
	h.cleanup = runtime.AddCleanup(h, (*handleLease).release, lease)
	return h, nil
}

// OpenGuarded propagates an already acquired shared-pool guard. Keyed methods
// verify coverage instead of recursively acquiring it; the caller owns Close.
func (v *Volume) OpenGuarded(write bool, guard *stripelock.Guard) (*Handle, error) {
	if guard == nil {
		return nil, ErrPrecondition
	}
	h, err := v.Open(write)
	if err != nil {
		return nil, err
	}
	h.lease.guard = guard
	return h, nil
}

// TryOpenGuarded is nonblocking metadata admission with caller-owned stripes.
func (v *Volume) TryOpenGuarded(write bool, guard *stripelock.Guard) (*Handle, bool, error) {
	if guard == nil {
		return nil, false, ErrPrecondition
	}
	h, acquired, err := v.TryOpen(write)
	if h != nil {
		h.lease.guard = guard
	}
	return h, acquired, err
}

// TryOpenBufferedGuarded admits accepted writes without waiting under a caller lock.
func (v *Volume) TryOpenBufferedGuarded(guard *stripelock.Guard) (*Handle, bool, error) {
	if guard == nil {
		return nil, false, ErrPrecondition
	}
	h, acquired, err := v.TryOpenBuffered()
	if h != nil {
		h.lease.guard = guard
	}
	return h, acquired, err
}

func (l *handleLease) release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	l.closed = true
	l.v = nil
}

// Close joins a running handle operation, cancels cleanup, and drops the
// operation capability. It is idempotent, including for nil/zero-value handles.
func (h *Handle) Close() error {
	defer runtime.KeepAlive(h)
	if h != nil && h.lease != nil {
		h.cleanup.Stop()
		h.lease.release()
	}
	return nil
}

func withHandle[T any](h *Handle, write bool, f func(*Volume) (T, error)) (T, error) {
	return withHandleMode(h, write, false, f)
}

func withHandleMode[T any](h *Handle, write, buffered bool, f func(*Volume) (T, error)) (T, error) {
	return withHandleGuardMode(h, write, buffered, nil, f)
}
func withHandleGuardMode[T any](h *Handle, write, buffered bool, guard *stripelock.Guard, f func(*Volume) (T, error)) (T, error) {
	// Keep the cleanup target alive through all I/O, including callback panics.
	defer runtime.KeepAlive(h)
	var zero T
	if h == nil || h.lease == nil {
		return zero, ErrClosed
	}
	l := h.lease
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return zero, ErrClosed
	}
	if write && !l.write {
		return zero, ErrReadOnly
	}
	v := l.v
	if write {
		if l.try {
			if !v.mu.TryLock() {
				return zero, &AdmissionBusyError{volume: v}
			}
		} else {
			v.mu.Lock()
		}
		defer v.mu.Unlock()
		for v.maintenance != 0 || v.preparing {
			if l.try {
				return zero, &AdmissionBusyError{volume: v}
			}
			v.prepareCond.Wait()
		}
	} else {
		if l.try {
			if !v.mu.TryRLock() {
				return zero, &AdmissionBusyError{volume: v}
			}
		} else {
			v.mu.RLock()
		}
		defer v.mu.RUnlock()
	}
	if write {
		if guard == nil {
			guard = l.guard
		}
		v.operationGuard = guard
		defer func() { v.operationGuard = nil }()
	}
	var err error
	if write && buffered {
		err = l.v.checkBuffered()
	} else {
		err = l.v.check(write)
	}
	if err != nil {
		if write && err == ErrBusy {
			err = &AdmissionBusyError{volume: v}
		}
		return zero, err
	}
	if write && !buffered {
		// Generic metadata builders start from a stable allocator image.
		// Briefly apply backpressure while draining the preceding overlay;
		// subsequent ordinary published writes may pipeline at their fence.
		err := l.v.drainMaintenance()
		if err != nil {
			return zero, err
		}
	}
	if write {
		done := v.scopedMetadata()
		defer done()
		return f(v)
	}
	return f(v)
}

// Stat returns the current metadata. PinRead supplies cross-operation consistency.
func (h *Handle) Stat(k Key) (Info, error) {
	var info Info
	err := withPinnedHandle(h, k, 0, 0, Options{}, func(pin *PinnedRead) error { info = pin.Info(); return nil })
	return info, err
}

// RecordInfo includes retained tombstones. The server uses it to keep routing
// retries/recreation to the same physical owner instead of treating a deleted
// object as a never-seen key. Client-facing Stat continues to hide tombstones.
func (h *Handle) RecordInfo(k Key) (Info, error) {
	return withPublishedObjectHandle(h, k, func(_ *Volume, o *object) (Info, error) { return o.Info, nil })
}

// AllocatedPhysical reports this object's actual payload, descriptor, extension
// lists and checksum allocations. Shared B-tree pages and retry receipts are
// accounted separately; logical sparse gaps consume no payload allocation.
func (h *Handle) AllocatedPhysical(k Key) (uint64, error) {
	return withPublishedObjectHandle(h, k, func(_ *Volume, o *object) (uint64, error) {
		total := o.Size
		for _, a := range objectAllocations(o) {
			total += a.n
		}
		return total, nil
	})
}

// CopyTo streams a pinned range, clipping at EOF, without a volume metadata
// lock during the consumer call. It never closes the handle or requests Sync.
func (h *Handle) CopyTo(k Key, offset, length uint64, dst io.Writer) (uint64, error) {
	var n int64
	err := withPinnedHandle(h, k, offset, length, Options{}, func(pin *PinnedRead) error { var err error; n, err = pin.WriteTo(dst); return err })
	return uint64(n), err
}
func (h *Handle) ReadAt(k Key, dst []byte, offset uint64) (int, error) {
	var n int
	err := withPinnedHandle(h, k, offset, uint64(len(dst)), Options{}, func(pin *PinnedRead) error { var err error; n, err = pin.ReadAt(dst, 0); return err })
	if errors.Is(err, ErrRange) {
		return 0, io.EOF
	}
	return n, err
}

func (h *Handle) mutate(op uint8, k Key, offset, length uint64, src io.Reader, expected []byte, opts Options) (Result, error) {
	guard, owned, err := h.keyGuard(k, true, opts.RequestID)
	if err != nil {
		return Result{}, err
	}
	if owned {
		defer guard.Close()
	}
	v, err := h.operationVolume(true)
	if err != nil {
		return Result{}, err
	}
	var received []byte
	knownReplay := false
	if opts.RequestID != (ID{}) {
		v.mu.RLock()
		_, knownReplay, err = v.loadDedupe(opts.RequestID)
		if err == nil && !knownReplay {
			_, knownReplay, err = v.loadReplica(opts.RequestID)
		}
		v.mu.RUnlock()
		if err != nil {
			return Result{}, err
		}
	}
	if knownReplay && opts.reservation == nil && op != opTrunc && op != opDelete {
		digest := fingerprint(op, k, offset, length, opts, expected)
		scratch, err := v.reserveControl(min(length, uint64(64<<10)))
		if err != nil {
			return Result{}, err
		}
		if scratch != nil {
			defer scratch.Release()
		}
		if length > 0 {
			if src == nil {
				return Result{}, ErrRange
			}
			n, err := io.CopyBuffer(digest, &io.LimitedReader{R: src, N: int64(length)}, make([]byte, min(length, uint64(64<<10))))
			if err != nil {
				return Result{}, err
			}
			if uint64(n) != length {
				return Result{}, io.ErrUnexpectedEOF
			}
		}
		opts.inputHash = digest
	}
	if op == opCAS && opts.WholeObject && !opts.CreateOnly && !knownReplay && opts.reservation == nil {
		pin, e := v.PinReadChecked(k, 0, 0, opts, guard)
		if errors.Is(e, ErrNotFound) {
			return Result{}, ErrPrecondition
		}
		if e != nil {
			return Result{}, e
		}
		equal := false
		if pin.Info().Length == uint64(len(expected)) {
			equal, e = pin.shadow.compareObject(pin.object, 0, expected)
		}
		pin.Close()
		if e != nil {
			return Result{}, e
		}
		if !equal {
			return Result{}, ErrPrecondition
		}
	}
	if !knownReplay && opts.reservation == nil && op != opTrunc && op != opDelete && length > 0 {
		if src == nil {
			return Result{}, ErrRange
		}
		// Bounded in-place updates retain arena/checksum layout. Receive before
		// metadata admission; a slow source must never exclude another object's I/O.
		packed := op == opPut || (op == opCAS && opts.WholeObject)
		if length <= BlockSize && !packed {
			var credit *memorybudget.Credit
			if pool := v.memoryBudget.Load(); pool != nil {
				var ok bool
				credit, ok = pool.TryReserve(nil, length)
				if !ok {
					return Result{}, ErrWritebackPressure
				}
				defer credit.Release()
			}
			data := make([]byte, length)
			if owned {
				guard.Close()
			}
			_, readErr := io.ReadFull(src, data)
			if owned {
				guard, _, err = h.keyGuard(k, true, opts.RequestID)
				if err != nil {
					return Result{}, err
				}
				defer guard.Close()
			}
			if readErr != nil {
				return Result{}, readErr
			}
			src = bytes.NewReader(data)
			received = data
		} else {
			r, e := v.BeginPayload(k, PayloadOperation(op), offset, length, opts, expected, guard)
			if e != nil {
				return Result{}, e
			}
			defer r.Abort()
			if owned {
				guard.Close()
			}
			e = r.WriteFrom(src)
			if e == nil {
				e = r.Seal()
			}
			if owned {
				guard, _, err = h.keyGuard(k, true, opts.RequestID)
				if err != nil {
					return Result{}, err
				}
				defer guard.Close()
			}
			if e != nil {
				return Result{}, e
			}
			opts = opts.WithPayloadReservation(r)
		}
	}

	if opts.reservation != nil && !knownReplay && (opts.reservation.inputMemory != nil || op != opPut && !(op == opCAS && opts.WholeObject)) && length > 0 && length <= BlockSize {
		credit, e := v.reserveControl(length)
		if e != nil {
			return Result{}, e
		}
		if credit != nil {
			defer credit.Release()
		}
		received = make([]byte, length)
		if _, e = opts.reservation.ReadAt(received, 0); e != nil {
			return Result{}, e
		}
	}
	defer func() {
		if opts.reservation != nil {
			opts.reservation.mu.Lock()
			opts.reservation.clearPreparedTail()
			opts.reservation.mu.Unlock()
		}
	}()
	var mask stripelock.Set
	mask.Add(stripelock.Object(k.Bucket, k.Object), true)
	if opts.RequestID != (ID{}) {
		mask.Add(stripelock.Identity(opts.RequestID[:]), true)
	}
	for {
		var result Result
		var attemptErr error
		var conditionPin *PinnedRead
		if !knownReplay {
			conditionPin, opts.conditionProof, attemptErr = v.proveConditions(k, op, offset, expected, opts, guard)
			if conditionPin != nil {
				defer conditionPin.Close()
			}
		}
		if attemptErr == nil && op == opTrunc && !knownReplay {
			opts.patch, attemptErr = v.prepareTrunc(k, length, opts, guard)
			if opts.patch != nil {
				defer opts.patch.close()
			}
		}
		if attemptErr == nil && received != nil && !knownReplay {
			patch, e := v.prepareRawPatch(k, op, offset, received, expected, opts, guard)
			attemptErr = e
			opts.patch = patch
			if patch != nil {
				defer patch.close()
			}
		}
		if attemptErr == nil && received != nil && opts.patch == nil && (op == opPutRange || op == opCAS || op == opAppend || opts.reservation != nil && opts.reservation.inputMemory != nil) {
			var private *PayloadReservation
			if opts.reservation == nil || !opts.reservation.absoluteSpans {
				private, attemptErr = v.prepareCompressedRange(k, op, offset, received, expected, opts, guard)
			}
			if attemptErr == nil && private == nil && (opts.reservation == nil || opts.reservation.inputMemory != nil) {
				stageOpts := opts
				stageOpts.forcePayloadAllocation = true
				private, attemptErr = v.BeginPayload(k, PayloadOperation(op), offset, length, stageOpts, expected, guard)
				if attemptErr == nil {
					attemptErr = private.WriteFrom(bytes.NewReader(received))
					if attemptErr == nil {
						attemptErr = private.Seal()
					}
				}
			}
			if private != nil {
				defer private.Abort()
			}
			if attemptErr == nil && private != nil {
				opts = opts.WithPayloadReservation(private)
			}
		}
		if attemptErr == nil && opts.reservation != nil && opts.patch == nil {
			attemptErr = opts.reservation.prepareTail(guard)
		}
		if attemptErr == nil {
			buffered := opts.prepare == nil && opts.Accepted
			result, attemptErr = withHandleGuardMode(h, true, buffered, guard, func(v *Volume) (Result, error) {
				return v.mutateWithRetryLocked(op, k, offset, length, src, expected, opts)
			})
		}
		if conditionPin != nil {
			conditionPin.Close()
		}
		opts.conditionProof = nil
		var required *StripeRequirementsError
		var published *PublicationError
		if !owned || !errors.As(attemptErr, &required) || errors.As(attemptErr, &published) {
			return result, attemptErr
		}
		if opts.patch != nil {
			opts.patch.close()
			opts.patch = nil
		}
		if opts.reservation != nil {
			opts.reservation.mu.Lock()
			opts.reservation.clearPreparedTail()
			opts.reservation.mu.Unlock()
		}
		guard.Close()
		for _, index := range required.Writes {
			mask.Add(index, true)
		}
		guard = stripelock.Acquire(mask)
		defer guard.Close()
		if received != nil {
			src = bytes.NewReader(received)
		}
	}
}

func (h *Handle) Put(k Key, data []byte, opts Options) (Info, error) {
	return h.PutReader(k, bytes.NewReader(data), uint64(len(data)), opts)
}

func (h *Handle) PutReader(k Key, src io.Reader, length uint64, opts Options) (Info, error) {
	r, e := h.mutate(opPut, k, 0, length, src, nil, opts)
	return r.Info, e
}

func (h *Handle) PutRange(k Key, offset uint64, data []byte, opts Options) (Info, error) {
	return h.PutRangeReader(k, offset, bytes.NewReader(data), uint64(len(data)), opts)
}

func (h *Handle) PutRangeReader(k Key, offset uint64, src io.Reader, length uint64, opts Options) (Info, error) {
	r, e := h.mutate(opPutRange, k, offset, length, src, nil, opts)
	return r.Info, e
}

func (h *Handle) Append(k Key, data []byte, opts Options) (Result, error) {
	return h.AppendReader(k, bytes.NewReader(data), uint64(len(data)), opts)
}

func (h *Handle) AppendReader(k Key, src io.Reader, length uint64, opts Options) (Result, error) {
	return h.mutate(opAppend, k, 0, length, src, nil, opts)
}

func (h *Handle) Trunc(k Key, length uint64, opts Options) (Info, error) {
	r, e := h.mutate(opTrunc, k, 0, length, nil, nil, opts)
	return r.Info, e
}

func (h *Handle) Delete(k Key, opts Options) error {
	_, e := h.mutate(opDelete, k, 0, 0, nil, nil, opts)
	return e
}

// Check tests the current application predicate. To check and stream the same
// immutable cut use Volume.PinReadChecked instead of a separate CopyTo.
func (h *Handle) Check(k Key, opts Options) error {
	return withPinnedHandle(h, k, 0, 0, opts, func(*PinnedRead) error { return nil })
}

// CAS compares bytes under the volume write lock. Range comparisons treat bytes
// beyond EOF (including a missing object) as zero; success grows like PutRange.
// WholeObject also compares
// the complete old length before replacing the object; CreateOnly requires absence.
func (h *Handle) CAS(k Key, offset uint64, expected, replacement []byte, opts Options) (Info, error) {
	return h.CASReader(k, offset, expected, bytes.NewReader(replacement), uint64(len(replacement)), opts)
}

// CASReader consumes exactly length replacement bytes under this handle's write
// lock. The reader is borrowed only for this call. Comparison, source validation
// and publication remain atomic: a short/failing source publishes no partial
// replacement. Additional source bytes belong to the caller and are not read.
func (h *Handle) CASReader(k Key, offset uint64, expected []byte, replacement io.Reader, length uint64, opts Options) (Info, error) {
	if err := validateCAS(offset, expected, length, opts); err != nil {
		return Info{}, err
	}
	r, err := h.mutate(opCAS, k, offset, length, replacement, expected, opts)
	return r.Info, err
}

func (h *Handle) do(write bool, f func(*Volume) error) error {
	_, e := withHandle(h, write, func(v *Volume) (struct{}, error) {
		if write {
			if err := v.flushDeferred(); err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, f(v)
	})
	return e
}

// Get is a convenience for small objects. Large objects use CopyTo/ReadAt; the
// buffer limit does not limit logical object size or sparse offsets.
func (h *Handle) Get(k Key) ([]byte, Info, error) { return h.GetRange(k, 0, ^uint64(0)) }

// GetRange returns at most MaxBufferedRead bytes, clipping at EOF.
func (h *Handle) GetRange(k Key, offset, length uint64) ([]byte, Info, error) {
	var data []byte
	var info Info
	err := withPinnedHandle(h, k, offset, length, Options{}, func(pin *PinnedRead) error {
		info = pin.Info()
		if pin.Length() > MaxBufferedRead {
			return ErrRange
		}
		var out bytes.Buffer
		_, err := pin.WriteTo(&out)
		data = out.Bytes()
		return err
	})
	return data, info, err
}

// Extents returns logical data and sparse intervals, without backend offsets.
func (h *Handle) Extents(k Key) ([]Extent, error) {
	var out []Extent
	err := withPinnedHandle(h, k, 0, 0, Options{}, func(pin *PinnedRead) error { out = pin.Extents(); return nil })
	return out, err
}

// Scan visits live records in [start,end), with zero end denoting the end of
// hash space. Consumer calls run outside metadata locks. For a cross-object
// point-in-time export, quiesce writers or scan an immutable COW bucket.
func (h *Handle) Scan(bucket ID, start, end ObjectID, fn func(Key, Info) error) error {
	if fn == nil {
		return ErrRange
	}
	var after *ObjectID
	for {
		rows, err := h.ScanBucketRange(bucket, start, end, end == (ObjectID{}), after, 128)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		for _, row := range rows {
			if !row.Info.Deleted {
				if err = fn(row.Key, row.Info); err != nil {
					return err
				}
			}
		}
		cursor := rows[len(rows)-1].Key.Object
		after = &cursor
	}
}

// OperationStatus returns a retained successful result. Absence is not proof
// that an operation never ran.
func (h *Handle) OperationStatus(id ID) (Result, bool, error) {
	type status struct {
		result Result
		found  bool
	}
	r, e := withReadResolver(h, func(v *Volume) (status, error) {
		result, found, e := v.operationStatusLocked(id)
		return status{result, found}, e
	})
	return r.result, r.found, e
}

func (h *Handle) ForgetRequest(id ID) error {
	_, err := withIdentitySetHandle(h, nil, []ID{id}, false, func(v *Volume) (struct{}, error) { return struct{}{}, v.forgetRequestLocked(id) })
	return err
}

// ForgetRequests atomically removes at most 4096 settled retry records in one
// durable commit. Active replica transactions remain protected.
func (h *Handle) ForgetRequests(ids []ID) error {
	if len(ids) > 4096 {
		return ErrRange
	}
	_, err := withIdentitySetHandle(h, nil, ids, false, func(v *Volume) (struct{}, error) { return struct{}{}, v.forgetRequestsLocked(ids) })
	return err
}

// Recompress changes physical encoding, preserving object bytes and retries.
func (h *Handle) Recompress(k Key, codec Compression) error {
	return h.RecompressWithOptions(k, codec, Options{})
}

// RecompressWithOptions permits a trusted handoff to consume its own physical
// import allowance. Logical contents and original retry results stay unchanged;
// failed encodings leave the previous canonical object readable. Only reserve
// fields are accepted; logical mutation/precondition options return ErrRange.
func (h *Handle) RecompressWithOptions(k Key, codec Compression, opts Options) error {
	if !codec.valid() || opts.RequestID != (ID{}) || opts.Compression != nil || opts.ExpectedLength != nil || opts.Compare != nil || opts.CreateOnly || opts.WholeObject {
		return ErrRange
	}
	v, err := h.operationVolume(true)
	if err != nil {
		return err
	}
	_, err = runGuardedAction(h, k, ID{}, func(guard *stripelock.Guard) (struct{}, error) {
		h.lease.mu.Lock()
		defer h.lease.mu.Unlock()
		if h.lease.closed {
			return struct{}{}, ErrClosed
		}
		pin, err := v.PinRead(k, 0, ^uint64(0), guard)
		if err != nil {
			return struct{}{}, err
		}
		defer pin.Close()
		info := pin.Info()
		info.Compression = codec
		opts.Compression = &codec
		source := func(yield func(uint64, io.Reader, uint64) error) error {
			for _, extent := range pin.Extents() {
				if extent.Zero {
					continue
				}
				if err := yield(extent.Offset, io.NewSectionReader(pin, int64(extent.Offset), int64(extent.Length)), extent.Length); err != nil {
					return err
				}
			}
			return nil
		}
		local, err := v.OpenGuarded(true, guard)
		if err != nil {
			return struct{}{}, err
		}
		defer local.Close()
		return struct{}{}, local.restoreWithImport(k, info, source, opts)
	})
	return err
}

func (h *Handle) doAcceptedOptions(opts Options, run func(*Volume) error) error {
	_, err := withHandleMode(h, true, opts.Accepted, func(v *Volume) (struct{}, error) {
		if opts.Accepted {
			return struct{}{}, v.acceptedBuild(func() error { return run(v) })
		}
		return struct{}{}, run(v)
	})
	return err
}

// Restore installs trusted bytes and tombstones under the volume write lock.
// The server must fence source/destination ownership before calling. Byte/length
// predicates can guard installation; a retry ID makes repeats idempotent.
// Neither source nor its callbacks may reenter the handle or destination volume.
func (h *Handle) Restore(k Key, info Info, source ExtentSource, opts Options) error {
	return h.restoreWithImport(k, info, source, opts)
}

// RestoreSeekable imports an immutable, replayable snapshot without another
// temporary payload copy. Every reader yielded by source must implement io.Seeker
// and remain open and unchanged until this call returns. Readers must be distinct
// for extents with independent cursors. Untrusted streams should use Restore.
func (h *Handle) RestoreSeekable(k Key, info Info, source ExtentSource, opts Options) error {
	return h.restoreWithImport(k, info, source, opts)
}

// Repair replaces damaged physical data using a trusted replica of the current
// logical contents. It preserves retained retry history.
func (h *Handle) Repair(k Key, info Info, source ExtentSource, opts Options) error {
	return h.Restore(k, info, source, opts)
}

// ScanRequests streams metadata copies in RequestID order using bounded pages.
// Consumer callbacks may reenter the handle; no whole-scan snapshot is implied.
func (h *Handle) ScanRequests(fn func(RequestRecord) error) error {
	if fn == nil {
		return ErrRange
	}
	var after *ID
	for {
		rows, err := h.ScanRequestRecords(after, 128)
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
		cursor := rows[len(rows)-1].ID
		after = &cursor
	}
}

// RestoreRequest imports original retry state before activating target ownership.
func (h *Handle) RestoreRequest(x RequestRecord) error {
	return h.RestoreRequestWithOptions(x, Options{})
}

// RestoreRequestWithOptions lets a trusted migration consume space reserved
// for its own import. It does not change the original retry fingerprint/result.
func (h *Handle) RestoreRequestWithOptions(x RequestRecord, opts Options) error {
	_, err := withIdentitySetHandle(h, []Key{x.Key}, []ID{x.ID}, opts.Accepted, func(v *Volume) (struct{}, error) {
		run := func() error { return v.restoreRequestLocked(x, opts) }
		if opts.Accepted {
			return struct{}{}, v.acceptedBuild(run)
		}
		return struct{}{}, run()
	})
	return err
}

// SyncThrough flushes the current object locally. It requires a write
// handle because a failed flush fences the volume. Replicated barriers are the
// server's responsibility.
func (h *Handle) SyncThrough(k Key) error {
	return h.do(true, func(v *Volume) error { return v.syncThroughLocked(k) })
}

// ObjectRecord is logical migration metadata, including retained tombstones.
type ObjectRecord struct {
	Key  Key
	Info Info
}

// ScanObjects returns at most limit records strictly after the optional cursor,
// ordered by (bucket, object). Unlike client-facing Scan, it includes tombstones
// and all buckets. It supports bounded-memory local evacuation/recovery. It does
// not grant placement authority. limit must be 1..4096; an empty page ends a scan.
func (h *Handle) ScanObjects(after *Key, limit int) ([]ObjectRecord, error) {
	return withReadResolver(h, func(v *Volume) ([]ObjectRecord, error) {
		if limit < 1 || limit > 4096 {
			return nil, ErrRange
		}
		out := make([]ObjectRecord, 0, limit)
		stop := errors.New("scan page complete")
		var cursor indexKey
		if after != nil {
			cursor = objectKey(*after)
		}
		upper := indexKey{1}
		e := v.walkIndexBounds(cursor, upper, func(x indexEntry) error {
			if x.Key[0] != 0 || (after != nil && !lessKey(cursor, x.Key)) {
				return nil
			}
			k := x.Key.object()
			o, e := v.loadIndexedObject(k, x.Value)
			if e != nil {
				return e
			}
			out = append(out, ObjectRecord{Key: k, Info: o.Info})
			if len(out) == limit {
				return stop
			}
			return nil
		})
		if e == stop {
			e = nil
		}
		return out, e
	})
}

// Generation returns the current published local cut, including accepted writes
// not yet durable. It does not retain the cut from Open or request a checkpoint.
// A receipt after publication must not fail merely because another operation
// currently owns metadata admission: callers could otherwise replay a mutation
// that already succeeded. The immutable published view supplies this scalar
// without taking the volume mutex or acquiring any object stripes.
func (h *Handle) Generation() (uint64, error) {
	defer runtime.KeepAlive(h)
	if h == nil || h.lease == nil {
		return 0, ErrClosed
	}
	lease := h.lease
	lease.mu.Lock()
	defer lease.mu.Unlock()
	if lease.closed {
		return 0, ErrClosed
	}
	state, err := lease.v.acquirePublishedRead()
	if err != nil {
		return 0, err
	}
	defer state.release()
	if err := state.view.check(false); err != nil {
		return 0, err
	}
	return state.view.sb.Generation, nil
}
