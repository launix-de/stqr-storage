// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"hash"
	"io"
	"sort"
	"sync"
)

// PayloadOperation selects the existing object operation; it adds no protocol
// opcode, content revision, or alternate object ID.
type PayloadOperation uint8

const (
	PayloadPut      PayloadOperation = PayloadOperation(opPut)
	PayloadPutRange PayloadOperation = PayloadOperation(opPutRange)
	PayloadAppend   PayloadOperation = PayloadOperation(opAppend)
	PayloadCAS      PayloadOperation = PayloadOperation(opCAS)
)

// PayloadReservation owns disjoint final physical bytes before publication.
// WriteAt/ReadAt offsets address the incoming payload, not the destination object.
// Seal validates coverage and encodes/checksums off the metadata lock. Publish
// rebases descriptors/index/receipts on the latest root. Abort never Syncs.
// No operation guard or volume lock is retained while this owner is idle.
type PayloadReservation struct {
	head                                             []byte
	headBase                                         uint64
	preparedHead                                     []byte
	preparedTail                                     []byte
	preparedTailGuard                                *stripelock.Guard
	preparedTailCredit                               *memorybudget.Credit
	importOwner                                      *ImportReservation
	bodyMode, bodySealed, prefixBound                bool
	bodyLength, prefixLimit, bodyStart, payloadStart uint64
	bodySpans                                        []dataSpan
	bodyChecksum                                     allocation
	composition                                      *PinnedRead

	knownReplay bool

	scratch  []byte
	tail     []byte
	tailBase uint64

	nativeLease *nativeReserveLease

	checksumRegion allocation

	budget            *memorybudget.Pool
	credits           []*memorybudget.Credit
	coverageCredit    *memorybudget.Credit
	compositionCredit *memorybudget.Credit

	inputMemory                                                []byte
	absoluteSpans                                              bool
	replaceStart, replaceEnd, inputLogicalOffset, outputLength uint64
	arenaCapacity                                              uint64
	codec                                                      Compression
	limit                                                      uint64
	failed                                                     error

	mu                        sync.Mutex
	v                         *Volume
	key                       Key
	op                        PayloadOperation
	offset, length            uint64
	opts                      Options
	expected                  []byte
	token                     uint64
	readToken                 uint64
	region                    allocation
	written                   []allocation
	spans                     []dataSpan
	hash                      hash.Hash
	sealed, closed, published bool
	readEpoch                 uint64
	priorReadsWaited          bool
	uses                      int
	prefix                    []byte
}

func (v *Volume) BeginPayload(k Key, op PayloadOperation, offset, length uint64, opts Options, expected []byte, guard *stripelock.Guard) (*PayloadReservation, error) {
	if op != PayloadPut && op != PayloadPutRange && op != PayloadAppend && op != PayloadCAS {
		return nil, ErrRange
	}

	if op == PayloadCAS && !opts.WholeObject && uint64(len(expected)) != length {
		return nil, ErrRange
	}
	if length > uint64(^uint64(0)>>1) {
		return nil, ErrRange
	}
	index := stripelock.Object(k.Bucket, k.Object)
	if guard != nil && !guard.Covers(index, true) {
		return nil, ErrPrecondition
	}
	var own *stripelock.Guard
	if guard == nil {
		own = stripelock.Lock(index)
		defer own.Close()
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if opts.nativeImport {
		if err := v.check(false); err != nil {
			return nil, err
		}
		if v.state == Draining {
			return nil, ErrDraining
		}
	} else if err := v.checkBuffered(); err != nil {
		return nil, err
	}
	if (v.preparing || v.maintenance != 0) && !opts.nativeImport {
		return nil, ErrBusy
	}
	doneMetadata := v.scopedMetadata()
	defer doneMetadata()
	old, err := v.loadObject(k)
	if errors.Is(err, ErrNotFound) {
		old = nil
	} else if err != nil {
		return nil, err
	}
	knownReplay := false
	if opts.RequestID != (ID{}) {
		_, found, e := v.loadDedupe(opts.RequestID)
		if e != nil {
			return nil, e
		}
		knownReplay = found
		if !found {
			_, found, e = v.loadReplica(opts.RequestID)
			if e != nil {
				return nil, e
			}
			knownReplay = found
		}
	}
	if !knownReplay && !opts.DeferPayloadPreconditions {
		scalar := opts
		scalar.Compare = nil
		if err = v.precondition(old, scalar); err != nil {
			return nil, err
		}
		if opts.Compare != nil {
			held := guard
			if held == nil {
				held = own
			}
			// Conditions may read/decode payload. The object stripe retains
			// authority while unrelated metadata operations remain free.
			ownedMetadata := v.metadataLease
			v.metadataLease = nil
			v.mu.Unlock()
			pin, compareErr := v.PinReadChecked(k, 0, 0, opts, held)
			v.mu.Lock()
			v.metadataLease = ownedMetadata
			if compareErr == ErrNotFound {
				compareErr = ErrPrecondition
			}
			if pin != nil {
				if compareErr == nil && !pin.Valid() {
					compareErr = ErrBusy
				}
				pin.Close()
			}
			if compareErr != nil {
				return nil, compareErr
			}
			if err = v.checkBuffered(); err != nil {
				return nil, err
			}
		}
	}

	opts.Compare = append([]byte(nil), opts.Compare...)
	if opts.ExpectedLength != nil {
		n := *opts.ExpectedLength
		opts.ExpectedLength = &n
	}
	if opts.Compression != nil {
		codec := *opts.Compression
		if !codec.valid() {
			return nil, ErrRange
		}
		opts.Compression = &codec
	}
	codec := Raw
	if old != nil && !old.Info.Deleted {
		codec = old.Info.Compression
	}
	if opts.Compression != nil {
		codec = *opts.Compression
	}
	if op == PayloadAppend {
		codec = Raw
	} // append arenas retain raw growable tails
	pool := v.memoryBudget.Load()
	var credit *memorybudget.Credit
	if pool != nil {
		cost := uint64(2048+len(opts.Compare)+len(expected)) + ((length+BlockSize-1)/BlockSize)*384
		var ok bool
		credit, ok = reserveRetained(pool, cost)
		if !ok {
			return nil, ErrWritebackPressure
		}
	}
	success := false
	defer func() {
		if !success && credit != nil {
			credit.Release()
		}
	}()
	r := &PayloadReservation{knownReplay: knownReplay, budget: pool, credits: []*memorybudget.Credit{credit}, prefix: fingerprintCurrent(uint8(op), k, offset, length, opts, expected).Sum(nil), codec: codec, limit: v.limit, v: v, key: k, op: op, offset: offset, length: length, opts: opts, expected: append([]byte(nil), expected...)}
	if length == 0 {
		r.token = v.payloads.add(nil)
		success = true
		return r, nil
	}
	arenaAvailable := false
	if op == PayloadAppend && old != nil && !old.Info.Deleted && len(old.Spans) > 0 {
		tail := old.Spans[len(old.Spans)-1]
		arenaAvailable = !tail.Direct && tail.Codec == Raw && tail.Skip == 0 && tail.Stored == tail.Length && tail.Offset+tail.Length == old.Info.Length && length <= tail.Capacity-tail.Stored && tail.Stored+length <= BlockSize
	}
	if !opts.forcePayloadAllocation && length <= BlockSize && (knownReplay || arenaAvailable) {
		{
			if pool != nil {
				c, ok := reserveRetained(pool, length)
				if !ok {
					return nil, ErrWritebackPressure
				}
				r.credits = append(r.credits, c)
			}
			// A settled replay needs only fingerprint validation; an existing
			// append arena already owns its capacity. Receive a bounded private
			// input, then revalidate/rebase under the publication guard. If the
			// record/arena changed, the mutator first materializes final bytes.
			r.inputMemory = make([]byte, length)
			r.token = v.payloads.add(nil)
			success = true
			return r, nil
		}
	}
	capacity := length
	if op == PayloadAppend {
		capacity = max(uint64(PageSize), align(length))
		if old != nil && !old.Info.Deleted && len(old.Spans) > 0 {
			capacity = max(capacity, min(old.Spans[len(old.Spans)-1].Capacity*2, uint64(BlockSize)))
		}
		r.arenaCapacity = capacity
	}
	if codec == Raw && length > BlockSize {
		count := (length + BlockSize - 1) / BlockSize
		if count > (^uint64(0)-capacity)/4 {
			return nil, ErrRange
		}
		capacity += count * 4
	}
	if capacity > ^uint64(0)-(PageSize-1) {
		return nil, ErrRange
	}
	// The final partial page is held as a private image until publication.
	// Claim byte-exact capacity so reclaimed packed tails remain usable.
	t := v.transaction()
	defer t.close()
	minimum := uint64(dataStart)
	alignment := uint64(PageSize)
	packed := false
	if capacity < PageSize && !opts.alignedPayload {
		alignment = 1
		packed = true
	}
	t.avoidPendingPhysical = !packed
	for {
		_, _, off, err := t.findSpace(capacity, alignment, packed, minimum)
		if err == ErrFull && packed {
			_, _, off, err = t.findSpace(capacity, alignment, false, minimum)
		}
		if err != nil {
			return nil, err
		}
		if v.deferred != nil {
			free, err := v.deferred.baselineFree(v, off, capacity)
			if err != nil {
				return nil, err
			}
			if !free {
				// Skip the whole retired baseline extent. Retrying each page
				// would walk the free tree again for every candidate.
				span, found, err := treeNeighbor(func(p uint64) (treeNode, error) {
					return v.deferred.baselineNode(v, p)
				}, v.deferred.baseFreeRoot, spaceKey(off), true)
				if err != nil {
					return nil, err
				}
				if !found {
					return nil, ErrFull
				}
				minimum = keyOffset(span.key)
				if minimum <= off {
					minimum = off + capacity
				}
				continue
			}
		}
		lease, err := v.claimPayloadCapacity(k, capacity, opts)
		if err != nil {
			return nil, err
		}
		r.nativeLease = lease
		r.region = allocation{off, capacity, false}
		end := off + capacity
		if end%PageSize != 0 {
			r.tailBase = end / PageSize * PageSize
		}
		if off%PageSize != 0 {
			first := off / PageSize * PageSize
			if end <= first+PageSize {
				r.tailBase = first
			} else {
				r.headBase = first
			}
		}
		r.token = v.payloads.add([]allocation{r.region})
		if published := v.publishedRead.Load(); published != nil {
			r.readEpoch = published.epoch
		}
		success = true
		return r, nil
	}
}
func (r *PayloadReservation) WriteAt(data []byte, offset int64) (int, error) {
	if r == nil {
		return 0, ErrClosed
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, ErrClosed
	}
	if r.sealed {
		return 0, ErrPrecondition
	}
	if offset < 0 || uint64(offset) > r.length || uint64(len(data)) > r.length-uint64(offset) {
		return 0, ErrRange
	}
	if len(data) == 0 {
		return 0, nil
	}
	if covered(r.written, uint64(offset), uint64(len(data))) {
		var writeErr error
		if r.inputMemory != nil {
			copy(r.inputMemory[offset:], data)
		} else {
			writeErr = r.writePhysical(data, r.rawStart()+uint64(offset))
		}
		if err := writeErr; err != nil {
			return 0, err
		}
		return len(data), nil
	}
	var credit *memorybudget.Credit
	if r.budget != nil {
		var ok bool
		credit, ok = reserveRetained(r.budget, uint64(len(r.written)+1)*24)
		if !ok {
			return 0, ErrWritebackPressure
		}
	}
	var writeErr error
	if r.inputMemory != nil {
		copy(r.inputMemory[offset:], data)
	} else {
		writeErr = r.writePhysical(data, r.rawStart()+uint64(offset))
	}
	if err := writeErr; err != nil {
		if credit != nil {
			credit.Release()
		}
		return 0, err
	}
	next := make([]allocation, len(r.written)+1)
	copy(next, r.written)
	next[len(r.written)] = allocation{uint64(offset), uint64(len(data)), false}
	sort.Slice(next, func(i, j int) bool { return next[i].off < next[j].off })
	used := 0
	for _, entry := range next {
		if used > 0 && entry.off <= next[used-1].off+next[used-1].n {
			last := &next[used-1]
			last.n = max(last.off+last.n, entry.off+entry.n) - last.off
		} else {
			next[used] = entry
			used++
		}
	}
	r.written = next[:used]
	if r.coverageCredit != nil {
		r.coverageCredit.Release()
	}
	r.coverageCredit = credit
	return len(data), nil
}
func (r *PayloadReservation) ReadAt(data []byte, offset int64) (int, error) {
	if r == nil {
		return 0, ErrClosed
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.readAtLocked(data, offset)
}
func (r *PayloadReservation) readAtLocked(data []byte, offset int64) (int, error) {
	if r.closed {
		return 0, ErrClosed
	}
	if r.failed != nil {
		return 0, r.failed
	}
	if offset < 0 {
		return 0, ErrRange
	}
	if len(data) == 0 {
		return 0, nil
	}
	if uint64(offset) >= r.length {
		return 0, io.EOF
	}
	n := min(uint64(len(data)), r.length-uint64(offset))
	if r.inputMemory != nil {
		if !r.sealed && !covered(r.written, uint64(offset), n) {
			return 0, ErrPrecondition
		}
		copy(data[:n], r.inputMemory[uint64(offset):uint64(offset)+n])
		if n < uint64(len(data)) {
			return int(n), io.EOF
		}
		return int(n), nil
	}
	err := error(nil)
	if !r.sealed {
		if !covered(r.written, uint64(offset), n) {
			return 0, ErrPrecondition
		}
		err = r.readPhysical(data[:n], r.rawStart()+uint64(offset))
	} else {
		shadow := &Volume{dev: &meteredIO{VolumeIO: reservedReadIO{VolumeIO: r.v.dev, r: r}}, limit: r.limit}
		shadow.memoryBudget.Store(r.budget)
		logicalLength := r.length
		if r.absoluteSpans {
			logicalLength = r.outputLength
		}
		_, err = shadow.readObjectViewAt(&object{Info: Info{Length: logicalLength}, Spans: r.spans}, data[:n], r.inputLogicalOffset+uint64(offset))
	}
	if err != nil {
		return 0, err
	}
	if n < uint64(len(data)) {
		return int(n), io.EOF
	}
	return int(n), nil
}
func covered(ranges []allocation, offset, n uint64) bool {
	if n == 0 {
		return true
	}
	for _, x := range ranges {
		if x.off <= offset && offset-x.off <= x.n && n <= x.n-(offset-x.off) {
			return true
		}
	}
	return false
}

// Seal is idempotent and keeps no stripe or metadata mutex during payload I/O,
// hashing, or compression. Compression compacts within this same final region;
// it never writes a second temporary payload or exposes uninitialized gaps.
func (r *PayloadReservation) Seal() (err error) {
	if r == nil {
		return ErrClosed
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.bodyMode {
		if r.closed {
			return ErrClosed
		}
		if r.failed != nil {
			return r.failed
		}
		if !r.prefixBound {
			return ErrPrecondition
		}
		return nil
	}
	return r.sealLocked()
}
func (r *PayloadReservation) sealLocked() (err error) {
	if r.closed {
		return ErrClosed
	}
	if r.sealed {
		return nil
	}
	if r.failed != nil {
		return r.failed
	}
	if !covered(r.written, 0, r.length) {
		return io.ErrUnexpectedEOF
	}
	if r.inputMemory != nil {
		r.hash = fingerprint(uint8(r.op), r.key, r.offset, r.length, r.opts, r.expected)
		r.hash.Write(r.inputMemory)
		r.sealed = true
		return nil
	}
	codec := r.codec
	defer func() {
		if err != nil {
			r.failed = err
		}
	}()
	h := fingerprint(uint8(r.op), r.key, r.offset, r.length, r.opts, r.expected)
	var scratch *memorybudget.Credit
	if r.budget != nil {
		cost := min(r.length, uint64(BlockSize))
		if codec != Raw {
			cost = cost*4 + (1 << 20)
		}
		var ok bool
		scratch, ok = r.budget.TryReserve(nil, cost)
		if !ok {
			return ErrWritebackPressure
		}
		defer scratch.Release()
	}
	buffer := make([]byte, min(r.length, uint64(BlockSize)))
	stored := uint64(0)
	var spans []dataSpan
	rawChecks := make([]uint32, 0, (r.length+BlockSize-1)/BlockSize)
	for offset := uint64(0); offset < r.length; {
		n := min(uint64(len(buffer)), r.length-offset)
		raw := buffer[:n]
		if err := r.readPhysical(raw, r.rawStart()+offset); err != nil {
			return err
		}
		h.Write(raw)
		encoded := raw
		actual := Raw
		if codec != Raw {
			var err error
			encoded, err = compressBlock(codec, raw)
			if err != nil {
				return err
			}
			if len(encoded) < len(raw) {
				actual = codec
			} else {
				encoded = raw
			}
		}
		// Earlier compacted output cannot overwrite a not-yet-read input chunk.
		if stored != offset || actual != Raw {
			if err := r.writePhysical(encoded, r.rawStart()+stored); err != nil {
				return err
			}
		}
		crc := checksum(raw)
		rawChecks = append(rawChecks, crc)
		s := dataSpan{Offset: offset, Length: n, Location: r.rawStart() + stored, Stored: uint64(len(encoded)), Capacity: uint64(len(encoded)), Codec: actual, CRC: crc, Direct: true, Checksums: n<<32 | uint64(checksum(encoded))}
		spans = append(spans, s)
		stored += uint64(len(encoded))
		offset += n
	}
	if codec == Raw && r.length > 0 {
		span := dataSpan{Length: r.length, Stored: r.length, Capacity: max(r.length, r.arenaCapacity), Location: r.rawStart(), Codec: Raw}
		if len(rawChecks) == 1 {
			span.CRC = rawChecks[0]
		} else {
			table := make([]byte, len(rawChecks)*4)
			for i, crc := range rawChecks {
				diskOrder.PutUint32(table[i*4:], crc)
			}
			off := r.rawStart() + max(r.length, r.arenaCapacity)
			if err = r.writePhysical(table, off); err != nil {
				return err
			}
			span.Checksums = off
			r.checksumRegion = allocation{off, uint64(len(table)), true}
		}
		spans = []dataSpan{span}
	}
	r.hash = h
	r.spans = spans
	r.dropUnusedTail()
	r.sealed = true
	return nil
}

// WithPayloadReservation adopts a sealed reservation through the ordinary
// object API; quota/placement/receipt checks still run at the caller's layer.
// A mismatched volume, key, operation, range, predicate or nonzero request ID
// is rejected. Cooperative clients may elide a completed non-APPEND receipt
// with a zero ID; APPEND always retains its non-idempotent replay identity.
func (o Options) WithPayloadReservation(r *PayloadReservation) Options { o.reservation = r; return o }

// PayloadVolume reveals only the final allocation owner, without changing predicates.
func (o Options) PayloadVolume() *Volume {
	if o.importReservation != nil {
		return o.importReservation.v
	}
	if o.reservation == nil {
		return nil
	}
	return o.reservation.v
}
func (r *PayloadReservation) Volume() *Volume { return r.v }
func (r *PayloadReservation) acquire(v *Volume, op uint8, k Key, offset, length uint64, opts Options, expected []byte) error {
	r.mu.Lock()
	if r.composition != nil && !r.composition.Valid() {
		r.mu.Unlock()
		return ErrPrecondition
	}
	defer r.mu.Unlock()
	if r.closed {
		return ErrClosed
	}
	if r.failed != nil {
		return r.failed
	}
	if r.importOwner != nil {
		return ErrPrecondition
	}
	if !r.sealed || r.bodyMode && !r.prefixBound {
		return ErrPrecondition
	}
	if v != r.v || op != uint8(r.op) || k != r.key || offset != r.offset || length != r.length || (opts.RequestID != r.opts.RequestID && (opts.RequestID != (ID{}) || r.op == PayloadAppend)) || !bytes.Equal(r.prefix, fingerprintCurrent(op, k, offset, length, opts, expected).Sum(nil)) {
		return ErrPrecondition
	}
	r.uses++
	return nil
}
func (r *PayloadReservation) finish(published bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.uses--
	if r.uses == 0 {
		r.clearPreparedTail()
	}
	if published && !r.published {
		// The caller still owns a logical ReaderAt for peer transfer after local
		// adoption. Convert reservation ownership into a payload pin before dropping
		// the unpublished address claim; no bytes can be reused in between.
		var ranges []allocation
		for _, span := range r.spans {
			ranges = append(ranges, allocation{span.Location, span.Stored, false})
		}
		if r.checksumRegion.n > 0 {
			ranges = append(ranges, r.checksumRegion)
		}
		// Partial pages remain owned by r.head/r.tail for replication reads.
		// Pinning their physical future address would make an accepted
		// publication wait on its own ReaderAt during the explicit fence.
		var private []allocation
		if r.head != nil {
			private = append(private, allocation{r.headBase, PageSize, false})
		}
		if r.tail != nil {
			private = append(private, allocation{r.tailBase, PageSize, false})
		}
		private = mergeAllocations(private)
		var physical []allocation
		for _, region := range ranges {
			cursor, end := region.off, region.off+region.n
			for _, page := range private {
				if page.off >= end || page.off+page.n <= cursor {
					continue
				}
				if page.off > cursor {
					physical = append(physical, allocation{cursor, page.off - cursor, region.meta})
				}
				cursor = max(cursor, page.off+page.n)
			}
			if cursor < end {
				physical = append(physical, allocation{cursor, end - cursor, region.meta})
			}
		}
		r.readToken = r.v.readPins.add(physical)
		r.published = true
		r.v.payloads.release(r.token)
		r.nativeLease.release()
	}
	if r.closed && r.uses == 0 {
		r.releaseLocked()
	}
}
func (r *PayloadReservation) releaseLocked() {
	r.clearPreparedTail()
	r.nativeLease.release()
	r.v.payloads.release(r.token)
	if r.readToken != 0 {
		r.v.readPins.release(r.readToken)
		r.readToken = 0
	}
	r.spans = nil
	r.written = nil
	if r.coverageCredit != nil {
		r.coverageCredit.Release()
		r.coverageCredit = nil
	}
	if r.compositionCredit != nil {
		r.compositionCredit.Release()
		r.compositionCredit = nil
	}
	for _, credit := range r.credits {
		if credit != nil {
			credit.Release()
		}
	}
	r.credits = nil
	r.tail = nil
	r.head = nil
	r.scratch = nil
	r.bodySpans = nil
	r.expected = nil
	r.opts = Options{}
	r.prefix = nil
	if r.composition != nil {
		r.composition.Close()
		r.composition = nil
	}
	r.inputMemory = nil
	r.hash = nil
	r.scratch = nil
}

func (r *PayloadReservation) Abort() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	if r.uses == 0 {
		r.releaseLocked()
	}
	return nil
}
func (r *PayloadReservation) Publish(guard *stripelock.Guard) (Result, error) {
	if err := r.Seal(); err != nil {
		return Result{}, err
	}
	r.mu.Lock()
	if r.importOwner != nil {
		r.mu.Unlock()
		return Result{}, ErrPrecondition
	}
	v, key, op, offset, length, opts, expected := r.v, r.key, r.op, r.offset, r.length, r.opts, r.expected
	r.mu.Unlock()
	var h *Handle
	var err error
	if guard == nil {
		h, err = v.Open(true)
	} else {
		h, err = v.OpenGuarded(true, guard)
	}
	if err != nil {
		return Result{}, err
	}
	defer h.Close()
	return h.mutate(uint8(op), key, offset, length, io.NewSectionReader(r, 0, int64(length)), expected, opts.WithPayloadReservation(r))
}

type reservationReader struct{ r *PayloadReservation }

func (s reservationReader) ReadAt(p []byte, off int64) (int, error) { return s.r.readAtLocked(p, off) }
func (t *transaction) adoptPayload(r *PayloadReservation, offset uint64) ([]dataSpan, error) {
	spans := append([]dataSpan(nil), r.spans...)
	var claims []allocation
	for i := range spans {
		if !r.absoluteSpans {
			spans[i].Offset += offset
		}
		if r.composition != nil && (spans[i].Location < r.region.off || spans[i].Location >= r.region.off+r.region.n) {
			continue
		}
		claims = append(claims, allocation{spans[i].Location, spans[i].Capacity, false})
		t.sb.FreeBytes -= spans[i].Capacity
		t.sb.PayloadBytes += spans[i].Capacity
	}
	t.pending = append(t.pending, mergeAllocations(claims)...)
	if r.checksumRegion.n > 0 {
		t.pending = append(t.pending, r.checksumRegion)
		t.sb.FreeBytes -= r.checksumRegion.n
		t.sb.MetadataBytes += r.checksumRegion.n
	}
	if r.tail != nil {
		if r.preparedTail == nil {
			return nil, ErrBusy
		}
		if t.prepaidPages == nil {
			t.prepaidPages = make(map[uint64]bool)
		}
		t.prepaidPages[r.tailBase] = true
		t.pages[r.tailBase] = r.preparedTail
		r.preparedTail = nil
	}
	if r.head != nil {
		if r.preparedHead == nil {
			return nil, ErrBusy
		}
		if t.prepaidPages == nil {
			t.prepaidPages = make(map[uint64]bool)
		}
		t.prepaidPages[r.headBase] = true
		t.pages[r.headBase] = r.preparedHead
		r.preparedHead = nil
	}
	if r.preparedTailGuard != nil {
		t.pageGuards = append(t.pageGuards, r.preparedTailGuard)
		r.preparedTailGuard = nil
	}
	if t.v.stageStore != nil {
		var regions []allocation
		for _, span := range spans {
			if span.Location >= r.region.off && span.Location < r.region.off+r.region.n {
				regions = append(regions, allocation{span.Location, span.Stored, false})
			}
		}
		if r.checksumRegion.n > 0 {
			regions = append(regions, r.checksumRegion)
		}
		var pages []allocation
		for _, region := range regions {
			if region.n > 0 {
				start := region.off / PageSize * PageSize
				end := (region.off + region.n + PageSize - 1) / PageSize * PageSize
				pages = append(pages, allocation{start, end - start, false})
			}
		}
		for _, region := range mergeAllocations(pages) {
			for off := region.off; off < region.off+region.n; off += PageSize {
				if r.tail != nil && off == r.tailBase || r.head != nil && off == r.headBase {
					continue
				}
				if err := t.v.stageStore.put(off, nil, dirtyDirect); err != nil {
					return nil, err
				}
			}
		}
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i].Offset < spans[j].Offset })
	return spans, nil
}

// WriteFrom receives exactly the declared logical payload using bounded charged
// scratch outside the metadata mutex. No temporary file or second volume is used.
func (r *PayloadReservation) WriteFrom(src io.Reader) error {
	if src == nil && r.length > 0 {
		return ErrRange
	}
	size := min(r.length, uint64(64<<10))
	var credit *memorybudget.Credit
	if r.budget != nil {
		var ok bool
		credit, ok = r.budget.TryReserve(nil, size)
		if !ok {
			return ErrWritebackPressure
		}
		defer credit.Release()
	}
	buffer := make([]byte, size)
	if r.length == 0 {
		return nil
	}
	n, err := io.CopyBuffer(io.NewOffsetWriter(r, 0), &io.LimitedReader{R: src, N: int64(r.length)}, buffer)
	if err != nil {
		return err
	}
	if uint64(n) != r.length {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func (r *PayloadReservation) rawStart() uint64 {
	if r.payloadStart != 0 {
		return r.payloadStart
	}
	return r.region.off
}

func (r *PayloadReservation) dropUnusedTail() {
	used := func(base uint64) bool {
		for _, span := range r.spans {
			if span.Location < base+PageSize && base < span.Location+span.Stored {
				return true
			}
		}
		return r.checksumRegion.n > 0 && r.checksumRegion.off < base+PageSize && base < r.checksumRegion.off+r.checksumRegion.n
	}
	if r.tail != nil && !used(r.tailBase) {
		r.tail = nil
	}
	if r.head != nil && !used(r.headBase) {
		r.head = nil
	}
}
