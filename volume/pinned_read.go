// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"io"
	"sync"
	"sync/atomic"
)

// PinnedRead owns one immutable logical object range. Offsets passed to ReadAt
// are relative to the selected range; Info describes the complete object at the
// acquisition cut. Borrowed bytes remain valid until Close. Close joins active
// calls and releases ownership exactly once; it never requests durability.
type PinnedRead struct {
	foreground     bool
	metadataCredit *memorybudget.Credit

	key Key

	valid *atomic.Bool

	mu             sync.Mutex
	registry       *readPins
	token          uint64
	info           Info
	segment        [1]ReadSegment // scratch while holding mu
	shadow         *Volume
	object         *object
	offset, length uint64
	closed         bool
}
type readPins struct {
	foreground atomic.Int64
	objects    map[Key]map[uint64]*atomic.Bool
	keys       map[uint64]Key

	mu      sync.Mutex
	next    uint64
	active  map[uint64][]allocation
	changed chan struct{}
}

func (p *readPins) add(ranges []allocation) uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.active == nil {
		p.active = make(map[uint64][]allocation)
	}
	p.next++
	p.active[p.next] = ranges
	return p.next
}
func (p *readPins) release(token uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.active[token]; ok {
		delete(p.active, token)
		if k, ok := p.keys[token]; ok {
			delete(p.objects[k], token)
			if len(p.objects[k]) == 0 {
				delete(p.objects, k)
			}
			delete(p.keys, token)
		}
		if p.changed != nil {
			close(p.changed)
			p.changed = nil
		}
	}
}

// Most pins close without a waiting checkpoint or unmount.
func (p *readPins) waitChannelLocked() <-chan struct{} {
	if p.changed == nil {
		p.changed = make(chan struct{})
	}
	return p.changed
}
func (p *readPins) ranges() []allocation {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []allocation
	for _, ranges := range p.active {
		for _, r := range ranges {
			start := r.off / PageSize * PageSize
			end := (r.off + r.n + PageSize - 1) / PageSize * PageSize
			if r.n > 0 {
				out = append(out, allocation{start, end - start, r.meta})
			}
		}
	}
	return out
}
func (p *readPins) cut() uint64 {
	if p == nil {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.next
}
func (p *readPins) wait(through uint64) {
	if p == nil {
		return
	}
	for {
		p.mu.Lock()
		pending := false
		for token := range p.active {
			if token <= through {
				pending = true
				break
			}
		}
		if !pending {
			p.mu.Unlock()
			return
		}
		changed := p.waitChannelLocked()
		p.mu.Unlock()
		<-changed
	}
}
func (p *readPins) waitOverlaps(through uint64, writes []allocation) {
	if p == nil || len(writes) == 0 {
		return
	}
	for {
		p.mu.Lock()
		pending := false
		for token, ranges := range p.active {
			if token > through {
				continue
			}
			for _, read := range ranges {
				for _, write := range writes {
					if overlap(read, write) {
						pending = true
						break
					}
				}
				if pending {
					break
				}
			}
			if pending {
				break
			}
		}
		if !pending {
			p.mu.Unlock()
			return
		}
		changed := p.waitChannelLocked()
		p.mu.Unlock()
		<-changed
	}
}
func (p *readPins) any() bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.active) > 0
}

// PinRead captures a checked range from the immutable atomic published root.
// It never acquires the volume mutex or retains it during consumer I/O. A supplied
// guard must already cover the object; it is neither reacquired nor closed.
func (v *Volume) PinRead(k Key, offset, length uint64, guard *stripelock.Guard) (*PinnedRead, error) {
	return v.PinReadChecked(k, offset, length, Options{}, guard)
}

func (v *Volume) PinReadChecked(k Key, offset, length uint64, opts Options, guard *stripelock.Guard) (*PinnedRead, error) {
	return v.pinRead(k, offset, length, opts, guard, false, nil)
}

// PinReadRecord also reports a retained deletion on ErrNotFound. A clone
// must distinguish that from an absent key without a second index lookup.
func (v *Volume) PinReadRecord(k Key, offset, length uint64, opts Options, guard *stripelock.Guard) (*PinnedRead, Info, error) {
	var info Info
	pin, err := v.pinRead(k, offset, length, opts, guard, false, &info)
	return pin, info, err
}

func (v *Volume) pinRead(k Key, offset, length uint64, opts Options, guard *stripelock.Guard, localPatch bool, record *Info) (*PinnedRead, error) {
	index := stripelock.Object(k.Bucket, k.Object)
	if guard != nil && !guard.Covers(index, false) {
		return nil, ErrPrecondition
	}
	var own *stripelock.Guard
	if guard == nil {
		own = stripelock.RLock(index)
		defer own.Close()
	}
	token := v.readPins.add(nil)
	valid := v.readPins.bind(token, k)
	published, err := v.acquirePublishedRead()
	if err != nil {
		v.readPins.release(token)
		return nil, err
	}
	defer published.release()
	scope := v.newMetadataLease()
	defer scope.close()
	view := initResolver(readResolvers.Get().(*Volume), &published.view, scope)
	defer func() {
		if view != nil {
			releaseResolver(view)
		}
	}()
	hint := v.keyMembership.Load()
	if v.publishedRead.Load() == published {
		view.keyMembership.Store(hint)
	}
	if err = view.check(false); err != nil {
		v.readPins.release(token)
		return nil, err
	}
	if view.mappingMaintenance != 0 || view.sb.Moving && view.sb.MoveKey == k {
		v.readPins.release(token)
		return nil, ErrBusy
	}
	var object *object
	if opts.replicaRead != nil {
		if guard == nil || !guard.Covers(stripelock.Identity(opts.replicaRead[:]), false) {
			v.readPins.release(token)
			return nil, ErrPrecondition
		}
		record, found, e := view.loadReplica(*opts.replicaRead)
		if e != nil {
			err = e
		} else if !found || record.object == 0 {
			err = ErrNotFound
		} else if record.Request.Key != k {
			err = ErrBusy
		} else {
			object, err = view.loadObjectAt(record.object)
		}
	} else {
		object, err = view.loadObject(k)
	}
	if err != nil {
		v.readPins.release(token)
		return nil, err
	}
	if record != nil {
		*record = object.Info
	}
	if object.Info.Deleted {
		v.readPins.release(token)
		return nil, ErrNotFound
	}
	// A detached range needs only the physical bytes it can expose.
	// Patch preparation can inspect bytes outside its nominal range, as
	// can a comparison predicate. Keep their original coverage.
	var ranges []allocation
	if record != nil && opts.Compare == nil && (offset != 0 || length < object.Info.Length) {
		ranges = payloadRangeAllocations(object, offset, length)
	} else {
		ranges = payloadReadAllocations(object)
	}
	var layers []*immutablePages
	if localPatch {
		// A bounded in-memory patch releases these roots before returning
		// to the caller. No suspended writer or external reader can retain
		// unrelated pages. Detached reads still project just their object.
		layers = make([]*immutablePages, len(view.pinnedLayers))
		for i, root := range view.pinnedLayers {
			layers[i] = pageRetain(root)
		}
	} else {
		layers, err = view.pinObjectLayers(ranges)
	}
	if err != nil {
		v.readPins.release(token)
		return nil, err
	}
	// This resolver belongs exclusively to this pin. Detach the short-lived
	// metadata state and retain only the projected payload layers.
	shadow := view
	shadow.pinnedLayers = layers
	shadow.metadataLease = nil
	shadow.keyMembership.Store(nil)
	var metadataCredit *memorybudget.Credit
	if pool := view.memoryBudget.Load(); pool != nil {
		var ok bool
		metadataCredit, ok = pool.TryReserve(nil, uint64(512+len(object.Spans)*160+len(object.ListBlocks)*16))
		if !ok {
			err = ErrWritebackPressure
		} else {
			object = cloneObject(object)
		}
	}
	if err == nil {
		v.readPins.setRanges(token, shadow.physicalPinRanges(ranges))
		if !valid.Load() {
			err = ErrBusy
		}
	}
	if err == nil {
		err = shadow.precondition(object, opts)
	}
	// The requested range belongs to the predicate's object state. A shrink
	// invalidates a stale condition even when its old offset is now past EOF.
	// Keep predicate reads under the immutable layers and registered pins above.
	if err == nil && offset > object.Info.Length {
		err = ErrRange
	}
	if err != nil {
		for _, root := range layers {
			pageRelease(root)
		}
		v.readPins.release(token)
		if metadataCredit != nil {
			metadataCredit.Release()
		}
		return nil, err
	}
	length = min(length, object.Info.Length-offset)
	view = nil // ownership moves to the pin until Close
	return &PinnedRead{metadataCredit: metadataCredit, key: k, valid: valid, registry: v.readPins, token: token, info: object.Info, shadow: shadow, object: object, offset: offset, length: length}, nil
}

// A detached payload pin must not retain unrelated dirty pages merely because
// they shared its descriptor's publication cut. Project only this object's
// physical payload ranges, sharing immutable page owners without copying
// their bytes. Range walks visit those intervals, never the whole volume.
func (v *Volume) pinObjectLayers(ranges []allocation) ([]*immutablePages, error) {
	layers := make([]*immutablePages, len(v.pinnedLayers))
	for i, source := range v.pinnedLayers {
		var failure error
		for _, region := range ranges {
			if failure != nil {
				break
			}
			start := region.off / PageSize * PageSize
			end := (region.off + region.n + PageSize - 1) / PageSize * PageSize
			failure = walkExtents(source, start, end, func(node *immutablePages) error {
				off := max(start, node.off)
				var data []byte
				if node.page != nil {
					limit := min(end, node.end()) - node.off
					data = node.page[off-node.off : limit : limit]
				}
				return editExtent(&layers[i], off, data, node.flag, node.owner, v.memoryBudget.Load())
			})
		}
		if failure != nil {
			for _, root := range layers {
				pageRelease(root)
			}
			return nil, failure
		}
	}
	return layers, nil
}

func (v *Volume) pinPayloadResolver(object *object, offset, length uint64) (*Volume, error) {
	layers := make([]*immutablePages, 0, 3)
	if v.stageStore != nil {
		layers = append(layers, pageRetain(v.stageStore.root))
	}
	if v.deferred != nil {
		layers = append(layers, pageRetain(v.deferred.store.root))
	}
	if v.fence != nil {
		layers = append(layers, pageRetain(v.fence.root))
	}
	return &Volume{dev: v.dev, sb: v.sb, limit: v.limit, pinnedLayers: layers}, nil
}

func (p *PinnedRead) Info() Info     { p.mu.Lock(); defer p.mu.Unlock(); return p.info }
func (p *PinnedRead) Length() uint64 { p.mu.Lock(); defer p.mu.Unlock(); return p.length }

// ForegroundDemand counts local client reads and metadata waiters. Recovery
// pins and retained reservations do not compete with themselves.
func (v *Volume) ForegroundDemand() int64 {
	if v.readPins == nil {
		return 0
	}
	return v.readPins.foreground.Load()
}

// BeginForegroundWait returns the release for one local metadata wait.
func (v *Volume) BeginForegroundWait() func() {
	v.readPins.foreground.Add(1)
	return func() { v.readPins.foreground.Add(-1) }
}

// MarkForeground ties demand to this pin until Close, even on a failed read.
func (p *PinnedRead) MarkForeground() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed && !p.foreground {
		p.registry.foreground.Add(1)
		p.foreground = true
	}
}

func (p *PinnedRead) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed {
		p.closed = true
		if p.foreground {
			p.registry.foreground.Add(-1)
		}
		p.valid.Store(false)
		p.registry.release(p.token)
		for _, root := range p.shadow.pinnedLayers {
			pageRelease(root)
		}
		if p.metadataCredit != nil {
			p.metadataCredit.Release()
			p.metadataCredit = nil
		}
		releaseResolver(p.shadow)
		p.shadow = nil
		p.object = nil
	}
	return nil
}

// WithReadView lends one bounded range during fn. Large selections use
// ReadAt or WriteTo. Segment descriptors may be reused after fn returns.
func (p *PinnedRead) WithReadView(fn func(ReadView) error) error {
	return p.WithRangeView(0, ^uint64(0), fn)
}

// WithRangeView borrows a bounded chunk relative to this selected range. The
// callback may not reenter/close the pin or retain bytes past its own lifetime.
func (p *PinnedRead) WithRangeView(offset, length uint64, fn func(ReadView) error) error {
	if p == nil || fn == nil {
		return ErrRange
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrClosed
	}
	if offset > p.length {
		return ErrRange
	}
	length = min(length, p.length-offset)
	if length > MaxBufferedRead {
		return ErrRange
	}
	credit, err := p.shadow.reserveReadView(p.object, p.offset+offset, length)
	if err != nil {
		return err
	}
	if credit != nil {
		defer credit.Release()
	}
	defer clear(p.segment[:])
	view, err := p.shadow.buildReadView(p.object, p.offset+offset, length, p.segment[:0])
	if err != nil {
		return err
	}
	return fn(view)
}
func (p *PinnedRead) WriteTo(dst io.Writer) (int64, error) {
	if p == nil {
		return 0, ErrClosed
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return 0, ErrClosed
	}
	defer clear(p.segment[:])
	var total int64
	for off := uint64(0); off < p.length; {
		n := min(p.length-off, uint64(BlockSize))
		credit, err := p.shadow.reserveReadView(p.object, p.offset+off, n)
		if err != nil {
			return total, err
		}
		view, err := p.shadow.buildReadView(p.object, p.offset+off, n, p.segment[:0])
		if err != nil {
			if credit != nil {
				credit.Release()
			}
			return total, err
		}
		wrote, err := view.WriteTo(dst)
		if credit != nil {
			credit.Release()
		}
		total += wrote
		if err != nil {
			return total, err
		}
		off += n
	}
	return total, nil
}
func (p *PinnedRead) ReadAt(dst []byte, off int64) (int, error) {
	if p == nil {
		return 0, ErrClosed
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return 0, ErrClosed
	}
	if off < 0 {
		return 0, ErrRange
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if uint64(off) >= p.length {
		return 0, io.EOF
	}
	defer clear(p.segment[:])
	n := min(uint64(len(dst)), p.length-uint64(off))
	done := uint64(0)
	for done < n {
		count := min(n-done, uint64(BlockSize))
		credit, err := p.shadow.reserveReadView(p.object, p.offset+uint64(off)+done, count)
		if err != nil {
			return int(done), err
		}
		view, err := p.shadow.buildReadView(p.object, p.offset+uint64(off)+done, count, p.segment[:0])
		if err != nil {
			if credit != nil {
				credit.Release()
			}
			return int(done), err
		}
		at := done
		for _, segment := range view.Segments {
			end := at + segment.Length
			if segment.Data == nil {
				clear(dst[at:end])
			} else {
				copy(dst[at:end], segment.Data)
			}
			at = end
		}
		if credit != nil {
			credit.Release()
		}
		done += count
	}
	if n < uint64(len(dst)) {
		return int(n), io.EOF
	}
	return int(n), nil
}

// Generation is the runtime publication cut captured with this descriptor. It
// is not an object revision and is never part of the object's public identity.
func (p *PinnedRead) Generation() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return 0
	}
	return p.shadow.sb.Generation
}

// Extents returns a detached logical sparse map from the pinned descriptor.
func (p *PinnedRead) Extents() []Extent {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	var out []Extent
	at := uint64(0)
	for _, span := range p.object.Spans {
		if span.Offset > at {
			out = append(out, Extent{Offset: at, Length: span.Offset - at, Zero: true})
		}
		if span.Length > 0 {
			out = append(out, Extent{Offset: span.Offset, Length: span.Length})
		}
		at = span.Offset + span.Length
	}
	if at < p.info.Length {
		out = append(out, Extent{Offset: at, Length: p.info.Length - at, Zero: true})
	}
	return out
}

// Valid is a runtime active-pin invalidation bit, never an object version.
// A successful publication of this same key clears it; unrelated keys do not.
func (p *PinnedRead) Valid() bool { return p != nil && p.valid != nil && p.valid.Load() }
func (p *readPins) bind(token uint64, key Key) *atomic.Bool {
	valid := &atomic.Bool{}
	valid.Store(true)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.objects == nil {
		p.objects = make(map[Key]map[uint64]*atomic.Bool)
		p.keys = make(map[uint64]Key)
	}
	if p.objects[key] == nil {
		p.objects[key] = make(map[uint64]*atomic.Bool)
	}
	p.objects[key][token] = valid
	p.keys[token] = key
	return valid
}
func (p *readPins) invalidate(key Key) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, valid := range p.objects[key] {
		valid.Store(false)
	}
}
func (v *Volume) invalidatePublishedPins(changed map[indexKey]bool) {
	for key := range changed {
		if key[0] == 0 {
			v.readPins.invalidate(key.object())
		}
	}
}

// Physical pins exclude pages already owned by immutable overlay roots. Those
// bytes need RAM-page ownership, not a physical overwrite/reuse barrier.
func (v *Volume) physicalPinRanges(allocations []allocation) []allocation {
	if len(v.pinnedLayers) == 0 {
		return allocations
	}
	var out []allocation
	for _, region := range allocations {
		var covered []allocation
		end := region.off + region.n
		for _, root := range v.pinnedLayers {
			walkExtents(root, region.off, end, func(p *immutablePages) error {
				if p.page != nil {
					start := max(region.off, p.off)
					stop := min(end, p.end())
					if start < stop {
						covered = append(covered, allocation{start, stop - start, false})
					}
				}
				return nil
			})
		}
		covered = mergeAllocations(covered)
		cursor := region.off
		for _, span := range covered {
			if span.off > cursor {
				out = append(out, allocation{cursor, span.off - cursor, region.meta})
			}
			cursor = max(cursor, span.off+span.n)
		}
		if cursor < end {
			out = append(out, allocation{cursor, end - cursor, region.meta})
		}
	}
	return out
}

// Key is the physical source identity whose bytes this pin owns.
func (p *PinnedRead) Key() Key { return p.key }

// retainForReservation transfers independent immutable ownership to a native
// composition. Closing the caller's pin cannot invalidate the staging source.
func (p *PinnedRead) retainForReservation(pool *memorybudget.Pool) (*PinnedRead, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || !p.Valid() {
		return nil, ErrPrecondition
	}
	var credit *memorybudget.Credit
	if pool != nil {
		var ok bool
		credit, ok = reserveRetained(pool, uint64(512+len(p.object.Spans)*160+len(p.object.ListBlocks)*16))
		if !ok {
			return nil, ErrWritebackPressure
		}
	}
	layers := make([]*immutablePages, len(p.shadow.pinnedLayers))
	for i, root := range p.shadow.pinnedLayers {
		layers[i] = pageRetain(root)
	}
	shadow := &Volume{dev: p.shadow.dev, sb: p.shadow.sb, limit: p.shadow.limit, pinnedLayers: layers}
	shadow.memoryBudget.Store(pool)
	object := cloneObject(p.object)
	token := p.registry.add(shadow.physicalPinRanges(payloadReadAllocations(object)))
	valid := p.registry.bind(token, p.key)
	clone := &PinnedRead{metadataCredit: credit, key: p.key, valid: valid, registry: p.registry, token: token, info: p.info, shadow: shadow, object: object, offset: p.offset, length: p.length}
	if !p.Valid() || !clone.Valid() {
		clone.Close()
		return nil, ErrPrecondition
	}
	return clone, nil
}

// A reader never touches append arena slack or decoded segment-list blocks.
// Reserving their complete allocations would stall harmless APPENDs and retain
// unrelated bytes despite the immutable descriptor already being in RAM.
func payloadReadAllocations(o *object) []allocation {
	if o == nil {
		return nil
	}
	out := make([]allocation, 0, len(o.Spans))
	for _, span := range o.Spans {
		if span.Stored != 0 {
			out = append(out, allocation{span.Location, span.Stored, false})
		}

	}
	if len(out) < 2 {
		return out
	}
	return mergeAllocations(out)
}

// Translate a logical subrange through sparse spans and sliced extents.
// Clamp before adding so a read through EOF cannot wrap.
func payloadRangeAllocations(o *object, off, n uint64) []allocation {
	if n == 0 || off >= o.Info.Length {
		return nil
	}
	end := off + min(n, o.Info.Length-off)
	var out []allocation
	for _, s := range o.spansFrom(off) {
		if s.Offset >= end {
			break
		}
		start, stop := max(s.Offset, off), min(s.Offset+s.Length, end)
		if start < stop {
			out = append(out, allocation{off: s.Location + s.Skip + (start - s.Offset), n: stop - start})
		}
	}
	if len(out) < 2 {
		return out
	}
	return mergeAllocations(out)
}
