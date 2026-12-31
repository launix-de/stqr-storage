// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"sync"
	"weak"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/frames"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

var errTransportMemory = fmt.Errorf("connection memory budget busy; retry: %w", client.ErrWouldBlock)

const transportReadBlock = 4096

type transportMessageKey struct {
	id     client.ID
	opcode uint16
	body   *byte
}

func messageMemoryKey(m client.Message) transportMessageKey {
	key := transportMessageKey{id: m.ID, opcode: m.Opcode}
	if len(m.Body) > 0 {
		key.body = &m.Body[0]
	}
	return key
}

type transportReleaseCredit interface{ Release() }
type transportBatchCredit struct {
	mu        sync.Mutex
	remaining int
	credit    *memorybudget.Credit
}

func (b *transportBatchCredit) Release() {
	b.mu.Lock()
	b.remaining--
	last := b.remaining == 0
	b.mu.Unlock()
	if last {
		b.credit.Release()
	}
}

// One weak slot per size class and connection. An idle client cannot keep
// uncharged input alive. A buffer in use must never be in a slot.
type receiveSlot struct {
	mu   sync.Mutex
	idle weak.Pointer[[]byte]
}

func (s *receiveSlot) take(n int) *[]byte {
	s.mu.Lock()
	p := s.idle.Value()
	s.idle = weak.Pointer[[]byte]{}
	s.mu.Unlock()
	if p == nil || len(*p) != n {
		data := make([]byte, n)
		return &data
	}
	return p
}

type transportMemoryState struct {
	get, chunk, compare receiveSlot
	mu                  sync.Mutex
	pool                *memorybudget.Pool
	scope               *memorybudget.Scope
	closed              bool
	input               map[transportMessageKey]*transportMemoryBuffer
	output              map[*byte]transportReleaseCredit
	wake                chan struct{}
}
type transportMemoryBuffer struct {
	slot  *receiveSlot
	owned *[]byte
	data  []byte
	// A bucket CAS may store the final encoded blob independently. Only
	// this immutable allocation may remain pinned after request completion.
	casReplacement []byte
	compareCredit  *memorybudget.Credit
	credit         *memorybudget.Credit
	parent         client.ID
	parentKnown    bool
}

func (b *transportMemoryBuffer) release() {
	if b != nil {
		b.data = nil
		b.casReplacement = nil
		if b.compareCredit != nil {
			b.compareCredit.Release()
			b.compareCredit = nil
		}
		if b.owned != nil {
			b.slot.mu.Lock()
			b.slot.idle = weak.Make(b.owned)
			b.slot.mu.Unlock()
			b.owned = nil
		}
		if b.credit != nil {
			b.credit.Release()
			b.credit = nil
		}
	}
}

// Peer replies attach cleanup to immutable allocations. Local GET headers
// and CAS comparisons return to their slots only after dispatch completes.
func (b *transportMemoryBuffer) detachRelease() func() {
	if b.owned != nil || b.compareCredit != nil {
		return b.release
	}
	credit := b.credit
	b.credit = nil
	return func() {
		if credit != nil {
			credit.Release()
		}
	}
}
func transportHeadroom(limit uint64) uint64 { return min(limit/8, 1<<20) }

// refreshMemoryLocked is called at admission, so existing connections observe a
// committed policy shrink without discarding still-live credits. No wait occurs.
func (ws *wsSession) refreshMemoryLocked() {
	m := &ws.memory
	if ws.server != nil {
		_, _, limit := ws.server.memoryLimits()
		if m.pool == nil {
			m.pool = ws.server.memoryBudgetPool()
			m.scope = m.pool.NewScope(limit)
		} else {
			m.scope.SetLimit(limit)
		}
	} else if m.pool == nil {
		// Unit fixtures have no node. Production sessions always use the shared pool.
		m.pool = memorybudget.New(16 << 20)
		m.scope = m.pool.NewScope(16 << 20)
	}
}
func (ws *wsSession) reserveMemoryClass(n uint64, control bool) (*memorybudget.Credit, bool) {
	m := &ws.memory
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, false
	}
	ws.refreshMemoryLocked()
	if control {
		return m.pool.TryReserve(m.scope, n)
	}
	_, nodeLimit := m.pool.Usage()
	used, scopeLimit := m.scope.Usage()
	floor := transportHeadroom(scopeLimit)
	if floor > scopeLimit || used > scopeLimit-floor || n > scopeLimit-floor-used {
		return nil, false
	}
	return m.pool.TryReserveFloor(m.scope, n, transportHeadroom(nodeLimit))
}
func (ws *wsSession) reserveMemory(n uint64) (*memorybudget.Credit, bool) {
	return ws.reserveMemoryClass(n, false)
}
func (ws *wsSession) reserveControlMemory(n uint64) (*memorybudget.Credit, bool) {
	return ws.reserveMemoryClass(n, true)
}

func transportControl(m client.Message) bool {
	return m.Kind == client.Response || m.Opcode == client.ConnectionSync || m.Opcode == client.Hello || m.Opcode == client.Ping || m.Opcode == 7 || isObjectSubscriptionControl(m.Opcode)
}

// A complete inline header gives an allocation hint only. The WebSocket
// reader still determines the message boundary and executeObjects validates it.
// Retry incomplete headers on each growth. Unknown operations use bounded growth.
func mutationCapacity(m client.Message, prefix []byte, split *bool) int {
	d := client.Decoder{B: prefix}
	var n uint64
	if m.Kind == client.Request && (m.Opcode == peerReplicaChunk || m.Opcode == peerReplicaPrepare) {
		d.Blob()
		if m.Opcode == peerReplicaChunk {
			d.U64()
		}
		n = d.V()
		if n > replicaInlineLimit {
			return 0
		}
	} else if m.Kind == client.Continuation {
		d.Take(16)
		total, offset := d.U64(), d.U64()
		n = d.V()
		if offset > total || n > total-offset {
			return 0
		}
	} else {
		op := m.Opcode
		d.Take(80)
		if op == client.ObjectAccepted {
			op = d.U16()
		}
		var scope client.CASScope
		switch op {
		case 0x103:
			d.U64()
		case 0x102, 0x104:
		case 0x108:
			scope = client.CASScope(d.U8())
			d.U64()
		default:
			return 0
		}
		decodeObjectOptions(&d, m.ID)
		if op == 0x108 {
			return casCapacity(&d, scope, len(prefix), split)
		}
		if d.U8() != 0 {
			return 0
		}
		n = d.U64()
		if d.V() != n {
			return 0
		}
	}
	header := len(prefix) - len(d.B)
	if d.Err != nil || n > uint64(client.MaxMessage-20-header) {
		return 0
	}
	return header + int(n)
}

// A range CAS has equal operands with equal canonical length prefixes.
// Whole-object CAS may resize. Reserve through the second length field,
// then use its actual value on the next growth.
func casCapacity(d *client.Decoder, scope client.CASScope, prefix int, split *bool) int {
	const limit = client.MaxMessage - 20
	before := len(d.B)
	expected := d.V()
	header := prefix - len(d.B)
	if d.Err != nil || scope > client.CASObject || header >= limit || expected >= uint64(limit-header) {
		return 0
	}
	total := header + 2*int(expected) + (before - len(d.B))
	if scope == client.CASRange && total > limit {
		return 0
	}
	// A complete large comparison can be pooled separately from the
	// immutable replacement. Full-frame callers still use the original layout.
	if split != nil && expected >= transportReadBlock {
		*split = true
		return header + int(expected)
	}
	if scope == client.CASRange {
		return total
	}
	// A valid length within MaxMessage fits in four Uvarint bytes.
	if len(d.B) < int(expected)+4 {
		return min(limit, header+int(expected)+4)
	}
	d.Take(int(expected))
	replacement := d.V()
	end := prefix - len(d.B)
	if d.Err != nil || end > limit || replacement > uint64(limit-end) {
		return 0
	}
	return end + int(replacement)
}

// The envelope and growth probe are never handed to request workers.
var transportScratch = sync.Pool{New: func() any { return new([transportReadBlock]byte) }}

// readMemoryMessage never asks gorilla to allocate a complete uncharged frame.
// The fixed envelope is read into scratch, then each replacement backing array
// is reserved while its predecessor is still charged. Allocation and copy follow
// admission; on refusal the next NextReader discards the frame remainder, so a
// later explicit Sync remains readable without an uncharged discard buffer.
func (ws *wsSession) readMemoryMessage(r io.Reader) (m client.Message, buffer *transportMemoryBuffer, err error) {
	frame, _ := r.(*frames.Owned)
	if frame != nil {
		defer func() {
			if err != nil {
				frame.Credit.Release()
			}
		}()
	}
	var header []byte
	var block *[transportReadBlock]byte
	if frame != nil {
		if frame.Len() < 20 {
			err = io.ErrUnexpectedEOF
			return
		}
		header = frame.Next(20)
	} else {
		block = transportScratch.Get().(*[transportReadBlock]byte)
		defer transportScratch.Put(block)
		header = block[:20:20]
		if _, err = io.ReadFull(r, header); err != nil {
			return
		}
	}
	m, err = client.DecodeMessage(header)
	m.Body = nil
	if err != nil {
		return
	}
	// Bucket/admin clients cannot submit replies or pushes. Reject at the fixed
	// header rather than allowing a forged control kind to consume headroom.
	if m.Kind == client.Continuation {
		if m.Opcode != client.ObjectAccepted && (m.Opcode < 0x102 || m.Opcode > 0x104) {
			err = client.ErrProtocol
			return
		}
	} else if ws.conn != nil && !ws.principal.isPeer() && m.Kind != client.Request && m.Kind != client.FireAndForget {
		err = client.ErrProtocol
		return
	}
	// Adopt the complete frame body after the same envelope and role checks.
	if frame != nil {
		m.Body = frame.Bytes()
		buffer = &transportMemoryBuffer{credit: frame.Credit, data: m.Body}
		return
	}
	// Keep GET headers separate from mutable upload data. Their bindings and
	// IDs are copied by decoding and completion waits for the borrowed writer.
	control := transportControl(m)
	get := m.Kind == client.Request && (m.Opcode == 0x100 || m.Opcode == 0x101)
	initial := uint64(4096)
	if get {
		initial += 128
	}
	scratch, ok := ws.reserveMemoryClass(transportReadBlock, control)
	if !ok {
		err = errTransportMemory
		return
	}
	defer scratch.Release()
	credit, ok := ws.reserveMemoryClass(initial, control)
	if !ok {
		err = errTransportMemory
		return
	}
	buffer = &transportMemoryBuffer{credit: credit}
	defer func() {
		if err != nil {
			buffer.release()
		}
	}()
	var data []byte
	if get {
		buffer.slot = &ws.memory.get
		buffer.owned = buffer.slot.take(128)
		data = (*buffer.owned)[:0]
	}
	// Peer, HTTP and synthetic messages remain contiguous. On a bucket
	// socket only executeObjects consumes the CAS fields.
	limit := client.MaxMessage - 20
	var split bool
	var allowSplit *bool
	if ws.authorization != nil && ws.authorization.bucket != nil && (m.Opcode == 0x108 || m.Opcode == client.ObjectAccepted) {
		allowSplit = &split
	}
	for {
		var n int
		// Fill reserved capacity directly after collecting the parent ID.
		// At capacity, probe through scratch so EOF needs no growth.
		if (get || buffer.data != nil || len(data) >= 16) && len(data) < cap(data) {
			n, err = r.Read(data[len(data):cap(data)])
			data = data[:len(data)+n]
			n = 0
		} else if split {
			// Probe only the encoded length. The remaining bytes go
			// directly into the allocation the volume may retain.
			n, err = r.Read(block[:4])
		} else {
			n, err = r.Read(block[:])
		}
		if n > 0 {
			if split {
				// The comparison filled its exact allocation. Decode the
				// replacement length independently, retaining the wire prefix.
				limit -= len(data)
				buffer.data, data = data, nil
				buffer.compareCredit, buffer.credit = buffer.credit, nil
				split = false
				allowSplit = nil
			}
			if (m.Kind == client.Continuation || m.Opcode == 7) && !buffer.parentKnown && len(data)+n >= 16 {
				prefix := len(data)
				copy(buffer.parent[:], data)
				copy(buffer.parent[prefix:], block[:min(n, 16-prefix)])
				buffer.parentKnown = true
			}
			need := len(data) + n
			if need > limit {
				err = client.ErrProtocol
				return
			}
			if need > cap(data) {
				// Small commands (especially GET) need only their actual body.
				capacity := min(limit, max(need, 2*cap(data)))
				if !control {
					prefix := data
					if len(prefix) == 0 {
						prefix = block[:n]
					}
					if buffer.data != nil {
						if size, width := binary.Uvarint(prefix); width > 0 && width <= limit && size <= uint64(limit-width) {
							if hint := width + int(size); hint >= need {
								capacity = hint
							}
						}
					} else if (m.Opcode == peerReplicaChunk || m.Opcode == peerReplicaPrepare) && ws.conn != nil && !ws.principal.isPeer() {
						// Unverified clients cannot request a speculative peer allocation.
					} else if hint := mutationCapacity(m, prefix, allowSplit); hint >= need {
						capacity = hint
					} else {
						split = false
					}
				}
				charge := uint64(capacity)
				if buffer.data == nil {
					charge += 4096 // Per-message overhead is already paid by a split comparison.
				}
				credit, ok := ws.reserveMemoryClass(charge, control && need <= 64<<10)
				if !ok && capacity > need && (m.Opcode == peerReplicaChunk || m.Opcode == peerReplicaPrepare) {
					capacity = min(limit, max(need, 2*cap(data)))
					credit, ok = ws.reserveMemoryClass(uint64(capacity)+4096, false)
				}
				if !ok {
					err = errTransportMemory
					return
				}
				var next []byte
				// Transfers synchronously consume continuation and replica chunks
				// via WriteAt. Inline writes may instead outlive the dispatch
				// as immutable volume data and must never enter a slot.
				if split || (m.Kind == client.Continuation || m.Kind == client.Request && m.Opcode == peerReplicaChunk) && capacity >= 64<<10 {
					buffer.slot = &ws.memory.chunk
					if split {
						buffer.slot = &ws.memory.compare
					}
					buffer.owned = buffer.slot.take(capacity)
					next = (*buffer.owned)[:len(data)]
				} else {
					if buffer.data == nil {
						buffer.owned = nil
					}
					next = make([]byte, len(data), capacity)
				}
				copy(next, data)
				if buffer.credit != nil {
					buffer.credit.Release()
				}
				buffer.credit = credit
				data = next
			}
			data = append(data, block[:n]...)
		}
		if err == io.EOF {
			err = nil
			if buffer.data == nil {
				buffer.data = data
			} else {
				buffer.casReplacement = data
			}
			m.Body = buffer.data
			return
		}
		if err != nil {
			return
		}
	}
}
func (ws *wsSession) retainInputMemory(m client.Message, b *transportMemoryBuffer) bool {
	if b == nil || b.credit == nil {
		return true
	}
	s := &ws.memory
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		b.release()
		return false
	}
	if s.input == nil {
		s.input = make(map[transportMessageKey]*transportMemoryBuffer)
	}
	key := messageMemoryKey(m)
	if s.input[key] != nil {
		b.release()
		return false
	}
	s.input[key] = b
	return true
}
func (ws *wsSession) releaseInputMemory(m client.Message) {
	ws.releaseInputMemoryKey(messageMemoryKey(m))
}
func (ws *wsSession) releaseInputMemoryKey(key transportMessageKey) {
	s := &ws.memory
	s.mu.Lock()
	b := s.input[key]
	delete(s.input, key)
	s.mu.Unlock()
	b.release()
}

// queueMessage reserves the encoded wire BEFORE EncodeMessage can allocate it.
// Credit stays attached through mailbox carry/resync and the actual socket write.
func transportOutputControl(m client.Message) bool {
	return transportControl(m) && (m.Kind != client.Response || len(m.Body) <= 4096)
}
func encodeChargedMessage(m client.Message) []byte {
	wire := make([]byte, 20+len(m.Body))
	fillMessageHeader(wire, m)
	copy(wire[20:], m.Body)
	return wire
}
func fillMessageHeader(wire []byte, m client.Message) {
	wire[0] = 1
	wire[1] = m.Kind
	binary.LittleEndian.PutUint16(wire[2:4], m.Opcode)
	copy(wire[4:20], m.ID[:])
}
func (ws *wsSession) queueMessage(ctx context.Context, m client.Message) error {
	if len(m.Body) > client.MaxMessage-20 {
		return client.ErrProtocol
	}
	credit, ok := ws.reserveMemoryClass(uint64(20+len(m.Body)), transportOutputControl(m))
	if !ok {
		return errTransportMemory
	}
	var wire []byte
	if f, ok := ctx.(*replicaFrame); ok && (m.Opcode == peerReplicaChunk || m.Opcode == peerReplicaPrepare) && len(f.wire) == 20+len(m.Body) && len(m.Body) > 0 && &f.wire[20] == &m.Body[0] {
		wire = f.wire
		fillMessageHeader(wire, m)
		f.wire = nil // single transfer of ownership, including on cancellation
	} else {
		wire = encodeChargedMessage(m)
	}
	for {
		ws.memory.mu.Lock()
		if ws.memory.closed {
			ws.memory.mu.Unlock()
			credit.Release()
			return context.Canceled
		}
		select {
		case ws.responses <- wire:
			if ws.memory.output == nil {
				ws.memory.output = make(map[*byte]transportReleaseCredit)
			}
			ws.memory.output[&wire[0]] = credit
			ws.memory.mu.Unlock()
			return nil
		default:
		}
		if ws.memory.wake == nil {
			ws.memory.wake = make(chan struct{})
		}
		wake := ws.memory.wake
		ws.memory.mu.Unlock()
		select {
		case <-ctx.Done():
			credit.Release()
			return ctx.Err()
		case <-ws.done:
			credit.Release()
			return context.Canceled
		case <-wake:
		}
	}
}
func (ws *wsSession) tryQueueMessage(m client.Message) bool {
	if len(m.Body) > client.MaxMessage-20 {
		return false
	}
	credit, ok := ws.reserveMemoryClass(uint64(20+len(m.Body)), transportOutputControl(m))
	if !ok {
		return false
	}
	wire := encodeChargedMessage(m)
	ws.memory.mu.Lock()
	defer ws.memory.mu.Unlock()
	if !ws.memory.closed {
		select {
		case ws.responses <- wire:
			if ws.memory.output == nil {
				ws.memory.output = make(map[*byte]transportReleaseCredit)
			}
			ws.memory.output[&wire[0]] = credit
			return true
		default:
		}
	}
	credit.Release()
	return false
}
func (ws *wsSession) releaseOutputMemory(wire []byte) {
	if len(wire) == 0 {
		return
	}
	s := &ws.memory
	s.mu.Lock()
	c := s.output[&wire[0]]
	delete(s.output, &wire[0])
	if s.wake != nil {
		close(s.wake)
		s.wake = nil
	}
	s.mu.Unlock()
	if c != nil {
		c.Release()
	}
}
func (ws *wsSession) closeMemoryAdmission() {
	s := &ws.memory
	s.mu.Lock()
	s.closed = true
	if s.wake != nil {
		close(s.wake)
		s.wake = nil
	}
	s.mu.Unlock()
}

// Only the sole writer invokes this after it can no longer use carried wires.
func (ws *wsSession) releaseQueuedOutputMemory() {
	s := &ws.memory
	s.mu.Lock()
	out := s.output
	s.output = nil
	s.mu.Unlock()
	for _, c := range out {
		c.Release()
	}
}

// Invoke only after all request loops and upload cleanup have stopped. Active
// callbacks release individually; queued input that was never dispatched ends here.
func (ws *wsSession) releaseRemainingInputMemory() {
	s := &ws.memory
	s.mu.Lock()
	in := s.input
	s.input = nil
	s.mu.Unlock()
	for _, b := range in {
		b.release()
	}
}

// Telemetry is coalescible, but every retained encoded batch still owns credit.
// Publication and removal use the mailbox mutex, so replacing a pending source
// cannot release the batch already taken by the sole writer.
func (ws *wsSession) putTelemetryMemory(source client.ID, batch [][]byte, credit *memorybudget.Credit) bool {
	q := ws.telemetry
	q.mu.Lock()
	defer q.mu.Unlock()
	old, exists := q.pending[source]
	size := q.bytes - batchBytes(old) + batchBytes(batch)
	if len(batch) == 0 || size > maxQueuedTelemetry || (!exists && len(q.pending) >= 10000) {
		credit.Release()
		return false
	}
	ws.memory.mu.Lock()
	if ws.memory.closed {
		ws.memory.mu.Unlock()
		credit.Release()
		return false
	}
	if ws.memory.output == nil {
		ws.memory.output = make(map[*byte]transportReleaseCredit)
	}
	shared := &transportBatchCredit{remaining: len(batch), credit: credit}
	for _, wire := range batch {
		ws.memory.output[&wire[0]] = shared
	}
	ws.memory.mu.Unlock()
	for _, wire := range old {
		ws.releaseOutputMemory(wire)
	}
	if !exists {
		q.order = append(q.order, source)
	}
	q.pending[source] = batch
	q.bytes = size
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return true
}
func (ws *wsSession) clearTelemetryMemory() {
	if ws.telemetry == nil {
		return
	}
	q := ws.telemetry
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, batch := range q.pending {
		for _, wire := range batch {
			ws.releaseOutputMemory(wire)
		}
	}
	clear(q.pending)
	q.order = nil
	q.bytes = 0
}
func statsMemoryBound(snapshot client.StatsSnapshot) (uint64, bool) {
	// Each fixed schema row is below1KiB (including its39 u64 IO counters).
	// Six copies cover encoder growth, chunk headers, the source and queued wires.
	const max = uint64(^uint64(0))
	upper := uint64(1024)
	for _, n := range []int{len(snapshot.Volumes), len(snapshot.Buckets), len(snapshot.Ranges)} {
		if uint64(n) > (max-upper)/1024 {
			return 0, false
		}
		upper += uint64(n) * 1024
	}
	for _, v := range snapshot.Volumes {
		if uint64(len(v.Path)) > max-upper {
			return 0, false
		}
		upper += uint64(len(v.Path))
	}
	if upper > (max-64*256)/6 {
		return 0, false
	}
	return upper*6 + 64*256, true
}

func (ws *wsSession) detachInputMemory(m client.Message) func() {
	return ws.detachInputMemoryKey(messageMemoryKey(m))
}
func (ws *wsSession) detachInputMemoryKey(key transportMessageKey) func() {
	s := &ws.memory
	s.mu.Lock()
	b := s.input[key]
	delete(s.input, key)
	s.mu.Unlock()
	if b == nil {
		return nil
	}
	return b.detachRelease()
}
