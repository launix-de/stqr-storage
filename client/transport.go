// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/launix-de/stqr-storage/internal/frames"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/udpwire"
	"github.com/launix-de/stqr-storage/internal/wsframe"
)

const objectSendQueue = 32

// Cover pending request state and any continuation worker separately
// from payload, wire and receive credits. Control work can always make progress.
var pendingMemory = memorybudget.New(16 << 20)

type filesystemWaitKey struct{}

type wireReply struct {
	credit   *sdkCredit
	source   *objectTransport
	status   int
	headers  map[uint64][]byte
	result   []byte
	transfer *incomingTransfer
	err      error
}

func (r *wireReply) close() {
	r.credit.Release()
	r.credit = nil
	if r.transfer != nil {
		r.transfer.close()
		r.transfer = nil
	}
}

type queuedReply struct {
	next    *queuedReply
	message Message
	credit  *sdkCredit
}

// Keep the replacement length between the two borrowed CAS operands.
type casSuffix struct {
	size        [10]byte
	n           int
	replacement []byte
}

// Reuse only the mailbox, never the request identity referenced by queued
// writes and retries. Only a completed terminal delivery can return its mailbox.
var responseMailboxes = sync.Pool{New: func() any { return make(chan wireReply, 1) }}

type pendingObject struct {
	tail *casSuffix
	// The send queue references this attempt and byte offsets. Only the
	// active socket writer may borrow the caller's bytes past cancellation.
	writer                   sync.Mutex
	data                     []byte
	context                  context.Context
	deliveryMu               sync.Mutex
	deliveryClosed           bool
	stopDelivery             context.CancelFunc
	messageReady             chan struct{}
	messageHead, messageTail *queuedReply
	sink                     io.Writer
	opcode                   uint16
	reply                    chan wireReply
	sent                     bool
	uploadFinished           atomic.Bool
	completed                atomic.Bool
	terminalQueued           atomic.Bool
	canceled                 bool
	upload                   bool
	streamMu                 sync.Mutex
	transfer                 *incomingTransfer
}
type outboundObject struct {
	tail        *casSuffix
	request     *pendingObject
	start, size int
	credit      *sdkCredit
	message     Message
	payload     []byte // immutable through socket write or discard
	parent      ID
	final       bool
}
type uploadFunc func(context.Context, *objectTransport, *pendingObject, ID) error
type objectTransport struct {
	memory *memorybudget.Pool
	sendMu sync.RWMutex
	// Initial messages and a connection fence share one admission order. Chunk
	// frames retain their existing parent IDs and may follow a submitted fence.
	submitMu               sync.Mutex
	connectionSyncMu       sync.Mutex
	connectionSequence     uint64
	connectionReadSequence uint64
	connectionReadSynced   uint64
	connectionBoot         ID
	connectionWrites       map[ID]*connectionSubmission
	connectionReceipts     map[ID]connectionReceipt
	connectionReceiptErr   error

	capabilities uint64
	endpoint     string

	subscriptionClient *Client
	conn               frames.Conn
	mu                 sync.Mutex
	pending            map[ID]*pendingObject
	send               chan outboundObject
	done               chan struct{}
	once               sync.Once
	workers            sync.WaitGroup
	cause              error
	node               ID // identity from this authenticated transport's HELLO
	goAway             func(Message) error
}

func newObjectTransport(conn frames.Conn, owner *Client, goAway ...func(Message) error) *objectTransport {
	t := &objectTransport{subscriptionClient: owner, conn: conn, pending: map[ID]*pendingObject{}, send: make(chan outboundObject, objectSendQueue), done: make(chan struct{})}
	if owner != nil {
		t.memory = owner.memory
	}
	if len(goAway) != 0 {
		t.goAway = goAway[0]
	}
	if ws, ok := conn.(*websocket.Conn); ok {
		ws.SetReadLimit(MaxMessage)
	}
	t.workers.Add(2)
	go func() { defer t.workers.Done(); t.readLoop() }()
	go func() { defer t.workers.Done(); t.writeLoop() }()
	return t
}
func (t *objectTransport) fail(e error) {
	t.once.Do(func() {
		t.mu.Lock()
		t.cause = e
		close(t.done)
		for id, work := range t.connectionWrites {
			if !work.noAck && !work.accepted {
				t.forgetConnectionWriteLocked(id)
			} else if work.err == nil && !work.acknowledged {
				work.err = &UnknownOutcomeError{RequestID: id, Cause: e}
			}
		}
		for id, p := range t.pending {
			// An admitted complete response precedes this transport failure.
			// Its delivery worker owns the result and charged FIFO until it
			// finishes or the caller cancels; EOF cannot replace that result.
			if p.terminalQueued.Load() {
				continue
			}
			delete(t.pending, id)
			p.reply <- wireReply{err: e}
		}
		t.mu.Unlock()
		t.conn.Close()
	})
	// Invalidators can evict a subscription and attempt its FF cleanup. Keep
	// callbacks outside Once: cleanup on this closed transport may call fail
	// again, and sync.Once is not reentrant.
	if t.subscriptionClient != nil {
		t.subscriptionClient.failSubscriptions(t)
	}
}
func (t *objectTransport) enqueue(ctx context.Context, out outboundObject, wait bool) (result error) {
	ctx = t.memoryContext(ctx)
	if out.credit == nil {
		cost := 2*(len(out.message.Body)+64) + len(out.payload) + out.size
		if out.request != nil && out.request.tail != nil {
			cost += out.request.tail.n + len(out.request.tail.replacement)
		}
		credit, err := reserveSDKMemory(ctx, wireMemory, uint64(cost), wait)
		if err != nil {
			return err
		}
		out.credit = credit
	}

	t.sendMu.RLock()
	defer t.sendMu.RUnlock()
	select {
	case <-t.done:
		out.credit.Release()
		return t.failure()
	default:
	}
	sent := false
	defer func() {
		if !sent {
			out.credit.Release()
		}
	}()
	if wait {
		select {
		case t.send <- out:
			sent = true
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-t.done:
			return t.failure()
		}
	}
	select {
	case <-t.done:
		return t.failure()
	default:
	}
	select {
	case t.send <- out:
		sent = true
		return nil
	default:
		return ErrWouldBlock
	}
}
func (t *objectTransport) failure() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.cause == nil {
		return ErrClosed
	}
	return t.cause
}
func (t *objectTransport) roundTrip(ctx context.Context, m Message, mutation bool, upload uploadFunc) (wireReply, error) {
	return t.roundTripParts(ctx, m, nil, nil, mutation, upload)
}
func (t *objectTransport) roundTripParts(ctx context.Context, m Message, payload []byte, tail *casSuffix, mutation bool, upload uploadFunc) (wireReply, error) {
	ctx = t.memoryContext(ctx)
	if e := ctx.Err(); e != nil {
		return wireReply{}, e
	}
	if (m.Opcode >= objectGet && m.Opcode <= objectCAS) || m.Opcode == ObjectAccepted {
		wait, _ := ctx.Value(filesystemWaitKey{}).(bool)
		credit, err := reserveSDKMemory(ctx, pendingMemory, 4096, wait)
		if err != nil {
			return wireReply{}, err
		}
		defer credit.Release()
	}
	p := &pendingObject{tail: tail, data: payload, context: ctx, opcode: m.Opcode, reply: responseMailboxes.Get().(chan wireReply), upload: upload != nil}
	p.sink, _ = ctx.Value(incomingSinkKey{}).(io.Writer)
	t.mu.Lock()
	if err := ctx.Err(); err != nil {
		t.mu.Unlock()
		return wireReply{}, err
	}
	select {
	case <-t.done:
		t.mu.Unlock()
		return wireReply{}, t.failure()
	default:
	}
	if _, exists := t.pending[m.ID]; exists {
		t.mu.Unlock()
		return wireReply{}, ErrWouldBlock
	}
	t.pending[m.ID] = p
	t.mu.Unlock()
	cleanup := func() {
		if p.upload && !p.completed.Load() {
			cancel := Encoder{}
			cancel.ID(m.ID)
			_ = t.enqueue(context.Background(), outboundObject{message: Message{Kind: FireAndForget, Opcode: 7, ID: NewRequestID(), Body: cancel.B}}, false)
		}
		t.mu.Lock()
		if t.pending[m.ID] == p {
			delete(t.pending, m.ID)
		}
		stop := p.stopDelivery // installed under t.mu before any stream frames
		t.mu.Unlock()
		if stop != nil {
			stop()
		}
		// Once unlinked, queued frames cannot acquire a new borrow. Join
		// only this attempt's active write, never the entire send queue.
		if payload != nil || tail != nil {
			p.writer.Lock()
			p.data, p.tail = nil, nil
			p.writer.Unlock()
		}
		p.streamMu.Lock()
		p.canceled = true
		select {
		case left := <-p.reply:
			left.close()
		default:
		}
		if p.transfer != nil {
			p.transfer.close()
			p.transfer = nil
		}
		p.streamMu.Unlock()
		if p.completed.Load() {
			responseMailboxes.Put(p.reply)
		}
	}
	defer cleanup()
	out := outboundObject{message: m, request: p}
	if upload == nil {
		out.size = len(payload)
	}
	if e := t.enqueueParts(ctx, out, mutation); e != nil {
		return wireReply{}, e
	}
	if upload != nil {
		if e := upload(ctx, t, p, m.ID); e != nil && e != errEarlyReply {
			select {
			case r := <-p.reply:
				if r.err != nil {
					return wireReply{}, r.err
				}
				return r, nil
			default:
				return wireReply{}, &uploadError{Cause: e}
			}
		}
	}
	select {
	case r := <-p.reply:
		if r.err != nil {
			return wireReply{}, r.err
		}
		return r, nil
	case <-ctx.Done():
		t.mu.Lock()
		sent := p.sent
		if t.pending[m.ID] == p {
			delete(t.pending, m.ID)
		}
		t.mu.Unlock()
		cancel := Encoder{}
		cancel.ID(m.ID)
		_ = t.enqueue(context.Background(), outboundObject{message: Message{Kind: FireAndForget, Opcode: 7, ID: NewRequestID(), Body: cancel.B}}, false)
		if mutation && sent {
			return wireReply{}, &UnknownOutcomeError{RequestID: m.ID, Cause: ctx.Err()}
		}
		return wireReply{}, ctx.Err()
	}
}

// Claim a frame while its exact request is still registered. A retry may
// already have re-used the same wire ID after cancellation or an early reply.
func (out *outboundObject) beginWrite(t *objectTransport) bool {
	if out.request == nil {
		return true
	}
	id := out.message.ID
	if out.message.Kind == Continuation {
		id = out.parent
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	p := out.request
	if t.pending[id] != p {
		return false
	}
	if out.message.Kind == Request {
		p.sent = true
	}
	if out.final {
		p.uploadFinished.Store(true)
	}
	if out.size != 0 || p.tail != nil {
		// Only one writer exists per socket. No other request waits on this lock.
		p.writer.Lock()
		out.tail = p.tail
		out.payload = p.data[out.start : out.start+out.size : out.start+out.size]
	}
	return true
}
func (out *outboundObject) endWrite() {
	if out.size != 0 || out.tail != nil {
		out.payload, out.tail = nil, nil
		out.request.writer.Unlock()
	}
}
func (t *objectTransport) writeLoop() {
	defer func() {
		t.sendMu.Lock()
		defer t.sendMu.Unlock()
		for {
			select {
			case out := <-t.send:
				if out.credit != nil {
					out.credit.Release()
				}
			default:
				return
			}
		}
	}()
	for {
		select {
		case <-t.done:
			return
		case out := <-t.send:
			if !out.beginWrite(t) {
				out.credit.Release()
				continue
			}
			t.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if udp, ok := t.conn.(*udpwire.Session); ok && out.message.Kind == Request && (out.message.Opcode == objectGet || out.message.Opcode == objectGetRange) && out.size == 0 && out.tail == nil && len(out.payload) == 0 {
				header := out.message.header()
				if err := udp.SubmitRead(header[:], out.message.Body, out.credit.Release); err != nil {
					out.credit.Release()
					t.fail(err)
					return
				}
				continue
			}
			err := out.writeTo(t.conn)
			out.endWrite()
			out.credit.Release()
			if e := err; e != nil {
				t.fail(e)
				return
			}
		}
	}
}

// Use only validated lengths as allocation hints. The actual message
// boundary and the usual response decoder remain authoritative.
func replyLayout(prefix []byte) (int, int) {
	m, err := DecodeMessage(prefix)
	if err != nil {
		return 0, 0
	}
	d := Decoder{B: m.Body}
	var n uint64
	switch {
	case m.Kind == Continuation:
		d.ID()
		total, offset := d.U64(), d.U64()
		n = d.V()
		if offset > total || n > total-offset {
			return 0, 0
		}
	case m.Kind == Response && (m.Opcode == objectGet || m.Opcode == objectGetRange):
		status := d.V()
		if status != 200 && status != 206 {
			return 0, 0
		}
		d.Blob() // response headers
		info := readObjectInfo(&d)
		n = info.Length
		if m.Opcode == objectGetRange {
			d.U64()
			n = d.U64()
			if d.U64() != info.Length {
				return 0, 0
			}
		}
		if d.U8() != 0 || d.U64() != n || d.V() != n {
			return 0, 0
		}
	default:
		return 0, 0
	}
	if d.Err != nil || n > transferChunk || int(n) <= len(d.B) {
		return 0, 0
	}
	return len(prefix) - len(d.B), int(n) - len(d.B)
}

// Only owned bytes may escape the reader's reusable prefix.
func (t *objectTransport) readReply(r io.Reader, prefix []byte) (Message, error) {
	// Datagram reassembly already owns a complete immutable frame.
	if buf, ok := r.(*udpwire.Frame); ok {
		defer buf.Credit.Release()
		return DecodeMessage(buf.Bytes())
	}
	n, err := io.ReadFull(r, prefix)
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return DecodeMessage(bytes.Clone(prefix[:n]))
	}
	if err != nil {
		return Message{}, err
	}
	start, remaining := replyLayout(prefix)
	if t != nil && remaining > 0 && prefix[1] == Response {
		m, _ := DecodeMessage(prefix)
		if m.Opcode == objectGetRange {
			if handled, err := t.readRangeInto(m, r, prefix[start:], remaining); handled {
				if err != nil {
					return Message{}, err
				}
				return DecodeMessage(bytes.Clone(prefix[:start]))
			}
		}
	}
	buf := bytes.NewBuffer(make([]byte, 0, len(prefix)+remaining+bytes.MinRead))
	buf.Write(prefix)
	if _, err := buf.ReadFrom(r); err != nil {
		return Message{}, err
	}
	return DecodeMessage(buf.Bytes())
}

func (t *objectTransport) readLoop() {
	defer t.fail(ErrClosed)
	var prefix [128]byte
	for {
		kind, reader, e := t.conn.NextReader()
		if e != nil {
			t.fail(e)
			return
		}
		if kind != websocket.BinaryMessage {
			t.fail(ErrProtocol)
			return
		}
		m, e := t.readReply(reader, prefix[:])
		if e != nil {
			t.fail(e)
			return
		}
		if m.Kind == Push {
			if m.Opcode == 0x0003 {
				if t.goAway != nil {
					if err := t.goAway(m); err != nil {
						t.fail(err)
						return
					}
				}
				t.fail(ErrClosed)
				return
			}
			if m.Opcode == DurabilityNotice {
				if t.subscriptionClient != nil {
					if err := t.subscriptionClient.observeDurability(t, m.Body); err != nil {
						t.fail(err)
						return
					}
				}
				continue
			}
			if m.Opcode == ObjectUpdateMessage || m.Opcode == SubscriptionMoved {
				if t.subscriptionClient != nil {
					if e = t.subscriptionClient.receiveSubscription(t, m); e != nil {
						t.fail(e)
						return
					}
				}
				continue
			}
			continue
		}
		if m.Kind == Continuation {
			d := Decoder{B: m.Body}
			id := d.ID()
			if d.Err != nil {
				t.fail(ErrProtocol)
				return
			}
			t.queueReply(id, m)
			continue
		}
		if m.Kind != Response {
			t.fail(ErrProtocol)
			return
		}
		t.queueReply(m.ID, m)
	}
}

// A complete response goes directly to its caller. Only a continuation
// needs an independent consumer: a slow sink must never stall socket reads.
func (t *objectTransport) queueReply(id ID, m Message) {
	t.mu.Lock()
	p := t.pending[id]
	t.mu.Unlock()
	if p == nil {
		if m.Kind == Response {
			if err := t.receiveConnectionError(m); err != nil {
				t.fail(err)
			}
		}
		return
	}
	p.deliveryMu.Lock()
	defer p.deliveryMu.Unlock()
	if p.deliveryClosed {
		return
	}
	budgetContext := p.context
	if budgetContext == nil {
		budgetContext = context.Background()
	}
	credit, budgetErr := reserveSDKMemory(budgetContext, receiveMemory, uint64(cap(m.Body)+256), false)
	if budgetErr == nil {
		t.mu.Lock()
		if t.pending[id] != p {
			t.mu.Unlock()
			credit.Release()
			return
		}
		if p.messageReady == nil {
			if m.Kind == Response {
				delete(t.pending, id)
				t.mu.Unlock()
				if !t.deliverReply(p, m, credit) {
					credit.Release()
				}
				return
			}
			ctx, stop := context.WithCancel(budgetContext)
			p.stopDelivery = stop
			p.messageReady = make(chan struct{}, 1)
			go t.requestReplies(ctx, id, p)
		}
		// The shared byte budget is the bound, not a scheduler-sensitive
		// four-frame limit. One slow sink never blocks the socket reader.
		queued := &queuedReply{message: m, credit: credit}
		if p.messageTail == nil {
			p.messageHead = queued
		} else {
			p.messageTail.next = queued
		}
		p.messageTail = queued
		if m.Kind == Response {
			p.terminalQueued.Store(true)
		}
		t.mu.Unlock()
		select {
		case p.messageReady <- struct{}{}:
		default:
		}
		return
	}
	{
		p.deliveryClosed = true
		if p.stopDelivery != nil {
			p.stopDelivery()
		}
		t.mu.Lock()
		if t.pending[id] == p {
			delete(t.pending, id)
			p.reply <- wireReply{err: &incomingTransferError{Cause: ErrWouldBlock}}
		}
		t.mu.Unlock()
		cancel := Encoder{}
		cancel.ID(id)
		_ = t.enqueue(context.Background(), outboundObject{message: Message{Kind: FireAndForget, Opcode: 7, ID: NewRequestID(), Body: cancel.B}}, false)
	}
}

// popReply returns one FIFO frame while releasing its queue node. The frame
// credit moves to the consumer and remains live through sink/codec processing.
func (p *pendingObject) popReply() *queuedReply {
	p.deliveryMu.Lock()
	defer p.deliveryMu.Unlock()
	q := p.messageHead
	if q != nil {
		p.messageHead = q.next
		q.next = nil
		if p.messageHead == nil {
			p.messageTail = nil
		}
	}
	return q
}
func (p *pendingObject) discardReplies() {
	p.deliveryMu.Lock()
	defer p.deliveryMu.Unlock()
	p.deliveryClosed = true
	for p.messageHead != nil {
		q := p.messageHead
		p.messageHead = q.next
		q.credit.Release()
	}
	p.messageTail = nil
}
func (t *objectTransport) requestReplies(ctx context.Context, id ID, p *pendingObject) {
	defer p.discardReplies()
	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-t.done:
			if !p.terminalQueued.Load() {
				return
			}
		default:
		}
		queued := p.popReply()
		if queued == nil {
			select {
			case <-ctx.Done():
				return
			case <-t.done:
				if !p.terminalQueued.Load() {
					return
				}
			case <-p.messageReady:
			}
			continue
		}
		m := queued.message
		if m.Kind == Continuation {
			err := p.streamMessage(m)
			queued.credit.Release()
			if err != nil {
				// An invalid stream frame takes precedence over a later queued
				// terminal response. Deliver its error even if EOF has already
				// left this pending request to its delivery worker.
				t.mu.Lock()
				if t.pending[id] == p {
					delete(t.pending, id)
					p.reply <- wireReply{err: err}
				}
				t.mu.Unlock()
				t.fail(err)
				return
			}
		} else {
			if !t.completeReply(p, m, queued.credit) {
				queued.credit.Release()
			}
			return
		}
	}
}

func (t *objectTransport) completeReply(p *pendingObject, m Message, credit *sdkCredit) bool {
	t.mu.Lock()
	if t.pending[m.ID] != p {
		t.mu.Unlock()
		return false
	}
	delete(t.pending, m.ID)
	t.mu.Unlock()
	return t.deliverReply(p, m, credit)
}

func (t *objectTransport) deliverReply(p *pendingObject, m Message, credit *sdkCredit) bool {
	if p.opcode != m.Opcode {
		p.reply <- wireReply{err: ErrProtocol}
		t.fail(ErrProtocol)
		return false
	}
	r, e := decodeWireReply(m)
	r.source = t
	if e == nil && r.status >= 300 {
		e = &StatusError{Status: r.status, Message: responseDetail(r.headers), RequestID: m.ID, Headers: r.headers}
	}
	t.finishConnectionRequest(m.ID, r, e)
	p.streamMu.Lock()
	if p.canceled {
		p.streamMu.Unlock()
		return false
	}
	if e == nil && p.upload && !p.uploadFinished.Load() {
		e = ErrProtocol
	}
	if e == nil && p.transfer != nil {
		if !p.transfer.ended {
			e = ErrProtocol
		} else {
			r.transfer = p.transfer
			p.transfer = nil
		}
	}
	if e == nil {
		r.credit = credit
	}
	r.err = e
	p.completed.Store(true)
	p.reply <- r
	p.streamMu.Unlock()
	return e == nil
}
func decodeWireReply(m Message) (wireReply, error) {
	d := Decoder{B: m.Body}
	status := d.V()
	if status < 100 || status > 599 {
		return wireReply{}, ErrProtocol
	}
	h := Decoder{B: d.Blob()}
	var headers map[uint64][]byte
	n := h.Count(64)
	if n > 0 {
		headers = make(map[uint64][]byte, n)
	}
	for ; n > 0; n-- {
		tag := h.V()
		value := h.Blob()
		if _, exists := headers[tag]; exists {
			return wireReply{}, ErrProtocol
		}
		headers[tag] = value
	}
	if h.Done() != nil || d.Err != nil {
		return wireReply{}, ErrProtocol
	}
	return wireReply{status: int(status), headers: headers, result: d.B}, nil
}
func responseDetail(headers map[uint64][]byte) string {
	if b, ok := headers[3]; ok {
		d := Decoder{B: b}
		s := d.Text()
		if d.Done() == nil {
			return s
		}
	}
	return "request rejected"
}

type uploadError struct{ Cause error }

func (e *uploadError) Error() string { return e.Cause.Error() }
func (e *uploadError) Unwrap() error { return e.Cause }

// One envelope, operation header and immutable payload form one message.
// TLS and custom connections retain Gorilla's writer and control handling.
func (out *outboundObject) writeTo(conn frames.Conn) error {
	var size, replacement []byte
	if out.tail != nil {
		size = out.tail.size[:out.tail.n]
		replacement = out.tail.replacement
	}
	if udp, ok := conn.(*udpwire.Session); ok {
		header := out.message.header()
		return udp.WriteParts(header[:], out.message.Body, out.payload, size, replacement)
	}
	ws := conn.(*websocket.Conn)
	if socket, ok := ws.UnderlyingConn().(*wsframe.Conn); ok {
		header := out.message.header()
		return socket.Binary(header[:], out.message.Body, out.payload, size, replacement)
	}
	w, err := ws.NextWriter(websocket.BinaryMessage)
	if err != nil {
		return err
	}
	header := out.message.header()
	for _, part := range [][]byte{header[:], out.message.Body, out.payload, size, replacement} {
		if len(part) > 0 {
			if _, err = w.Write(part); err != nil {
				return err
			}
		}
	}
	return w.Close()
}
