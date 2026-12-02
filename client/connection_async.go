// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// ConnectionSync fences earlier messages on one directly connected owner.
// Its counters describe volatile receive progress, never object versions.
const ConnectionSync uint16 = 0x0122
const CapabilityConnectionSync uint64 = 1 << 19

type connectionSubmission struct {
	credit          *sdkCredit
	sequence        uint64
	noAck, accepted bool
	acknowledged    bool
	message         Message // routing reference only; payload ownership stays with send queue
	err             error
}

func (t *objectTransport) forgetConnectionWriteLocked(id ID) {
	if work := t.connectionWrites[id]; work != nil {
		work.credit.Release()
		delete(t.connectionWrites, id)
	}
}
func (t *objectTransport) forgetConnectionWrites() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for id := range t.connectionWrites {
		t.forgetConnectionWriteLocked(id)
	}
}

type connectionReceipt struct {
	mark      CommitMark
	sequence  uint64
	confirmed bool
}

type connectionCut struct {
	sequence, readSequence uint64
	captured               bool
}
type connectionCutKey struct{}

func (c *Client) rememberConnection(t *objectTransport) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	if c.connectionTransports == nil {
		c.connectionTransports = map[*objectTransport]struct{}{}
	}
	c.connectionTransports[t] = struct{}{}
	c.mu.Unlock()
}
func (t *objectTransport) recordConnectionReceiptLocked(mark CommitMark, confirmed bool) {
	if t.connectionReceipts == nil {
		t.connectionReceipts = map[ID]connectionReceipt{}
	}
	old := t.connectionReceipts[mark.Boot]
	if len(t.connectionReceipts) >= 1024 && old.mark.Sequence == 0 {
		t.connectionReceiptErr = ErrFull
		return
	}
	if mark.Sequence < old.mark.Sequence {
		mark, confirmed = old.mark, old.confirmed
	} else if mark.Sequence == old.mark.Sequence {
		confirmed = confirmed || old.confirmed
	}
	t.connectionReceipts[mark.Boot] = connectionReceipt{mark: mark, sequence: t.connectionSequence, confirmed: confirmed}
}

func (t *objectTransport) noteConnectionDependency(mark CommitMark) {
	t.mu.Lock()
	t.connectionSequence++
	t.connectionReadSequence = t.connectionSequence
	if t.connectionBoot == (ID{}) {
		t.connectionBoot = mark.Boot
	}
	t.recordConnectionReceiptLocked(mark, false)
	if t.subscriptionClient != nil {
		t.subscriptionClient.rememberConnection(t)
	}
	t.mu.Unlock()
}

// enqueueOperation establishes a local send cut before starting any wait. A
// connection fence and a concurrent submission cannot pass one another between
// recording outstanding work and enqueueing its frame.
func (t *objectTransport) enqueueOperation(ctx context.Context, m Message, mutation bool) error {
	if t.capabilities&CapabilityConnectionSync == 0 {
		return t.enqueue(ctx, outboundObject{message: m}, false)
	}
	t.submitMu.Lock()
	defer t.submitMu.Unlock()
	var tracked *connectionSubmission
	t.mu.Lock()
	if mutation {
		if t.connectionWrites == nil {
			t.connectionWrites = map[ID]*connectionSubmission{}
		}
		if existing := t.connectionWrites[m.ID]; existing != nil && existing.noAck {
			t.mu.Unlock()
			return ErrWouldBlock
		}
		receiptCredit, creditErr := reserveSDKMemory(ctx, receiptMemory, 256, false)
		if creditErr != nil {
			t.mu.Unlock()
			return ErrWouldBlock
		}
		t.forgetConnectionWriteLocked(m.ID)
		t.connectionSequence++
		ref := m
		ref.Body = append([]byte(nil), m.Body[:min(80, len(m.Body))]...)
		// ObjectAccepted's inner opcode is needed only to learn an error's map patch.
		if m.Opcode == ObjectAccepted && len(m.Body) >= 82 {
			ref.Opcode = uint16(m.Body[80]) | uint16(m.Body[81])<<8
		}
		tracked = &connectionSubmission{credit: receiptCredit, sequence: t.connectionSequence, noAck: m.Kind == FireAndForget, accepted: m.Opcode == ObjectAccepted || m.Opcode == ObjectReference, message: ref}
		t.connectionWrites[m.ID] = tracked
	}
	if cut, _ := ctx.Value(connectionCutKey{}).(*connectionCut); cut != nil && !cut.captured && m.Opcode == ConnectionSync {
		cut.sequence = t.connectionSequence
		cut.readSequence = t.connectionReadSequence
		cut.captured = true
	}
	t.mu.Unlock()
	if mutation && t.subscriptionClient != nil {
		t.subscriptionClient.rememberConnection(t)
	}
	if err := t.enqueue(ctx, outboundObject{message: m}, true); err != nil {
		if tracked != nil {
			t.mu.Lock()
			if t.connectionWrites[m.ID] == tracked {
				t.forgetConnectionWriteLocked(m.ID)
			}
			t.mu.Unlock()
		}
		return err
	}
	return nil
}
func (t *objectTransport) finishConnectionRequest(id ID, r wireReply, err error) {
	if t.capabilities&CapabilityConnectionSync == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if work := t.connectionWrites[id]; work != nil && !work.noAck {
		receipt := r.headers[DurabilityHeader]
		confirmed := false
		if len(receipt) == 0 {
			receipt = r.headers[49]
			confirmed = len(receipt) != 0
		}
		if err != nil || !work.accepted && len(receipt) == 0 {
			t.forgetConnectionWriteLocked(id)
		} else if mark, decodeErr := DecodeCommitMark(receipt); decodeErr == nil {
			// Header 49 confirms only its own boot-qualified prefix. An
			// independent unacknowledged mutation still has an unknown outcome.
			if durable, err := DecodeCommitMark(r.headers[49]); err == nil && durable.Boot == mark.Boot && durable.Sequence >= mark.Sequence {
				mark, confirmed = durable, true
			}
			// Record the result before delivering it: EOF can race the caller receiving its ACK.
			work.acknowledged = true
			t.recordConnectionReceiptLocked(mark, confirmed)
			// The boot-qualified cumulative prefix replaces this individual
			// answered request. Retaining every ACK until an optional Sync
			// would exhaust receipt memory in otherwise healthy long sessions.
			t.forgetConnectionWriteLocked(id)
		}
	}
}
func (t *objectTransport) receiveConnectionError(m Message) error {
	t.mu.Lock()
	work := t.connectionWrites[m.ID]
	t.mu.Unlock()
	if work == nil || !work.noAck {
		return nil
	}
	if m.Opcode != ObjectAccepted {
		return ErrProtocol
	}
	reply, err := decodeWireReply(m)
	if err != nil {
		return err
	}
	if reply.status < 300 {
		return ErrProtocol
	} // no success ACK was requested
	failure := &StatusError{Status: reply.status, Message: responseDetail(reply.headers), RequestID: m.ID, Headers: reply.headers}
	if (reply.status == 301 || reply.status == 302) && t.subscriptionClient != nil {
		if err := t.subscriptionClient.learnRedirect(work.message, failure); err != nil {
			return err
		}
	}
	t.mu.Lock()
	if current := t.connectionWrites[m.ID]; current == work {
		work.err = failure
	}
	t.mu.Unlock()
	return nil
}
func (t *objectTransport) hasConnectionWork() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.connectionWrites) > 0 || len(t.connectionReceipts) > 0 || t.connectionReceiptErr != nil || t.connectionReadSequence > t.connectionReadSynced
}
func (t *objectTransport) syncConnection(ctx context.Context) error {
	// One caller owns this transport's captured cut while retrying. Waiting
	// callers retain their own cancellation/deadline instead of queueing on an
	// uninterruptible mutex behind a potentially indefinite owner outage.
	var done <-chan struct{}
	if t.subscriptionClient != nil {
		done = t.subscriptionClient.done
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if t.connectionSyncMu.TryLock() {
			break
		}
		if err := waitFenceRetry(ctx, done, time.Millisecond); err != nil {
			return err
		}
	}
	defer t.connectionSyncMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-done:
		return ErrClosed
	default:
	}
	if !t.hasConnectionWork() {
		return nil
	}
	// A new connection's receive cut cannot prove an old connection's writes.
	// Known accepted results retain their boot-qualified prefix; only explicit
	// Sync asks the owner to recover and certify that exact prefix.
	select {
	case <-t.done:
		return t.recoverDisconnectedFence(ctx, nil)
	default:
	}
	cut := &connectionCut{}
	message := Message{Kind: Request, Opcode: ConnectionSync, ID: NewRequestID()}
	var r wireReply
	var err error
	for backoff := 100 * time.Millisecond; ; backoff = min(backoff*2, 3*time.Second) {
		r, err = t.roundTrip(context.WithValue(ctx, connectionCutKey{}, cut), message, false, nil)
		if err == nil {
			break
		}
		r.close()
		// A deferred no-ACK mutation failure must be surfaced, not hidden by
		// retrying the fence. This path never resubmits mutations.
		if failure, reported := t.connectionFenceFailure(cut, err); reported {
			return failure
		}
		// A protocol/status/cancellation failure does not become an outage
		// merely because the same reply also closed its transport.
		if terminalFenceError(err) {
			return err
		}
		select {
		case <-t.done:
			return t.recoverDisconnectedFence(ctx, cut)
		default:
		}
		if !retryableFenceError(err) {
			return err
		}
		var done <-chan struct{}
		if t.subscriptionClient != nil {
			done = t.subscriptionClient.done
		}
		if err = waitFenceRetry(ctx, done, backoff); err != nil {
			return err
		}
	}
	defer r.close()
	t.mu.Lock()
	defer t.mu.Unlock()
	var first *connectionSubmission
	for _, work := range t.connectionWrites {
		if work.sequence <= cut.sequence && work.noAck && work.err != nil && (first == nil || work.sequence < first.sequence) {
			first = work
		}
	}
	d := Decoder{B: r.result}
	boot := d.ID()
	d.U64()
	if d.Done() != nil || boot == (ID{}) || t.connectionBoot != (ID{}) && boot != t.connectionBoot {
		return ErrProtocol
	}
	t.connectionBoot = boot
	for boot, receipt := range t.connectionReceipts {
		if receipt.sequence <= cut.sequence {
			delete(t.connectionReceipts, boot)
		}
	}
	for id, work := range t.connectionWrites {
		if work.sequence <= cut.sequence {
			t.forgetConnectionWriteLocked(id)
		}
	}
	if t.connectionReadSynced < cut.readSequence {
		t.connectionReadSynced = cut.readSequence
	}
	if first != nil {
		return first.err
	}
	return nil
}

// Preserve the existing deferred failure contract before considering a
// transient fence retry. Caller-visible mutation failures are never replayed.
func (t *objectTransport) connectionFenceFailure(cut *connectionCut, err error) (error, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var first *connectionSubmission
	for _, work := range t.connectionWrites {
		if work.sequence <= cut.sequence && work.noAck && work.err != nil && (first == nil || work.sequence < first.sequence) {
			first = work
		}
	}
	var status, prior *StatusError
	if errors.As(err, &status) && first != nil && errors.As(first.err, &prior) && status.Status == prior.Status && (status.Message == prior.Message || status.Message == fmt.Sprintf("request %s opcode %04x: %s", first.message.ID.String(), ObjectAccepted, prior.Message)) {
		for id, work := range t.connectionWrites {
			if work.sequence <= cut.sequence && work.noAck && work.err != nil {
				t.forgetConnectionWriteLocked(id)
			}
		}
		return first.err, true
	}
	return err, false
}

// A known receipt can recover an interrupted transport, not an explicit
// terminal failure of that transport. Inspect the latched cause even when no
// ConnectionSync frame can be sent on the already-dead socket.
func (t *objectTransport) recoverDisconnectedFence(ctx context.Context, cut *connectionCut) error {
	if cause := t.failure(); terminalFenceError(cause) {
		return cause
	}
	return t.syncDisconnectedCut(ctx, cut)
}

// syncDisconnected never retries mutations or equates readable data with
// durability. An unanswered/no-ACK mutation remains uncertain even when other
// accepted writes have recoverable receipts.
func (t *objectTransport) syncDisconnected(ctx context.Context) error {
	return t.syncDisconnectedCut(ctx, nil)
}
func (t *objectTransport) syncDisconnectedCut(ctx context.Context, requested *connectionCut) error {
	t.mu.Lock()
	if t.connectionReceiptErr != nil {
		err := t.connectionReceiptErr
		t.mu.Unlock()
		return err
	}
	cut, readCut := t.connectionSequence, t.connectionReadSequence
	if requested != nil && requested.captured {
		cut, readCut = requested.sequence, requested.readSequence
	}
	for id, work := range t.connectionWrites {
		if (requested == nil || !requested.captured || work.sequence <= cut) && !work.acknowledged {
			err := work.err
			if err == nil {
				err = &UnknownOutcomeError{RequestID: id, Cause: t.cause}
			}
			t.mu.Unlock()
			return err
		}
	}
	receipts := make([]connectionReceipt, 0, len(t.connectionReceipts))
	for _, receipt := range t.connectionReceipts {
		receipts = append(receipts, receipt)
	}
	owner := t.subscriptionClient
	if owner == nil || len(receipts) == 0 {
		err := &UnknownOutcomeError{Cause: t.cause}
		t.mu.Unlock()
		return err
	}
	t.mu.Unlock()
	for _, receipt := range receipts {
		if receipt.confirmed {
			continue
		}
		if err := owner.syncDurabilityPrefix(ctx, pendingDurability{receipt.mark, t.endpoint, t.node}); err != nil {
			return err
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for boot, receipt := range t.connectionReceipts {
		if receipt.sequence <= cut {
			delete(t.connectionReceipts, boot)
		}
	}
	for id, work := range t.connectionWrites {
		if work.sequence <= cut {
			t.forgetConnectionWriteLocked(id)
		}
	}
	if t.connectionReadSynced < readCut {
		t.connectionReadSynced = readCut
	}
	return nil
}

func (c *Client) syncConnections(ctx context.Context, except *objectTransport) error {
	c.mu.Lock()
	transports := make([]*objectTransport, 0, len(c.connectionTransports))
	for t := range c.connectionTransports {
		if t != except {
			transports = append(transports, t)
		}
	}
	c.mu.Unlock()
	sort.Slice(transports, func(i, j int) bool { return transports[i].endpoint < transports[j].endpoint })
	errs := make([]error, len(transports))
	var calls sync.WaitGroup
	for i, t := range transports {
		calls.Add(1)
		go func(i int, t *objectTransport) {
			defer calls.Done()
			errs[i] = t.syncConnection(ctx)
			// Retain failed/uncertain sockets, not every clean historical
			// transport. Admission and dependency observation use submitMu too.
			t.submitMu.Lock()
			t.mu.Lock()
			if len(t.connectionWrites) == 0 && len(t.connectionReceipts) == 0 && t.connectionReceiptErr == nil && t.connectionReadSequence <= t.connectionReadSynced {
				c.mu.Lock()
				delete(c.connectionTransports, t)
				c.mu.Unlock()
			}
			t.mu.Unlock()
			t.submitMu.Unlock()
		}(i, t)
	}
	calls.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// ConcurrentObjectRequests enables independent object bursts in format libraries.
func (c *Client) ConcurrentObjectRequests() bool {
	t, err := c.activeTransport()
	return err == nil && t != nil && t.capabilities&CapabilityConnectionSync != 0
}

// PutAsync submits an object write without an individual success ACK. Sync is
// the durability/error boundary. A later redirect/quota failure is returned by
// Sync with the original request identity. The caller may reuse data on return.
// Operations may complete out of order. Fence before submitting an overlapping
// dependent write or reading its result. Older peers retain acknowledged fallback.
func (c *Client) PutAsync(ctx context.Context, id ObjectID, data []byte, opt PutOptions) error {
	return c.putAsync(ctx, objectPut, id, 0, data, opt)
}
func (c *Client) PutRangeAsync(ctx context.Context, id ObjectID, off uint64, data []byte, opt PutOptions) error {
	return c.putAsync(ctx, objectPutRange, id, off, data, opt)
}
func (c *Client) putAsync(ctx context.Context, op uint16, id ObjectID, off uint64, data []byte, opt PutOptions) error {
	ctx = c.memoryContext(ctx)
	if err := c.ready(ctx); err != nil {
		return err
	}
	if uint64(len(data)) > ^uint64(0)-off {
		return ErrRange
	}
	if len(data) > transferChunk {
		opt.Accepted = true
		if op == objectPut {
			_, err := c.Put(ctx, id, data, opt)
			return err
		}
		_, err := c.PutRange(ctx, id, off, data, opt)
		return err
	}
	c.mu.Lock()
	maintenance := c.maintenance
	c.mu.Unlock()
	if maintenance != nil {
		opt.Accepted = true
		if op == objectPut {
			_, err := c.Put(ctx, id, data, opt)
			return err
		}
		_, err := c.PutRange(ctx, id, off, data, opt)
		return err
	}
	credit, err := reserveSDKMemory(ctx, compatibilityMemory, uint64(2*(len(data)+128)), true)
	if err != nil {
		return err
	}
	defer credit.Release()
	e := Encoder{}
	c.objectRef(&e, id)
	if op == objectPutRange {
		e.U64(off)
	}
	if err := encodePrecondition(&e, opt); err != nil {
		return err
	}
	e.U8(0)
	e.U64(uint64(len(data)))
	hash := sha256.Sum256(data)
	e.B = append(e.B, hash[:]...)
	e.Blob(data)
	request := opt.RequestID
	if request == (ID{}) {
		request = NewRequestID()
	}
	m := Message{Kind: Request, Opcode: op, ID: request, Body: e.B}
	if err := c.ensureRoute(ctx, m); err != nil {
		return err
	}
	endpoint, node, err := c.routeMessage(&m)
	if err != nil {
		return err
	}
	t, err := c.connectionFor(ctx, endpoint, node)
	if err != nil {
		return err
	}
	if t.capabilities&CapabilityConnectionSync == 0 {
		credit.Release() // fallback obtains its own compatibility allocation
		opt.Accepted = true
		opt.RequestID = request
		if op == objectPut {
			_, err = c.Put(ctx, id, data, opt)
		} else {
			_, err = c.PutRange(ctx, id, off, data, opt)
		}
		return err
	}
	m, _, err = outgoingMutation(withAccepted(ctx, true), t, m, true, nil)
	if err != nil {
		return err
	}
	m.Kind = FireAndForget
	return t.enqueueOperation(ctx, m, true)
}
