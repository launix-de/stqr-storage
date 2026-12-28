// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"sync/atomic"
)

const transferChunk = 1 << 20

var errEarlyReply = errors.New("client: upload stopped by terminal reply")

// A local receive failure is not a failed owner or a reconnect opportunity.
// Keep its origin explicit so memory/sink failures never replay reads forever.
type incomingTransferError struct{ Cause error }

func (e *incomingTransferError) Error() string { return "client: receive stream: " + e.Cause.Error() }
func (e *incomingTransferError) Unwrap() error { return e.Cause }

func (e *incomingTransferError) outcome(id RequestID, mutation bool) error {
	if mutation {
		// Closing a shared transport does not settle another request's write.
		return &UnknownOutcomeError{RequestID: id, Cause: e.Cause}
	}
	return e.Cause
}

type incomingTransfer struct {
	credit       *sdkCredit
	sink         io.Writer
	memory       *bytes.Buffer
	length, next uint64
	ended        bool
}

func (t *incomingTransfer) close() { t.credit.Release(); t.credit = nil; t.memory = nil; t.sink = nil }

type incomingSinkKey struct{}
type observedSink struct {
	ctx     context.Context
	dst     io.Writer
	written atomic.Uint64
}

func (s *observedSink) Write(p []byte) (int, error) {
	if err := s.ctx.Err(); err != nil {
		return 0, err
	}
	n, e := s.dst.Write(p)
	if n > 0 {
		s.written.Add(uint64(n))
	}
	return n, e
}
func partialStreamError(ctx context.Context, err error) error {
	if sink, ok := ctx.Value(incomingSinkKey{}).(*observedSink); ok && sink.written.Load() != 0 {
		return &incomingTransferError{Cause: err}
	}
	return nil
}

func (t *objectTransport) streamMessage(m Message) error {
	d := Decoder{B: m.Body}
	id := d.ID()
	if d.Err != nil {
		return ErrProtocol
	}
	t.mu.Lock()
	p := t.pending[id]
	t.mu.Unlock()
	if p == nil {
		return nil
	}
	p.streamMu.Lock()
	defer p.streamMu.Unlock()
	if p.canceled {
		return nil
	}
	if p.opcode != objectGet && p.opcode != objectGetRange && p.opcode != ObjectSubscribe && p.opcode != ObjectInvalidate {
		return ErrProtocol
	}
	total, offset := d.U64(), d.U64()
	data := d.Blob()
	if d.Done() != nil || p.opcode != m.Opcode || total > math.MaxInt64 || len(data) == 0 || len(data) > transferChunk || offset > total || uint64(len(data)) > total-offset {
		return ErrProtocol
	}
	if p.transfer == nil {
		if offset != 0 {
			return ErrProtocol
		}
		s := &incomingTransfer{length: total}
		if p.sink != nil {
			s.sink = p.sink
		} else {
			if total > maxBufferedObject {
				return &incomingTransferError{Cause: ErrTooLarge}
			}
			budgetContext := p.context
			if budgetContext == nil {
				budgetContext = context.Background()
			}
			credit, err := reserveSDKMemory(budgetContext, subscriptionMemory, total+128, false)
			if err != nil {
				return &incomingTransferError{Cause: err}
			}
			s.credit = credit
			s.memory = bytes.NewBuffer(make([]byte, 0, int(total)))
			s.sink = s.memory
		}
		p.transfer = s
	}
	s := p.transfer
	if s.length != total || s.ended || s.next != offset {
		return ErrProtocol
	}
	dst := s.sink
	if n, e := dst.Write(data); e != nil || n != len(data) {
		if e == nil {
			e = io.ErrShortWrite
		}
		return &incomingTransferError{Cause: e}
	}
	s.next += uint64(len(data))
	s.ended = s.next == s.length
	return nil
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(b []byte) (int, error) {
	if e := r.ctx.Err(); e != nil {
		return 0, e
	}
	return r.r.Read(b)
}

type preparedPayload struct {
	credit *sdkCredit
	length uint64
	inline []byte
	source *replaySource
}

func (p *preparedPayload) close() {
	if p.credit != nil {
		p.credit.Release()
		p.credit = nil
		p.inline = nil
	}
	if p.source != nil {
		_ = p.source.Close()
	}
}
func preparePayload(ctx context.Context, src io.Reader, length uint64) (*preparedPayload, error) {
	if length > math.MaxInt64 || length > 0 && src == nil {
		return nil, ErrRange
	}
	if length <= transferChunk {
		credit, err := reserveSDKMemory(ctx, compatibilityMemory, length+128, true)
		if err != nil {
			return nil, err
		}
		p := &preparedPayload{length: length, credit: credit, inline: make([]byte, int(length))}
		if length > 0 {
			if _, err = io.ReadFull(contextReader{ctx, src}, p.inline); err != nil {
				p.close()
				return nil, err
			}
		}
		return p, nil
	}
	source, err := newReplaySource(ctx, src, length)
	if err != nil {
		return nil, err
	}
	p := &preparedPayload{length: length, source: source}
	return p, nil
}
func (p *preparedPayload) encode(e *Encoder) {
	if p.source != nil {
		e.U8(StreamBody)
	} else {
		e.U8(0)
	}
	e.U64(p.length)
	e.V(uint64(len(p.inline)))
}
func (p *preparedPayload) uploader() uploadFunc {
	if p.source == nil {
		return nil
	}
	return func(ctx context.Context, t *objectTransport, pending *pendingObject, id ID) error {
		if _, e := p.source.Seek(0, io.SeekStart); e != nil {
			return e
		}
		scratch, err := reserveSDKMemory(ctx, uploadScratchMemory, transferChunk, true)
		if err != nil {
			return err
		}
		defer scratch.Release()

		var off uint64
		for off < p.length {
			if pending.completed.Load() {
				return errEarlyReply
			}
			n := min(uint64(transferChunk), p.length-off)
			buffer := make([]byte, n)
			if _, e := io.ReadFull(contextReader{ctx, p.source}, buffer[:n]); e != nil {
				return e
			}
			frameCredit, err := reserveSDKMemory(ctx, wireMemory, n+128, true)
			if err != nil {
				return err
			}
			e := Encoder{}
			e.ID(id)
			e.U64(p.length)
			e.U64(off)
			e.V(n)
			if err := t.enqueue(ctx, outboundObject{credit: frameCredit, payload: buffer, message: Message{Kind: Continuation, Opcode: pending.opcode, ID: NewRequestID(), Body: e.B}, parent: id, final: off+n == p.length}, true); err != nil {
				select {
				case <-t.done:
					return errEarlyReply
				default:
					return err
				}
			}
			off += n
		}
		return nil
	}
}
func (c *Client) writePayload(ctx context.Context, opcode uint16, id ObjectID, off uint64, src io.Reader, length uint64, opt MutationOptions) (AppendResult, error) {
	ctx = c.memoryContext(ctx)
	if e := c.ready(ctx); e != nil {
		return AppendResult{}, e
	}
	if opcode == objectPutRange && length > ^uint64(0)-off {
		return AppendResult{}, ErrRange
	}
	e := Encoder{}
	c.objectRef(&e, id)
	if opcode == objectPutRange {
		e.U64(off)
	}
	if err := encodePrecondition(&e, opt); err != nil {
		return AppendResult{}, err
	}
	p, err := preparePayload(ctx, src, length)
	if err != nil {
		return AppendResult{}, err
	}
	defer p.close()
	p.encode(&e)
	if len(e.B)+len(p.inline) > MaxMessage-20 {
		return AppendResult{}, ErrTooLarge
	}
	r, err := c.doPayload(withAccepted(ctx, opt.Accepted), opcode, e.B, p.inline, opt.RequestID, true, p.uploader())
	if err != nil {
		return AppendResult{}, err
	}
	defer r.close()
	d := Decoder{B: r.result}
	out := AppendResult{ObjectInfo: readObjectInfo(&d)}
	switch opcode {
	case objectAppend:
		out.StartOffset = d.U64()
	case objectPutRange:
		if offset, n, total := d.U64(), d.U64(), d.U64(); offset != off || n != length || total != out.Length {
			d.Err = ErrProtocol
		}
	}
	if d.Done() != nil {
		return AppendResult{}, ErrProtocol
	}
	if err := c.acceptObjectInfo(out.ObjectInfo); err != nil {
		return AppendResult{}, err
	}
	return out, nil
}
