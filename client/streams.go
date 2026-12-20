// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"math"
	"sync/atomic"

	"github.com/launix-de/stqr-storage/internal/transfer"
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
	credit             *sdkCredit
	sink               io.Writer
	memory             *bytes.Buffer
	length, next, part uint64
	digest             [32]byte
	hash               hash.Hash
	ended              bool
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

type payloadEncodingKey struct{}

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
	if p.opcode != objectGet && p.opcode != objectGetRange && p.opcode != ObjectSubscribe && p.opcode != ObjectInvalidate && p.opcode != ObjectShare {
		return ErrProtocol
	}
	switch m.Opcode {
	case 13:
		if p.transfer != nil {
			return ErrProtocol
		}
		total := d.U64()
		var digest [32]byte
		if t.capabilities&CapabilityDigestTrailer == 0 {
			copy(digest[:], d.Take(32))
		}
		if d.Bool() {
			readObjectInfo(&d)
		}
		if d.Bool() {
			d.U64()
			d.U64()
			d.U64()
		}
		if d.Done() != nil || total > math.MaxInt64 {
			return ErrProtocol
		}
		s := &incomingTransfer{length: total, digest: digest, hash: transfer.New(t.capabilities&CapabilityRawTransfer != 0)}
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
	case 5:
		part, offset := d.U64(), d.U64()
		data := d.Blob()
		s := p.transfer
		if d.Done() != nil || s == nil || s.ended || len(data) > transferChunk || part != s.part || offset != s.next || uint64(len(data)) > s.length-s.next {
			return ErrProtocol
		}
		dst := s.sink
		if n, e := dst.Write(data); e != nil || n != len(data) {
			if e == nil {
				e = io.ErrShortWrite
			}
			return &incomingTransferError{Cause: e}
		}
		if s.hash != nil {
			s.hash.Write(data)
		}
		s.next += uint64(len(data))
		s.part++
	case 6:
		length := d.U64()
		digest := d.Take(32)
		s := p.transfer
		if d.Done() != nil || s == nil || s.ended || length != s.length || s.next != s.length || t.capabilities&CapabilityDigestTrailer == 0 && !equalBytes(digest, s.digest[:]) || transfer.Finish(s.hash) != [32]byte(digest) {
			return ErrProtocol
		}
		copy(s.digest[:], digest)
		s.ended = true
	default:
		return ErrProtocol
	}
	return nil
}
func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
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
	digest [32]byte
	inline []byte
	source *replaySource
	hashed bool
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
		credit, err := reserveSDKMemory(ctx, compatibilityMemory, 2*length+128, true)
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
func (p *preparedPayload) ensureDigest(ctx context.Context) error {
	if p.source == nil || p.hashed {
		return nil
	}
	if _, err := p.source.Seek(0, io.SeekStart); err != nil {
		return err
	}
	scratch, err := reserveSDKMemory(ctx, uploadScratchMemory, 64<<10, true)
	if err != nil {
		return err
	}
	defer scratch.Release()
	h := sha256.New()
	n, err := io.CopyBuffer(h, io.LimitReader(contextReader{ctx, p.source}, int64(p.length)), make([]byte, 64<<10))
	if err != nil {
		return err
	}
	if uint64(n) != p.length {
		return io.ErrUnexpectedEOF
	}
	copy(p.digest[:], h.Sum(nil))
	p.hashed = true
	return nil
}

func (p *preparedPayload) encode(e *Encoder) { p.encodeFor(e, false) }
func (p *preparedPayload) encodeFor(e *Encoder, trailer bool) {
	if p.source != nil {
		if trailer {
			e.U8(2)
		} else {
			e.U8(1)
		}
	} else {
		e.U8(0)
	}
	e.U64(p.length)
	if !trailer || p.source == nil {
		e.B = append(e.B, p.digest[:]...)
	}
	e.Blob(p.inline)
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
		buffer := make([]byte, transferChunk)
		streamHash := transfer.New(t.capabilities&CapabilityRawTransfer != 0)
		var off, part uint64
		for off < p.length {
			if pending.completed.Load() {
				return errEarlyReply
			}
			n := min(uint64(len(buffer)), p.length-off)
			if _, e := io.ReadFull(contextReader{ctx, p.source}, buffer[:n]); e != nil {
				return e
			}
			if streamHash != nil {
				streamHash.Write(buffer[:n])
			}
			frameCredit, err := reserveSDKMemory(ctx, wireMemory, 2*(n+128), true)
			if err != nil {
				return err
			}
			e := Encoder{}
			e.ID(id)
			e.U64(part)
			e.U64(off)
			e.Blob(buffer[:n])
			if err := t.enqueue(ctx, outboundObject{credit: frameCredit, message: Message{Kind: FireAndForget, Opcode: 5, ID: NewRequestID(), Body: e.B}, parent: id}, true); err != nil {
				select {
				case <-t.done:
					return errEarlyReply
				default:
					return err
				}
			}
			off += n
			part++
		}
		end := Encoder{}
		end.ID(id)
		end.U64(p.length)
		sum := transfer.Finish(streamHash)
		end.B = append(end.B, sum[:]...)
		return t.enqueue(ctx, outboundObject{message: Message{Kind: FireAndForget, Opcode: 6, ID: NewRequestID(), Body: end.B}, parent: id}, true)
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
	base := append([]byte(nil), e.B...)
	p.encode(&e)
	if len(e.B) > MaxMessage-20 {
		return AppendResult{}, ErrTooLarge
	}
	ctx = context.WithValue(ctx, payloadEncodingKey{}, func(m Message, t *objectTransport) (Message, error) {
		trailer := t.capabilities&CapabilityDigestTrailer != 0
		if p.source == nil {
			p.digest = transfer.Sum(p.inline, t.capabilities&CapabilityRawTransfer != 0)
		} else if !trailer {
			if err := p.ensureDigest(ctx); err != nil {
				return m, err
			}
		}
		rebuilt := Encoder{B: append([]byte(nil), base...)}
		p.encodeFor(&rebuilt, trailer)
		if len(rebuilt.B) > MaxMessage-20 {
			return m, ErrTooLarge
		}
		m.Body = rebuilt.B
		return m, nil
	})
	r, err := c.do(withAccepted(ctx, opt.Accepted), opcode, e.B, opt.RequestID, true, p.uploader())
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
