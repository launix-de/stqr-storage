// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"io"
	"sync"
)

// GetRangeInto reads at most len(dst) bytes. Discard tentative bytes on error.
// The caller may reuse dst as soon as the operation returns.
func (c *Client) GetRangeInto(ctx context.Context, id ObjectID, off uint64, dst []byte) (int, ObjectInfo, error) {
	target := &rangeTarget{data: dst}
	info, err := c.GetRangeTo(ctx, id, off, uint64(len(dst)), target)
	return target.n, info, err
}

type rangeTarget struct {
	data   []byte
	n      int
	direct bool
}

func (b *rangeTarget) Write(p []byte) (int, error) {
	if len(p) > len(b.data)-b.n {
		return 0, ErrProtocol
	}
	n := copy(b.data[b.n:], p)
	b.n += n
	return n, nil
}

var rangeScratch = sync.Pool{New: func() any { return new([64 << 10]byte) }}

// A clean WebSocket message boundary before the declared payload ends
// is a protocol error. Preserve actual socket failures for normal retries.
func readRangePart(r io.Reader, dst []byte) error {
	_, err := io.ReadFull(r, dst)
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return ErrProtocol
	}
	return err
}

// Only the built-in slice target may run on the connection reader. Leave
// arbitrary sinks and streams on their usual delivery paths.
func (t *objectTransport) readRangeInto(m Message, r io.Reader, first []byte, left int) (bool, error) {
	t.mu.Lock()
	p := t.pending[m.ID]
	if p == nil || p.opcode != objectGetRange || p.messageReady != nil {
		t.mu.Unlock()
		return false, nil
	}
	sink, ok := p.sink.(*observedSink)
	t.mu.Unlock()
	if !ok {
		return false, nil
	}
	b, ok := sink.dst.(*rangeTarget)
	if !ok {
		return false, nil
	}
	p.streamMu.Lock()
	if p.canceled || b.n != 0 || len(first)+left > len(b.data) {
		p.streamMu.Unlock()
		return false, nil
	}
	dst := b.data[:len(first)+left]
	copy(dst, first)
	rest := dst[len(first):]
	if p.context.Done() == nil {
		err := readRangePart(r, rest)
		p.streamMu.Unlock()
		if err != nil {
			return true, err
		}
	} else {
		p.streamMu.Unlock()
		// Never wait on the network with a cancellable caller's memory borrowed.
		tmp := rangeScratch.Get().(*[64 << 10]byte)
		defer rangeScratch.Put(tmp)
		for len(rest) > 0 {
			n := min(len(rest), len(tmp))
			if err := readRangePart(r, tmp[:n]); err != nil {
				return true, err
			}
			p.streamMu.Lock()
			if !p.canceled {
				copy(rest, tmp[:n])
			}
			p.streamMu.Unlock()
			rest = rest[n:]
		}
	}
	// The length hint cannot establish a WebSocket message boundary.
	// Reuse the payload portion of the reader's prefix for the EOF probe.
	if len(first) == 0 {
		first = make([]byte, 1)
	}
	n, err := io.ReadFull(r, first[:1])
	if n != 0 {
		return true, ErrProtocol
	}
	if err != io.EOF {
		return true, err
	}
	p.streamMu.Lock()
	if !p.canceled {
		b.n = len(dst)
		b.direct = true
		sink.written.Store(uint64(len(dst)))
	}
	p.streamMu.Unlock()
	return true, nil
}
