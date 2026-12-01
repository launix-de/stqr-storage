// SPDX-License-Identifier: GPL-3.0-only
package nbd

import (
	"context"
	"sync"
)

// One reader admits requests, and workers release their owned request/reply
// buffers only after writing the complete reply. Slow clients exert backpressure.
type requestBudget struct {
	mu               sync.Mutex
	changed          chan struct{}
	requests, limit  int
	bytes, byteLimit uint64
}

func newRequestBudget(opt Options) *requestBudget {
	if opt.MaxInFlightRequests <= 0 {
		opt.MaxInFlightRequests = 16
	}
	if opt.MaxInFlightBytes < 32<<20 {
		opt.MaxInFlightBytes = 32 << 20
	}
	return &requestBudget{changed: make(chan struct{}, 1), limit: opt.MaxInFlightRequests, byteLimit: opt.MaxInFlightBytes}
}
func (b *requestBudget) acquire(ctx context.Context, bytes uint64) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		b.mu.Lock()
		if b.requests < b.limit && bytes <= b.byteLimit-b.bytes {
			b.requests++
			b.bytes += bytes
			b.mu.Unlock()
			return nil
		}
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-b.changed:
		}
	}
}
func (b *requestBudget) release(bytes uint64) {
	b.mu.Lock()
	b.requests--
	b.bytes -= bytes
	b.mu.Unlock()
	select {
	case b.changed <- struct{}{}:
	default:
	}
}
