// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"math"
	"sync"

	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

type httpMemoryKey struct{}

// Returned metadata/raw headers may outlive the function which allocated them.
// Their credits belong to the HTTP consumer, and remain charged until explicit
// release or handler completion. Parser scratch uses the SAME cumulative scope.
type httpRequestMemory struct {
	mu       sync.Mutex
	pool     *memorybudget.Pool
	scope    *memorybudget.Scope
	base     *memorybudget.Credit
	retained map[*memorybudget.Credit]struct{}
	closed   bool
}

func (s *Server) withHTTPMemory(ctx context.Context) (context.Context, func(), error) {
	_, _, limit := s.memoryLimits()
	return s.withConsumerMemory(ctx, limit)
}

// Background consumers have the same accounting/ownership mechanism, without
// pretending to be a client connection subject to the 10% connection ceiling.
func (s *Server) withNodeMemory(ctx context.Context) (context.Context, func(), error) {
	_, limit, _ := s.memoryLimits()
	return s.withConsumerMemory(ctx, limit)
}

func (s *Server) withConsumerMemory(ctx context.Context, limit uint64) (context.Context, func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Value(httpMemoryKey{}) != nil {
		return ctx, func() {}, nil
	}
	pool := s.memoryBudgetPool()
	scope := pool.NewScope(limit)
	base, ok := pool.TryReserve(scope, 512)
	if !ok {
		return ctx, nil, fail(503, "HTTP working memory is busy; retry")
	}
	m := &httpRequestMemory{pool: pool, scope: scope, base: base}
	return context.WithValue(ctx, httpMemoryKey{}, m), m.Close, nil
}

func (m *httpRequestMemory) scratch(n uint64) (*memorybudget.Credit, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, false
	}
	return m.pool.TryReserve(m.scope, n)
}

// reserveHTTPMetadata is deliberately generic: format clients decide which
// metadata they retain, without teaching the object server their layout.
func reserveHTTPMetadata(ctx context.Context, n uint64) (func(), error) {
	m, _ := ctx.Value(httpMemoryKey{}).(*httpRequestMemory)
	if m == nil {
		return nil, fail(503, "HTTP memory scope is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Cover credit, closure and map-entry bookkeeping BEFORE allocation.
	if n > math.MaxUint64-128 {
		return nil, fail(503, "HTTP metadata memory is busy; retry")
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, fail(503, "HTTP request is closed")
	}
	credit, ok := m.pool.TryReserve(m.scope, n+128)
	if !ok {
		m.mu.Unlock()
		return nil, fail(503, "HTTP metadata memory is busy; retry")
	}
	if m.retained == nil {
		m.retained = make(map[*memorybudget.Credit]struct{})
	}
	m.retained[credit] = struct{}{}
	m.mu.Unlock()
	return func() {
		m.mu.Lock()
		delete(m.retained, credit)
		m.mu.Unlock()
		credit.Release()
	}, nil
}

func (m *httpRequestMemory) Close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	retained := m.retained
	m.retained = nil
	base := m.base
	m.base = nil
	m.mu.Unlock()
	for credit := range retained {
		credit.Release()
	}
	if base != nil {
		base.Release()
	}
}
