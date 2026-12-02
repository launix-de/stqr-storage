// SPDX-License-Identifier: GPL-3.0-only
// Package memorybudget accounts application-owned bytes across one node and
// its connection scopes. Virtual mapping size is not resident owned memory.
// Reserve may wait and must only be called before taking storage/publication
// guards; code holding such guards uses TryReserve and retries after unwinding.
package memorybudget

import (
	"container/list"
	"context"
	"errors"
	"sync"
)

var ErrTooLarge = errors.New("memorybudget: reservation exceeds current limit")
var ErrScope = errors.New("memorybudget: scope belongs to another pool")

// Pool is a finite node-wide byte pool. Zero means no capacity, not unlimited.
// Charges must include bookkeeping/scratch retained by the caller, not only
// payload. A pool never frees allocations or starts persistence on pressure.
type Pool struct {
	mu          sync.Mutex
	used, limit uint64
	waiters     list.List
}

// Scope adds a connection bound inside the same atomic node admission.
type Scope struct {
	pool        *Pool
	used, limit uint64
}

// Credit follows an allocation's lifetime. Transfer/Detach move its connection
// ownership without releasing the node charge. Release is safe to repeat.
type Credit struct {
	pool     *Pool
	scope    *Scope
	bytes    uint64
	released bool
}
type waiter struct {
	scope  *Scope
	bytes  uint64
	ready  chan struct{}
	item   *list.Element
	credit *Credit
	err    error
}

func New(limit uint64) *Pool                 { return &Pool{limit: limit} }
func (p *Pool) NewScope(limit uint64) *Scope { return &Scope{pool: p, limit: limit} }
func fits(used, limit, n uint64) bool        { return used <= limit && n <= limit-used }
func (p *Pool) valid(scope *Scope) bool      { return scope == nil || scope.pool == p }
func (p *Pool) possible(scope *Scope, n uint64) bool {
	return n <= p.limit && (scope == nil || n <= scope.limit)
}
func (p *Pool) scopeFits(scope *Scope, n uint64) bool {
	return scope == nil || fits(scope.used, scope.limit, n)
}
func (p *Pool) charge(scope *Scope, n uint64) *Credit {
	p.used += n
	if scope != nil {
		scope.used += n
	}
	return &Credit{pool: p, scope: scope, bytes: n}
}

// waitingPriority preserves FIFO for requests able to use their scope. A full
// connection cannot block all other connections, but a large node waiter is
// allowed to accumulate capacity rather than being starved by tiny arrivals.
func (p *Pool) waitingPriority(scope *Scope) bool {
	for e := p.waiters.Front(); e != nil; e = e.Next() {
		w := e.Value.(*waiter)
		if w.scope == scope || p.scopeFits(w.scope, w.bytes) {
			return true
		}
	}
	return false
}
func (p *Pool) TryReserve(scope *Scope, n uint64) (*Credit, bool) {
	return p.TryReserveFloor(scope, n, 0)
}

// TryReserveFloor atomically preserves minFree node bytes for transient/control
// work. The caller chooses its retained-cache headroom; scope limits and queued
// waiter priority are identical to TryReserve. This method never waits.
func (p *Pool) TryReserveFloor(scope *Scope, n, minFree uint64) (*Credit, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.valid(scope) || !p.possible(scope, n) || !p.scopeFits(scope, n) || (minFree > p.limit || !fits(p.used, p.limit-minFree, n)) || n > 0 && p.waitingPriority(scope) {
		return nil, false
	}
	return p.charge(scope, n), true
}
func (p *Pool) finish(w *waiter, c *Credit, err error) {
	p.waiters.Remove(w.item)
	w.item = nil
	w.credit, w.err = c, err
	close(w.ready)
}
func (p *Pool) grant() {
	nodeBlocked := false
	for e := p.waiters.Front(); e != nil; {
		next := e.Next()
		w := e.Value.(*waiter)
		if !p.possible(w.scope, w.bytes) {
			p.finish(w, nil, ErrTooLarge)
		} else if !nodeBlocked && p.scopeFits(w.scope, w.bytes) {
			if !fits(p.used, p.limit, w.bytes) {
				// Keep scanning so a shrinking limit also rejects later
				// impossible waiters; do not let later small grants starve
				// the first scope-ready request waiting for node capacity.
				nodeBlocked = true
			} else {
				p.finish(w, p.charge(w.scope, w.bytes), nil)
			}
		}
		e = next
	}
}
func (p *Pool) Reserve(ctx context.Context, scope *Scope, n uint64) (*Credit, error) {
	if ctx == nil {
		return nil, errors.New("memorybudget: nil context")
	}
	p.mu.Lock()
	if err := ctx.Err(); err != nil {
		p.mu.Unlock()
		return nil, err
	}
	if !p.valid(scope) {
		p.mu.Unlock()
		return nil, ErrScope
	}
	if !p.possible(scope, n) {
		p.mu.Unlock()
		return nil, ErrTooLarge
	}
	w := &waiter{scope: scope, bytes: n, ready: make(chan struct{})}
	w.item = p.waiters.PushBack(w)
	p.grant()
	p.mu.Unlock()
	select {
	case <-w.ready:
		if err := ctx.Err(); err != nil {
			if w.credit != nil {
				w.credit.Release()
			}
			return nil, err
		}
		return w.credit, w.err
	case <-ctx.Done():
		p.mu.Lock()
		if w.item != nil {
			p.waiters.Remove(w.item)
			w.item = nil
			p.grant()
		}
		credit := w.credit
		p.mu.Unlock()
		if credit != nil {
			credit.Release()
		}
		return nil, ctx.Err()
	}
}
func (p *Pool) SetLimit(limit uint64)   { p.mu.Lock(); p.limit = limit; p.grant(); p.mu.Unlock() }
func (p *Pool) Usage() (uint64, uint64) { p.mu.Lock(); defer p.mu.Unlock(); return p.used, p.limit }
func (s *Scope) SetLimit(limit uint64) {
	s.pool.mu.Lock()
	s.limit = limit
	s.pool.grant()
	s.pool.mu.Unlock()
}
func (s *Scope) Usage() (uint64, uint64) {
	s.pool.mu.Lock()
	defer s.pool.mu.Unlock()
	return s.used, s.limit
}
func (c *Credit) Bytes() uint64 {
	if c == nil {
		return 0
	}
	return c.bytes
}
func (c *Credit) Release() {
	if c == nil {
		return
	}
	p := c.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	if c.released {
		return
	}
	c.released = true
	p.used -= c.bytes
	if c.scope != nil {
		c.scope.used -= c.bytes
	}
	p.grant()
}

// Transfer is nonblocking. A foreign/full scope leaves the original charge
// unchanged. nil detaches transient connection ownership into node ownership.
func (c *Credit) Transfer(scope *Scope) bool {
	if c == nil {
		return false
	}
	p := c.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	if c.released || !p.valid(scope) {
		return false
	}
	if c.scope == scope {
		return true
	}
	if !p.scopeFits(scope, c.bytes) {
		return false
	}
	if c.scope != nil {
		c.scope.used -= c.bytes
	}
	if scope != nil {
		scope.used += c.bytes
	}
	c.scope = scope
	p.grant()
	return true
}
func (c *Credit) Detach() {
	if c != nil {
		c.Transfer(nil)
	}
}
