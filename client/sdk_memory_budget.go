// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"sync"
)

// Compatibility allocations share one finite process-wide pool, including S3
// stores that are not backed by a Client. Reserve before allocating; never
// replace pressure with disk spilling. Caller-owned immutable seekers do not
// consume this pool. This limit is independent of a remote node's maxram.
var compatibilityMemory = memorybudget.New(64 << 20)

// Separate classes prevent upload scratch/source holders exhausting the frame
// credits needed to make progress. Frames stay charged through actual socket
// write or discard, including FireAndForget after its public call returns.
var wireMemory = memorybudget.New(64 << 20)
var uploadScratchMemory = memorybudget.New(16 << 20)
var receiveMemory = memorybudget.New(64 << 20)
var receiptMemory = memorybudget.New(16 << 20)

type memoryContextKey struct{}

// WithMemoryBudget additionally charges SDK-owned working allocations to the
// embedding node's pool. Embedded daemons bind this on a request or Dial; Dial
// retains it for subsequent operations and owner redirects. Pressure rejects
// before allocation, never waits while holding a class credit or forces Sync.
func WithMemoryBudget(ctx context.Context, pool *memorybudget.Pool) context.Context {
	return context.WithValue(ctx, memoryContextKey{}, pool)
}
func contextMemory(ctx context.Context) *memorybudget.Pool {
	pool, _ := ctx.Value(memoryContextKey{}).(*memorybudget.Pool)
	return pool
}
func (c *Client) memoryContext(ctx context.Context) context.Context {
	if c != nil && contextMemory(ctx) == nil && c.memory != nil {
		return WithMemoryBudget(ctx, c.memory)
	}
	return ctx
}
func (t *objectTransport) memoryContext(ctx context.Context) context.Context {
	if t != nil && contextMemory(ctx) == nil && t.memory != nil {
		return WithMemoryBudget(ctx, t.memory)
	}
	return ctx
}

type sdkCredit struct{ class, node *memorybudget.Credit }

func (c *sdkCredit) Release() {
	if c != nil {
		c.class.Release()
		c.node.Release()
	}
}
func reserveSDKMemory(ctx context.Context, class *memorybudget.Pool, n uint64, wait bool) (*sdkCredit, error) {
	node := contextMemory(ctx)
	if node == nil && wait {
		credit, err := class.Reserve(ctx, nil, n)
		if err != nil {
			return nil, err
		}
		return &sdkCredit{class: credit}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	credit, ok := class.TryReserve(nil, n)
	if !ok {
		return nil, ErrWouldBlock
	}
	if node == nil || node == class {
		return &sdkCredit{class: credit}, nil
	}
	floor := uint64(0)
	if class == compatibilityMemory || class == receiptMemory || class == subscriptionMemory || class == s3MetadataMemory {
		_, limit := node.Usage()
		floor = min(limit/8, uint64(1<<20))
	}
	nodeCredit, ok := node.TryReserveFloor(nil, n, floor)
	if !ok {
		credit.Release()
		return nil, ErrWouldBlock
	}
	return &sdkCredit{class: credit, node: nodeCredit}, nil
}

var subscriptionMemory = memorybudget.New(64 << 20)

// Kept independently from Subscription so its runtime cleanup can release
// allocations without retaining the Subscription itself.
type subscriptionRetention struct {
	mu      sync.Mutex
	current *sdkCredit
	pending []*sdkCredit
}

func (r *subscriptionRetention) set(c *sdkCredit) {
	if r == nil {
		return
	}
	r.mu.Lock()
	old := r.current
	r.current = c
	r.mu.Unlock()
	old.Release()
}
func (r *subscriptionRetention) add(c *sdkCredit) {
	r.mu.Lock()
	r.pending = append(r.pending, c)
	r.mu.Unlock()
}
func (r *subscriptionRetention) clearPending() {
	if r == nil {
		return
	}
	r.mu.Lock()
	pending := r.pending
	r.pending = nil
	r.mu.Unlock()
	for _, c := range pending {
		c.Release()
	}
}
func (r *subscriptionRetention) release() {
	if r != nil {
		r.set(nil)
		r.clearPending()
	}
}
