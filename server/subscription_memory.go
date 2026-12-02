// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"sync/atomic"
)

// Reserve metadata even for empty snapshots and ACKed journals. This covers
// the descriptor, registry indexes and its possible payload-free RESYNC notice.
// It shares the journal retention ceiling; payload snapshots keep their separate
// transient staging budget. The charge follows one incarnation through output.
const subscriptionDescriptorBytes = 1024

type subscriptionMemoryCredit struct {
	counter  *atomic.Int64
	node     *memorybudget.Credit
	released atomic.Bool
}

func (c *subscriptionMemoryCredit) release() {
	if c != nil && c.released.CompareAndSwap(false, true) {
		c.counter.Add(-subscriptionDescriptorBytes)
		if c.node != nil {
			c.node.Release()
		}
	}
}

// Caller holds the registry mutex. Only admission adds descriptor credits;
// socket output can release them without taking the registry lock.
func (r *objectSubscriptionRegistry) retainedBytesLocked() int {
	return r.bytes + int(r.descriptorBytes.Load())
}
func (r *objectSubscriptionRegistry) reserveDescriptorLocked(ws *wsSession) (*subscriptionMemoryCredit, error) {
	if r.retainedBytesLocked() > maxSubscriptionJournalBytes-subscriptionDescriptorBytes {
		return nil, fail(507, "subscription metadata memory budget exhausted")
	}
	credit, ok := ws.reserveMemory(subscriptionDescriptorBytes)
	if !ok {
		return nil, fail(503, "subscription descriptor memory budget busy; retry")
	}
	r.descriptorBytes.Add(subscriptionDescriptorBytes)
	return &subscriptionMemoryCredit{counter: &r.descriptorBytes, node: credit}, nil
}
