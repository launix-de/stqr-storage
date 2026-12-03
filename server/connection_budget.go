// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"sync"

	"github.com/launix-de/stqr-storage/client"
)

// Admitted-but-unfinished messages of one client socket. Every storage message
// still runs in its own goroutine; this bounds only how much decoded input and
// how many workers a single socket may pin. Production admission is nonblocking:
// actual exhaustion returns a retryable failure so Sync/peer replies can still
// reach the sole decoder. A scheduler-delayed handoff is not budget exhaustion.
// ConnectionSync waits for prior work and upload frames wait for their header,
// so neither consumes this budget; they are bounded separately.
const maxPendingRequests = 1024
const maxPendingRequestBytes = 64 << 20
const maxPendingConnectionFences = 256

// connectionBudget is a count and byte semaphore whose waiter is the socket
// receiver. A single frame larger than the whole byte budget is a violation.
type connectionBudget struct {
	mu           sync.Mutex
	count, bytes int
	wake         chan struct{}
}

func (b *connectionBudget) reserve(done <-chan struct{}, n, maxCount, maxBytes int) bool {
	if n < 0 || n > maxBytes {
		return false
	}
	for {
		b.mu.Lock()
		select {
		case <-done:
			b.mu.Unlock()
			return false
		default:
		}
		if b.count < maxCount && n <= maxBytes-b.bytes {
			b.count++
			b.bytes += n
			b.mu.Unlock()
			return true
		}
		if b.wake == nil {
			b.wake = make(chan struct{})
		}
		wake := b.wake
		b.mu.Unlock()
		select {
		case <-wake:
		case <-done:
			return false
		}
	}
}

func (b *connectionBudget) release(n int) {
	b.mu.Lock()
	b.count--
	b.bytes -= n
	if b.wake != nil {
		close(b.wake)
		b.wake = nil
	}
	b.mu.Unlock()
}

func (b *connectionBudget) usage() (count, bytes int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.count, b.bytes
}

// admitClientMessage reserves the request budget before connection admission.
// Peer sockets are duplex: their workers may wait for replies read by this same
// receiver, so authenticated cluster nodes are not budgeted as clients.
func (ws *wsSession) admitClientMessage(m client.Message) bool {
	return ws.admitClientMessageMode(m, true)
}
func (ws *wsSession) tryAdmitClientMessage(m client.Message) bool {
	return ws.admitClientMessageMode(m, false)
}
func (ws *wsSession) admitClientMessageMode(m client.Message, wait bool) bool {
	budgeted := !ws.principal.isPeer() && m.Opcode != client.ConnectionSync
	n := len(m.Body)
	if budgeted {
		var admitted bool
		if wait {
			admitted = ws.requestBudget.reserve(ws.done, n, maxPendingRequests, maxPendingRequestBytes)
		} else {
			admitted = ws.requestBudget.tryReserve(ws.done, n, maxPendingRequests, maxPendingRequestBytes)
		}
		if !admitted {
			return false
		}
	}
	if !ws.admitConnectionMessage(m) {
		if budgeted {
			ws.requestBudget.release(n)
		}
		return false
	}
	if budgeted {
		// The worker starts only after this returns; completion releases it.
		ws.fenceMu.Lock()
		job := ws.connectionJobs[m.ID]
		job.budgeted, job.budget = true, n
		ws.fenceMu.Unlock()
	}
	return true
}

// Refusal never waits in the sole receiver: it must still read Sync, upload
// completions and peer replies. Clients receive retryable503, never a false ACK.
func (b *connectionBudget) tryReserve(done <-chan struct{}, n, maxCount, maxBytes int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	select {
	case <-done:
		return false
	default:
	}
	if n < 0 || n > maxBytes || b.count >= maxCount || n > maxBytes-b.bytes {
		return false
	}
	b.count++
	b.bytes += n
	return true
}
func (ws *wsSession) rejectMemoryMessage(m client.Message) bool {
	if !ws.admitConnectionMessage(m) {
		return false
	}
	return ws.rejectAdmittedMemoryMessage(m)
}
func (ws *wsSession) rejectAdmittedMemoryMessage(m client.Message) bool {
	body := client.ResponseBody(503, nil, "connection memory budget busy; retry")
	ws.completeConnectionMessage(m, 503, body)
	if m.Kind == client.Request || ws.connectionFenceCap.Load() {
		return ws.tryQueueMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: body})
	}
	return true
}
