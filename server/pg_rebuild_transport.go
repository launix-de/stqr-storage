// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"github.com/launix-de/stqr-storage/client"
	"time"
)

// Peer framing/control callbacks must remain available while one PG waits on
// its participants. Each message starts independently; coordinator gates enforce
// real per-PG dependencies without a separate transport worker budget.
func (s *Server) launchPGRequest(ctx context.Context, m client.Message, p principal, reply func([]byte)) bool {
	// Transfer CLOSE must overtake an OPEN blocked in destination negotiation,
	// including reverse requests on the serial outgoing-peer request queue.
	transferControl := m.Opcode == peerTransferOpen || m.Opcode == peerTransferClose
	if s.storageWarming.Load() && !transferControl {
		return false
	}
	if !(m.Opcode >= peerPGRebuildRequest && m.Opcode <= peerPGRebuildRanges || m.Opcode == peerBucketLease || transferControl) || m.Kind != client.Request || s.scopes == nil && !transferControl {
		return false
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		// A true return transfers completion ownership to this function even
		// during shutdown. Transport buffer lifetimes and peer request waiters
		// depend on receiving exactly one terminal callback.
		reply(client.ResponseBody(503, nil, "server is stopping"))
		return true
	}
	s.workers.Add(1)
	s.mu.Unlock()
	go func() {
		defer s.workers.Done()
		var request context.Context
		var cancel context.CancelFunc
		if transferControl {
			// OPEN is cancelled by peer lifetime or explicit CLOSE, not an
			// arbitrary whole-transfer timeout. The worker outlives this call.
			request, cancel = context.WithCancel(ctx)
		} else {
			request, cancel = context.WithTimeout(ctx, 15*time.Second)
		}
		defer cancel()
		p.requestContext = request
		body, _ := s.dispatchAs(m, nil, p)
		reply(body)
	}()
	return true
}
