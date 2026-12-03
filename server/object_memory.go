// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

func (s *Server) reserveOperationMemory(ctx context.Context, n uint64) (*memorybudget.Credit, bool) {
	if work := connectionWorkFrom(ctx); work != nil && work.session != nil {
		return s.reserveObjectMemory(work.session, n)
	}
	if request, _ := ctx.Value(httpMemoryKey{}).(*httpRequestMemory); request != nil {
		return request.scratch(n)
	}
	return s.reserveObjectMemory(nil, n)
}

// Payload scratch participates in the same node pool as retained volume pages,
// parser bytes and embedded SDKs. WebSocket scratch additionally belongs to its
// long-lived connection scope; HTTP uses the same finite per-request ceiling.
func (s *Server) reserveObjectMemory(ws *wsSession, n uint64) (*memorybudget.Credit, bool) {
	if ws != nil {
		return ws.reserveMemory(n)
	}
	_, _, limit := s.memoryLimits()
	pool := s.memoryBudgetPool()
	return pool.TryReserve(pool.NewScope(limit), n)
}

// On small nodes a fixed 1 MiB chunk plus codec/partial-send scratch could exceed
// the connection's 10% cap. Bound one chunk to half that cap, leaving parser and
// control room; the common large-node path retains 1 MiB chunks.
func (ws *wsSession) downloadChunkSize() uint64 {
	if ws.server == nil {
		return inlineObjectDownload
	}
	_, _, limit := ws.server.memoryLimits()
	room := limit / 2
	const overhead = uint64(objectDownloadHeader + (64 << 10))
	if room <= overhead {
		return 1
	}
	return min(uint64(inlineObjectDownload), max(uint64(1), (room-overhead)/3))
}
