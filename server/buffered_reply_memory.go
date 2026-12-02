// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding/binary"
	"io"
	"math"
	"net/http"
	"sync"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/volume"
)

// A source reply remains live until the sole writer has copied it into its
// separately credited wire buffer. Fences never retain reply payload ownership.
type bufferedReplyMemory struct {
	mu      sync.Mutex
	credits []*memorybudget.Credit
	closed  bool
}

type mutationReplyMemoryKey struct{}

// Mutation results are fixed-size metadata. Pay for their response envelope
// before execution so memory pressure cannot turn a published write into a503.
const mutationReplyMemoryBound uint64 = 1024

func (m *bufferedReplyMemory) retain(c *memorybudget.Credit) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		c.Release()
		return false
	}
	m.credits = append(m.credits, c)
	return true
}
func (m *bufferedReplyMemory) close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	credits := m.credits
	m.credits = nil
	m.mu.Unlock()
	for _, c := range credits {
		c.Release()
	}
}

// Transfer an already paid final allocation to its real consumer without a
// release/re-reserve gap. The caller includes ownership bookkeeping in credit.
// Direct library callers own their result outside a daemon working-set scope.
func (s *Server) retainOperationCredit(ctx context.Context, c *memorybudget.Credit) error {
	if c == nil {
		return nil
	}
	if ctx == nil {
		c.Release()
		return nil
	}
	if err := ctx.Err(); err != nil {
		c.Release()
		return err
	}
	if m, _ := ctx.Value(httpMemoryKey{}).(*httpRequestMemory); m != nil {
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			c.Release()
			return context.Canceled
		}
		if m.retained == nil {
			m.retained = make(map[*memorybudget.Credit]struct{})
		}
		m.retained[c] = struct{}{}
		m.mu.Unlock()
		return nil
	}
	if work := connectionWorkFrom(ctx); work != nil && work.session != nil {
		if !work.replyMemory.retain(c) {
			return context.Canceled
		}
		return nil
	}
	c.Release()
	return nil
}

func (s *Server) retainBufferedReply(ctx context.Context, ws *wsSession, n uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if ctx.Value(httpMemoryKey{}) != nil {
		_, err := reserveHTTPMetadata(ctx, n)
		return err
	}
	if work := connectionWorkFrom(ctx); work != nil && work.session != nil {
		if n > math.MaxUint64-128 {
			return fail(503, "reply memory is busy; retry")
		}
		c, ok := work.session.reserveMemory(n + 128)
		if !ok {
			return fail(503, "reply memory is busy; retry")
		}
		if !work.replyMemory.retain(c) {
			return context.Canceled
		}
	}
	// Public direct []byte callers own the returned allocation. A daemon HTTP
	// request or admitted WebSocket worker always supplies the lifetime above.
	return nil
}

// Wrapping copies result once. Pay for that allocation before the encoder,
// including slice capacity rounding and the small durability header.
func (s *Server) bufferedObjectResponse(ctx context.Context, ws *wsSession, status int, result []byte, bucket volume.ID) ([]byte, int) {
	if uint64(len(result)) > (math.MaxUint64-512)/2 {
		return client.ResponseBody(503, nil, "reply memory is busy; retry"), 503
	}
	needed := 2*uint64(len(result)) + 512
	var paid uint64
	if ctx != nil {
		paid, _ = ctx.Value(mutationReplyMemoryKey{}).(uint64)
	}
	if paid < needed {
		if err := s.retainBufferedReply(ctx, ws, needed); err != nil {
			code := objectStatus(err)
			return client.ResponseBody(code, nil, err.Error()), code
		}
	}
	return s.durabilityResponse(status, result, bucket), status
}

// Grow before reading into a new owned capacity, keeping both allocations paid
// across replacement. HTTP size violations are413; shared-pool pressure is503.
func readHTTPMessage(r *http.Request) ([]byte, error) {
	if r.ContentLength > client.MaxMessage {
		return nil, fail(413, "STQR message exceeds wire limit")
	}
	var data []byte
	var release func()
	for {
		if err := r.Context().Err(); err != nil {
			return nil, err
		}
		var first byte
		hasFirst := false
		if len(data) == cap(data) {
			// Probe EOF before reserving another capacity; exact Content-Length
			// bodies must not need a second full-size allocation just to end.
			if len(data) > 0 {
				var extra [1]byte
				n, e := r.Body.Read(extra[:])
				if n == 0 {
					if e == io.EOF {
						return data, nil
					}
					if e != nil {
						return nil, e
					}
					continue
				}
				if len(data) == client.MaxMessage {
					return nil, fail(413, "STQR message exceeds wire limit")
				}
				first, hasFirst = extra[0], true
			}
			capacity := min(client.MaxMessage, max(4096, cap(data)*2))
			if len(data) == 0 && r.ContentLength > 0 {
				capacity = int(r.ContentLength)
			}
			nextRelease, err := reserveHTTPMetadata(r.Context(), uint64(capacity))
			if err != nil {
				return nil, err
			}
			next := make([]byte, len(data), capacity)
			copy(next, data)
			data = next
			if release != nil {
				release()
			}
			release = nextRelease
			if hasFirst {
				data = append(data, first)
			}
		}
		n, err := r.Body.Read(data[len(data):cap(data)])
		data = data[:len(data)+n]
		if err == io.EOF {
			return data, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

// HTTP supports a header followed directly by its already-owned body; copying
// the complete binary message again provides no benefit to this consumer.
func writeHTTPBinary(w http.ResponseWriter, status int, m client.Message) {
	var header [20]byte
	header[0], header[1] = 1, m.Kind
	binary.LittleEndian.PutUint16(header[2:4], m.Opcode)
	copy(header[4:], m.ID[:])
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(status)
	if _, err := w.Write(header[:]); err == nil {
		_, _ = w.Write(m.Body)
	}
}

func (s *Server) bufferedResponse(ctx context.Context, ws *wsSession, status int, result []byte, detail string) ([]byte, int) {
	if uint64(len(result)) > (math.MaxUint64-512)/2 || uint64(len(detail)) > (math.MaxUint64-512-2*uint64(len(result)))/4 {
		return client.ResponseBody(503, nil, "reply memory is busy; retry"), 503
	}
	if err := s.retainBufferedReply(ctx, ws, 2*uint64(len(result))+4*uint64(len(detail))+512); err != nil {
		status = objectStatus(err)
		return client.ResponseBody(status, nil, err.Error()), status
	}
	return client.ResponseBody(status, result, detail), status
}
