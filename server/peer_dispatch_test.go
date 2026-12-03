// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

func TestPeerPendingRPCsUseMemoryInsteadOfSixteenSlotLimit(t *testing.T) {
	for _, direction := range []string{"outgoing", "reverse"} {
		t.Run(direction, func(t *testing.T) {
			s := testServer(t)
			ctx, cancel := context.WithCancel(context.Background())
			memory := &wsSession{server: s, ctx: ctx, done: make(chan struct{}), responses: make(chan []byte, 64)}
			peer := &peerConnection{server: s, memory: memory, ctx: ctx, cancel: cancel, pending: make(map[client.ID]peerPending)}
			const count = 32
			results := make(chan error, count)
			var calls sync.WaitGroup
			defer func() {
				cancel()
				calls.Wait()
				memory.releaseQueuedOutputMemory()
			}()
			for i := 0; i < count; i++ {
				calls.Add(1)
				go func() {
					defer calls.Done()
					var err error
					if direction == "outgoing" {
						_, err = peer.request(ctx, client.Ping, nil)
					} else {
						_, err = memory.requestDuplex(ctx, client.Ping, nil)
					}
					results <- err
				}()
			}
			deadline := time.NewTimer(5 * time.Second)
			defer deadline.Stop()
			for i := 0; i < count; i++ {
				select {
				case wire := <-memory.responses:
					m, err := client.DecodeMessage(wire)
					if err != nil || m.Kind != client.Request || m.Opcode != client.Ping {
						t.Fatal("unexpected pending request", m, err)
					}
					memory.releaseOutputMemory(wire)
				case err := <-results:
					t.Fatal("request rejected before real memory exhaustion", err)
				case <-deadline.C:
					t.Fatal("independent RPCs did not reach paid output")
				}
			}
			var pending int
			if direction == "outgoing" {
				peer.mu.Lock()
				pending = len(peer.pending)
				peer.mu.Unlock()
			} else {
				memory.peerMu.Lock()
				pending = len(memory.peerPending)
				memory.peerMu.Unlock()
			}
			if pending != count {
				t.Fatal("requests were not independently awaiting replies", pending)
			}
			cancel()
			calls.Wait()
			for i := 0; i < count; i++ {
				if err := <-results; !errors.Is(err, context.Canceled) {
					t.Fatal("lost cancellation outcome", err)
				}
			}
			memory.memory.mu.Lock()
			used, _ := memory.memory.scope.Usage()
			memory.memory.mu.Unlock()
			if used != 0 {
				t.Fatal("completed RPCs retained pending/output credits", used)
			}
		})
	}
}
