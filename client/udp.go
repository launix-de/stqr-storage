// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"

	"github.com/launix-de/stqr-storage/internal/udpwire"
)

// Only independent GET responses can arrive here. The ordinary pending table
// still owns result delivery, cancellation, routing and memory accounting.
func (t *objectTransport) startUDP(rx *udpwire.Client) {
	t.workers.Add(1)
	go func() {
		defer t.workers.Done()
		defer rx.Close()
		closed := make(chan struct{})
		defer close(closed)
		go func() {
			select {
			case <-t.done:
				rx.Close()
			case <-closed:
			}
		}()
		r := udpwire.Receiver{
			Reserve: func(id [16]byte, n int) ([]byte, func(), error) {
				ctx := t.memoryContext(context.Background())
				credit, err := reserveSDKMemory(ctx, receiveMemory, uint64(n+4096), false)
				if err != nil {
					return nil, nil, err
				}
				return make([]byte, n), credit.Release, nil
			},
			Deliver: func(id [16]byte, data []byte) {
				m, err := DecodeMessage(data)
				if err != nil || m.ID != id || m.Kind != Response || m.Opcode != objectGet && m.Opcode != objectGetRange {
					t.fail(ErrProtocol)
					return
				}
				t.queueReply(id, m)
			},
		}
		if err := rx.Run(&r); err != nil {
			select {
			case <-t.done:
			default:
				t.fail(err)
			}
		}
	}()
}
