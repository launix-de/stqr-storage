// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/udpwire"
)

const peerUDPHeader = "Stqr-Peer-Udp"
const offerPrefix = "stqr-udp/1 "

// Exchange return addresses only on the authenticated socket after NODE_HELLO.
// Each direction independently proves UDP reachability before switching RPCs.
type peerUDP struct {
	tx      *udpwire.Sender
	address string
	close   func()
}

func (u *peerUDP) offer(c *websocket.Conn) error {
	return c.WriteControl(websocket.PongMessage, []byte(offerPrefix+u.address), time.Now().Add(10*time.Second))
}

func (ws *wsSession) startPeerUDP(c *websocket.Conn, loops *sync.WaitGroup, ready <-chan struct{}, stop func(), accept func(client.Message, *transportMemoryBuffer) bool) {
	local, ok := c.LocalAddr().(*net.TCPAddr)
	remote, peer := c.RemoteAddr().(*net.TCPAddr)
	if !ok || !peer {
		return
	}
	tx, address, err := udpwire.Open(local.IP, remote.IP)
	if err != nil {
		return
	}
	u := &peerUDP{tx, address, stop}
	ws.peerUDP = u
	offers := make(chan string, 1)
	previous := c.PongHandler()
	var received bool
	c.SetPongHandler(func(data string) error {
		offer, ok := strings.CutPrefix(data, offerPrefix)
		if !ok {
			return previous(data)
		}
		if received || (ws.authorization != nil && !ws.authorization.peerVerified.Load()) {
			return client.ErrProtocol
		}
		if ready != nil {
			select {
			case <-ready:
			default:
				return client.ErrProtocol
			}
		}
		received = true
		offers <- offer
		return nil
	})
	loops.Add(1)
	go func() {
		defer loops.Done()
		defer tx.Close()
		var offer string
		select {
		case <-ws.ctx.Done():
			return
		case offer = <-offers:
		}
		if ws.authorization != nil {
			if u.offer(c) != nil {
				stop()
				return
			}
		}
		rx, err := udpwire.JoinPeer(remote.IP, offer)
		if err != nil {
			return
		}
		defer rx.Close()
		cancel := context.AfterFunc(ws.ctx, func() { rx.Close() })
		defer cancel()
		buffers := map[[16]byte]*transportMemoryBuffer{}
		receiver := udpwire.Receiver{
			Reserve: func(id [16]byte, n int) ([]byte, func(), error) {
				credit, ok := ws.reserveMemory(uint64(n) + 256)
				if !ok {
					return nil, nil, errTransportMemory
				}
				b := &transportMemoryBuffer{credit: credit, data: make([]byte, n)}
				buffers[id] = b
				return b.data, func() {
					if buffers[id] != nil {
						delete(buffers, id)
						b.release()
					}
				}, nil
			},
			Deliver: func(id [16]byte, data []byte) {
				m, e := client.DecodeMessage(data)
				if e != nil || m.ID != id || !peerDatagram(m) {
					stop()
					return
				}
				b := buffers[id]
				delete(buffers, id)
				ws.server.netIn.Add(uint64(len(data)))
				if !accept(m, b) {
					stop()
				}
			},
		}
		if rx.Run(&receiver) != nil && ws.ctx.Err() == nil {
			stop()
		}
	}()
}

// Only independent, correlated RPCs. Keep ordered pushes, stream fragments,
// connection fences and both identity handshakes on their original stream.
func peerDatagram(m client.Message) bool {
	return (m.Kind == client.Request || m.Kind == client.Response) && m.ID != (client.ID{}) &&
		(m.Opcode == client.Ping || (m.Opcode > client.NodeHelloMessage && m.Opcode < 0x1100))
}

func (ws *wsSession) sendPeerUDP(wire []byte) bool {
	u := ws.peerUDP
	if u == nil || !u.tx.Ready() {
		return false
	}
	m, err := client.DecodeMessage(wire)
	if err != nil || !peerDatagram(m) {
		u.tx.Pulse()
		return false
	}
	// Never retry an admitted mutation over a second transport.
	credit := ws.detachOutputMemory(wire)
	finish := func(err error) {
		if credit != nil {
			credit.Release()
		}
		if err != nil {
			u.close()
		}
	}
	if err = u.tx.Submit(ws.ctx, m.ID, [][]byte{wire}, finish); err != nil {
		finish(err)
	} else {
		ws.server.netOut.Add(uint64(len(wire)))
	}
	return true
}

func (ws *wsSession) receivePeerDatagram(m client.Message, b *transportMemoryBuffer) bool {
	if !ws.authorization.peerVerified.Load() || ws.authorization.invalid.Load() {
		b.release()
		return false
	}
	if m.Kind == client.Response {
		return ws.receivePeerReplyMemory(m, b.detachRelease())
	}
	if !ws.retainInputMemory(m, b) {
		return false
	}
	if isExpeditedPeerRequest(m) || isControlPeerRequest(m) {
		return ws.enqueueRequestRoute(m, true)
	}
	if !ws.admitSizedClientMessage(m, false, len(m.Body)) {
		ws.releaseInputMemory(m)
		return ws.rejectMemoryMessage(m)
	}
	return ws.enqueueRequest(m)
}
