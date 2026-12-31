// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"fmt"
	"runtime"
	"sync"

	"github.com/launix-de/stqr-storage/client"
)

func decodePeerReplyMode(m client.Message, opcode uint16, copyBody bool) peerReply {
	if m.Opcode != opcode {
		return peerReply{err: client.ErrProtocol}
	}
	d := client.Decoder{B: m.Body}
	status := d.V()
	headers := d.Blob()
	if d.Err != nil || status < 100 || status > 599 {
		return peerReply{err: client.ErrProtocol}
	}
	result := peerReply{body: d.B}
	if copyBody {
		result.body = append([]byte(nil), d.B...)
	}
	h := client.Decoder{B: headers}
	message := "peer request rejected"
	for i, n := 0, h.Count(64); i < n; i++ {
		tag, body := h.V(), h.Blob()
		if tag == 2 && (status == 301 || status == 302) && (opcode == peerCowCapture || opcode == peerCowMaterialize) {
			patch, err := client.DecodeMapPatch(body)
			if err != nil {
				return peerReply{err: client.ErrProtocol}
			}
			result.err = &objectRedirect{patch: patch, temporary: status == 302}
		}
		if tag == 3 {
			detail := client.Decoder{B: body}
			message = detail.Text()
			if detail.Done() != nil {
				return peerReply{err: client.ErrProtocol}
			}
		}
	}
	if h.Done() != nil {
		return peerReply{err: client.ErrProtocol}
	}
	if status >= 300 && result.err == nil {
		result.err = fail(int(status), fmt.Sprintf("peer status %d: %s", status, message))
	}
	return result
}

func (s *Server) acceptedPeer(node client.ID) *wsSession {
	v, ok := s.inboundPeers.Load(node)
	if !ok {
		return nil
	}
	ws := v.(*wsSession)
	a := ws.authorization
	if a == nil || !a.peerVerified.Load() || a.invalid.Load() || ws.ctx.Err() != nil {
		return nil
	}
	return ws
}

func (ws *wsSession) requestPeer(ctx context.Context, opcode uint16, body []byte) ([]byte, error) {
	if ws.authorization == nil || !ws.authorization.peerVerified.Load() || len(body) > client.MaxMessage-20 {
		return nil, client.ErrProtocol
	}
	if err := checkPeerMessage(ws.server.protocolVersion(), ws.authorization.peerProfile, client.Message{Opcode: opcode, Body: body}); err != nil {
		return nil, err
	}
	return ws.requestDuplex(ctx, opcode, body)
}

func (ws *wsSession) requestDuplex(ctx context.Context, opcode uint16, body []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-ws.done:
		return nil, context.Canceled
	default:
	}
	credit, ok := ws.reserveControlMemory(256)
	if !ok {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		select {
		case <-ws.done:
			return nil, context.Canceled
		default:
		}
		return nil, client.ErrWouldBlock
	}
	defer credit.Release()
	id := client.NewRequestID()
	pending := peerPending{opcode: opcode, result: peerReplies.Get().(chan peerReply)}
	// Retirement below removes this ID and drains any racing reply under
	// the same lock as the receiver before the channel can be borrowed.
	defer peerReplies.Put(pending.result)
	ws.peerMu.Lock()
	if ws.peerPending == nil {
		ws.peerPending = make(map[client.ID]peerPending)
	}
	ws.peerPending[id] = pending
	ws.peerMu.Unlock()
	defer func() {
		// Serialize retirement with receivePeerReplyMemory. Cancellation must drain
		// the result already queued under this same lock, including its credit.
		ws.peerMu.Lock()
		delete(ws.peerPending, id)
		select {
		case reply := <-pending.result:
			if reply.release != nil {
				reply.release()
			}
		default:
		}
		ws.peerMu.Unlock()
	}()
	m := client.Message{Kind: client.Request, Opcode: opcode, ID: id, Body: body}
	if frame, ok := ctx.(*mappedChunk); ok {
		if opcode != peerReplicaChunk || frame.view.Length > uint64(client.MaxMessage-20-len(body)) {
			return nil, client.ErrProtocol
		}
		credit, ok := ws.reserveMemory(frame.view.Length + uint64(20+len(body)))
		if !ok {
			return nil, client.ErrWouldBlock
		}
		result := ws.writeReadyView(ctx, encodeChargedMessage(m), frame.view)
		credit.Release()
		if result.err != nil {
			return nil, result.err
		}
	} else if err := ws.queueMessage(ctx, m); err != nil {
		return nil, err
	}
	select {
	case reply := <-pending.result:
		return finishPeerReply(reply)
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-ws.done:
		return nil, context.Canceled
	}
}

func releasePeerFrame(release func()) { release() }

// release must own credits only; it must not retain m.Body or its containing
// parser buffer. Ownership transfers to the pending result, including errors.
func (ws *wsSession) receivePeerReplyMemory(m client.Message, release func()) bool {
	if ws.authorization == nil || !ws.authorization.peerVerified.Load() {
		return false // caller still owns the frame
	}
	ws.peerMu.Lock()
	defer ws.peerMu.Unlock()
	pending, ok := ws.peerPending[m.ID]
	delete(ws.peerPending, m.ID)
	if ok {
		reply := decodePeerReplyMode(m, pending.opcode, release == nil)
		reply.release = release
		pending.result <- reply
	} else if release != nil {
		release()
	}
	return true
}

// Framing never queues behind storage or peer ACKs. All decoded requests own
// their input credits while this FIFO hands each to its independent callback.
func (p *peerConnection) requestLoop() {
	wake := p.memory.requestSignal()
	defer p.memory.discardQueuedRequests()
	var calls sync.WaitGroup
	defer func() { p.close(); calls.Wait() }()
	select {
	case <-p.ready:
	case <-p.ctx.Done():
		return
	}
	identity := principal{User: account{ID: p.Node.String(), Name: "node-" + p.Node.String(), Role: "NODE"}, ClusterPeer: true, connection: &connectionAuthorization{clusterPeer: true, peerBoot: p.Boot, peerProfile: p.Profile}}
	identity.connection.peerVerified.Store(true)
	for {
		if p.ctx.Err() != nil {
			return
		}
		m, queued := p.memory.takeQueuedRequest()
		if !queued {
			select {
			case <-p.ctx.Done():
				return
			case <-wake:
				continue
			}
		}
		calls.Add(1)
		go func() {
			defer calls.Done()
			release := func() {
				if p.memory != nil {
					p.memory.releaseInputMemory(m)
				}
			}
			calls.Add(1)
			if p.server.launchPGRequest(p.ctx, m, identity, func(body []byte) {
				defer calls.Done()
				defer release()
				if err := p.queueMessage(p.ctx, client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: body}); err != nil {
					p.close()
				}
			}) {
				return
			}
			calls.Done()
			defer release()
			body, _ := p.server.dispatchAs(m, nil, identity)
			if m.Kind == client.Request {
				if err := p.queueMessage(p.ctx, client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: body}); err != nil {
					p.close()
				}
			}
		}()
	}
}

// Naked legacy RPC results retain incoming credit for exactly the backing
// allocation's lifetime. Error/empty replies return no alias after release.
// Cleanup arguments own credits only, never the body (no self-retention cycle).
func finishPeerReply(reply peerReply) ([]byte, error) {
	if reply.err != nil || len(reply.body) == 0 {
		if reply.release != nil {
			reply.release()
		}
		return nil, reply.err
	}
	if reply.release != nil {
		runtime.AddCleanup(&reply.body[0], releasePeerFrame, reply.release)
	}
	return reply.body, nil
}
