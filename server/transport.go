// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding/base64"
	"errors"
	"net"
	"net/http"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/internal/tcpbuffer"
	"github.com/launix-de/stqr-storage/internal/udpwire"
	"github.com/launix-de/stqr-storage/volume"
)

// Each storage-bearing message starts its own goroutine; the transport never
// sorts completions or waits for a preceding operation before dispatch. Bounded
// framing/send buffers provide TCP backpressure, not a storage worker pool.
// One writer serializes WebSocket frames. Negotiated no-ACK mutations report
// failures individually and through ConnectionSync; successful writes need no
// reply. Closing a socket discards its RAM-only tracking without a checkpoint.
// Telemetry keeps the latest complete snapshot. Delivery classes are future work.
const sendQueueCapacity = 32

// Gorilla sends a slice larger than twice its framing scratch via net.Buffers
// on server connections. Leave a 4 KiB range outside that scratch. TCP send
// and receive queues are configured independently by tcpbuffer.
const wsHeaderBuffer = 1024

const maxPendingUploadFrames = 64
const maxPendingUploadFrameBytes = 16 << 20

type terminalFrame struct {
	wire []byte
	done chan struct{}
}

// queuedRequest owns no payload copy. Its descriptor is covered by the frame's
// precharged 4 KiB input bookkeeping, retained until the worker completes.
// Real node/connection and request budgets bound this FIFO, not scheduler timing.
type queuedRequest struct {
	message   client.Message
	auxiliary bool
	next      *queuedRequest
}

type wsSession struct {
	udp                    *udpwire.Sender
	peerUDP                *peerUDP
	socketID               client.ID
	memory                 transportMemoryState
	loops                  sync.WaitGroup
	helloMu                sync.Mutex
	helloDone              bool
	helloCapabilities      uint64
	acceptedStreamsCap     atomic.Bool
	connectionFenceCap     atomic.Bool
	fenceMu                sync.Mutex
	connectionSequence     uint64
	connectionJobs         map[client.ID]*connectionWork
	connectionPeerCredits  map[replicaDisk]*memorybudget.Credit
	connectionPeers        map[replicaDisk]uint64
	connectionTouches      map[*volume.Volume]uint64
	connectionTouchCredits map[*volume.Volume]*memorybudget.Credit
	connectionFences       map[client.ID]*connectionFence
	connectionFailures     []connectionFailure
	uploadTails            map[client.ID]chan struct{}
	uploadOrder            map[transportMessageKey]uploadFrameOrder
	uploadFrames           connectionBudget
	requestBudget          connectionBudget

	durabilityCap      atomic.Bool
	versionsSubscribed bool   // guarded by subMu
	versionSent        string // guarded by subMu

	terminal           chan terminalFrame
	server             *Server
	ctx                context.Context
	cancel             context.CancelFunc
	uploadMu           sync.Mutex
	uploads            map[client.ID]*serverObjectUpload
	stagedBytes        uint64
	objectMu           sync.Mutex
	objectContexts     map[client.ID]objectRequestContext
	conn               *websocket.Conn
	request            *http.Request
	principal          principal
	authorization      *connectionAuthorization
	done               chan struct{}
	once               sync.Once
	responses          chan []byte
	borrowedWrites     chan borrowedWriteJob
	subscriptionResync subscriptionResyncMailbox
	telemetry          *statsSendQueue
	subMu              sync.Mutex
	subscription       client.ID
	filter             client.StatsFilter
	peerMu             sync.Mutex
	peerPending        map[client.ID]peerPending

	requestQueueMu           sync.Mutex
	requestHead, requestTail *queuedRequest
	requestWake              chan struct{}
	requestStopped           bool
}

func (ws *wsSession) close() {
	ws.once.Do(func() {
		ws.closeMemoryAdmission()
		if ws.authorization != nil {
			ws.authorization.invalid.Store(true)
		}
		close(ws.done)
		if ws.udp != nil {
			ws.udp.Close()
		}
		ws.subscriptionResync.clear()
		if ws.cancel != nil {
			ws.cancel()
		}
		if ws.conn != nil {
			ws.conn.Close()
		}
	})
}

func (ws *wsSession) invalidateBeforeCloseReply() {
	reply := ws.conn.CloseHandler()
	ws.conn.SetCloseHandler(func(code int, text string) error {
		// A client may acquire an exclusive bucket lease as soon as it sees
		// this reply. Stop counting this connection before acknowledging its
		// close; the read-loop defer runs only after the reply is sent.
		ws.authorization.invalid.Store(true)
		return reply(code, text)
	})
}

// Authentication and capabilities were fixed at upgrade. Revocation is pushed
// into the connection by administrative changes; this path performs no lookups.
func (ws *wsSession) principalNow() (principal, bool) {
	return ws.principal, ws.authorization != nil && !ws.authorization.invalid.Load()
}
func (s *Server) serveWebSocket(w http.ResponseWriter, r *http.Request, p principal) {
	if p.Cookie {
		ok := false
		for _, sub := range websocket.Subprotocols(r) {
			if constantEqual(sub, "csrf."+p.CSRF) {
				ok = true
			}
		}
		if !ok {
			httpError(w, 403, errors.New("WebSocket CSRF subprotocol required"))
			return
		}
	}
	if !slices.Contains(websocket.Subprotocols(r), "stqr.v3") {
		httpError(w, 400, errors.New("stqr.v3 subprotocol required"))
		return
	}
	// Reject malformed upgrades before a first connection can bind a format.
	key, keyErr := base64.StdEncoding.DecodeString(r.Header.Get("Sec-WebSocket-Key"))
	if !websocket.IsWebSocketUpgrade(r) || r.Header.Get("Sec-WebSocket-Version") != "13" || keyErr != nil || len(key) != 16 {
		httpError(w, 400, errors.New("valid WebSocket upgrade required"))
		return
	}
	// Opening may persist an unset format. Check every connection prerequisite
	// first, including session, lease and shutdown restrictions. The unset-format
	// exception is only for this side-effect-free preflight, never registration.
	s.opMu.Lock()
	preflight, _, authErr := s.authorizeConnection(r, p, true)
	// Freeze the authorized ID before format binding releases admission. A name
	// may be renamed/reused while a cluster metadata commit is in progress.
	if authErr == nil && preflight.bucket != nil {
		r.Header.Set(client.BucketHeader, preflight.bucketID.String())
	}
	s.opMu.Unlock()
	if authErr != nil {
		httpError(w, statusOf(authErr), authErr)
		return
	}
	if raw := r.Header.Get(client.BucketHeader); raw != "" {
		if err := s.openBucketFormat(r.Context(), raw, r.Header.Get(client.FormatHeader), p); err != nil {
			httpError(w, statusOf(err), err)
			return
		}
	}

	// Binding uses the existing cluster metadata commit without holding opMu.
	// Recheck the fresh capability and committed format under the registration
	// lock so ACL/session/lease changes during that commit cannot admit a socket.
	s.opMu.Lock()
	authorization, p, authErr := s.authorizeConnection(r, p, false)
	if authErr != nil {
		s.opMu.Unlock()
		httpError(w, statusOf(authErr), authErr)
		return
	}
	s.opMu.Unlock()
	// The HTTP101 may block on the peer. Neither administration nor identity
	// stripes can span that network write. Revalidate again before registration.
	up := websocket.Upgrader{Subprotocols: []string{"stqr.v3"}, CheckOrigin: s.browserOriginAllowed, ReadBufferSize: 4096, WriteBufferSize: wsHeaderBuffer}
	responseHeaders := http.Header{}
	if authorization.bucket != nil {
		responseHeaders.Set(client.BucketHeader, authorization.bucketID.String())
	}
	if p.isPeer() {
		profile, err := decodeProfile(r.Header)
		if err != nil {
			httpError(w, 400, err)
			return
		}
		authorization.peerProfile = profile
		if r.TLS == nil && r.Header.Get(peerUDPHeader) == "1" && os.Getenv("STQR_PEER_UDP") != "0" {
			responseHeaders.Set(peerUDPHeader, "1")
		}
		responseHeaders.Set(compatibilityHeader, profileHeader(s.protocolVersion()))
	}
	sessionCtx, sessionCancel := context.WithCancel(s.ctx)
	defer sessionCancel()
	ws := &wsSession{server: s, done: make(chan struct{})}
	baseline, ok := ws.reserveControlMemory(16 << 10)
	if !ok {
		httpError(w, 503, errTransportMemory)
		return
	}
	defer baseline.Release()
	// A native client may opt in to an authenticated UDP return path.
	// Never redirect TLS, browser, peer or administrative traffic.
	if authorization.bucket != nil && !p.Cookie && !p.isPeer() && r.TLS == nil && r.Header.Get("Origin") == "" && r.Header.Get(udpwire.Header) == udpwire.Version && os.Getenv("STQR_UDP_GET") == "1" {
		local, _ := r.Context().Value(http.LocalAddrContextKey).(*net.TCPAddr)
		remote, _, _ := net.SplitHostPort(r.RemoteAddr)
		if local != nil {
			if sender, offer, err := udpwire.Open(local.IP, net.ParseIP(remote)); err == nil {
				ws.udp = sender
				defer sender.Close()
				responseHeaders.Set(udpwire.Header, offer)
			}
		}
	}
	conn, e := up.Upgrade(w, r, responseHeaders)
	if e != nil {
		return
	}
	tcpbuffer.Configure(conn.UnderlyingConn())
	s.opMu.Lock()
	identityMask, authErr := s.connectionIdentityReadMask(r, p)
	if authErr != nil {
		s.opMu.Unlock()
		_ = conn.Close()
		return
	}
	identityGuard := stripelock.Acquire(identityMask)
	authorization, p, authErr = s.authorizeConnectionGuarded(r, p, false, identityGuard)
	if authErr != nil {
		identityGuard.Close()
		s.opMu.Unlock()
		_ = conn.Close()
		return
	}
	if p.isPeer() {
		profile, profileErr := decodeProfile(r.Header)
		if profileErr != nil {
			identityGuard.Close()
			s.opMu.Unlock()
			_ = conn.Close()
			return
		}
		authorization.peerProfile = profile
	}

	// Credentials have served their purpose; the live socket keeps capabilities.
	r.Header.Del("Authorization")
	p.User.PasswordHash = ""
	conn.SetReadLimit(client.MaxMessage)
	ws.authorization = authorization
	ws.ctx = sessionCtx
	ws.cancel = sessionCancel
	ws.conn = conn
	ws.request = r
	ws.principal = p
	ws.terminal = make(chan terminalFrame, 1)
	ws.responses = make(chan []byte, sendQueueCapacity)
	ws.borrowedWrites = make(chan borrowedWriteJob)
	ws.telemetry = newStatsSendQueue()
	ws.invalidateBeforeCloseReply()
	s.mu.Lock()
	if s.closed || (s.shortStopping.Load() || s.drainClosing.Load()) && !p.isPeer() {
		s.mu.Unlock()
		identityGuard.Close()
		s.opMu.Unlock()
		ws.close()
		return
	}
	if responseHeaders.Get(peerUDPHeader) == "1" {
		ws.startPeerUDP(conn, &ws.loops, nil, ws.close, ws.receivePeerDatagram)
	}
	s.workers.Add(2)
	s.wsMu.Lock()
	s.sockets[ws] = struct{}{}
	if authorization.bucket != nil {
		if s.socketIDs == nil {
			s.socketIDs = make(map[client.ID]struct{})
		}
		ws.socketID = client.NewRequestID()
		s.socketIDs[ws.socketID] = struct{}{}
	}
	s.wsMu.Unlock()
	s.mu.Unlock()
	identityGuard.Close()
	s.opMu.Unlock()
	if !authorization.expires.IsZero() {
		expiry := time.AfterFunc(time.Until(authorization.expires), func() { authorization.invalid.Store(true); s.endRevokedSubscriptions(ws) })
		defer expiry.Stop()
	}
	defer func() {
		ws.close()
		ws.loops.Wait()
		ws.releaseRemainingInputMemory()
		s.wsMu.Lock()
		delete(s.sockets, ws)
		delete(s.socketIDs, ws.socketID)
		s.wsMu.Unlock()
	}()
	ws.loops.Add(2)
	go func() { defer ws.loops.Done(); defer s.workers.Done(); ws.writeLoop() }()
	go func() { defer ws.loops.Done(); defer s.workers.Done(); ws.requestLoop() }()
	for {
		kind, reader, e := conn.NextReader()
		if e != nil || kind != websocket.BinaryMessage {
			return
		}
		m, memory, e := ws.readMemoryMessage(reader)
		if ws.udp != nil {
			ws.udp.Pulse()
		} else if u := ws.peerUDP; u != nil {
			u.tx.Pulse()
		}
		var inputSize int
		if e == nil {
			inputSize = len(m.Body) + len(memory.casReplacement)
			s.netIn.Add(uint64(20 + inputSize))
		}
		if errors.Is(e, errTransportMemory) {
			if (m.Kind == client.Continuation || m.Opcode == 7) && memory != nil && memory.parentKnown {
				ws.rejectUploadMemoryOrdered(memory.parent)
				continue
			}
			if (m.Kind == client.Request || m.Kind == client.FireAndForget) && m.Opcode != 7 {
				if !ws.rejectMemoryMessage(m) {
					return
				}
				continue
			}
			return
		}
		if e != nil {
			return
		}
		if m.Kind == client.Response {
			release := memory.detachRelease()
			if ws.receivePeerReplyMemory(m, release) {
				continue
			}
			release()
			return
		}
		if !ws.retainInputMemory(m, memory) {
			return
		}
		if m.Kind != client.Continuation && m.Kind != client.Request && m.Kind != client.FireAndForget {
			return
		}
		if isObjectSubscriptionControl(m.Opcode) {
			// These controls touch only RAM, never payload storage. Retire the
			// descriptor before admitting the next SUBSCRIBE frame, so a client
			// at its subscription ceiling can replace an entry without an ACK.
			p, ok := ws.principalNow()
			if !ok {
				return
			}
			ws.executeRequest(m, p)
			ws.releaseInputMemory(m)
			continue
		}
		if (isExpeditedPeerRequest(m) || isControlPeerRequest(m)) && p.isPeer() && authorization.peerVerified.Load() {
			if !ws.enqueueRequestRoute(m, true) {
				return
			}
			continue
		}
		if m.Kind != client.Continuation && m.Opcode != 7 {
			if !ws.admitSizedClientMessage(m, false, inputSize) {
				ws.releaseInputMemory(m)
				if !ws.rejectMemoryMessage(m) {
					return
				}
				continue
			}
		}
		if m.Kind != client.Continuation && usesObjectRequestContext(m.Opcode) {
			if !ws.registerObjectContext(m.ID) {
				return
			}
		}
		if m.Opcode == 7 {
			decoder := client.Decoder{B: m.Body}
			id := decoder.ID()
			if decoder.Done() != nil {
				return
			}
			ws.cancelObjectContext(id)
		}
		// Frame admission counts callbacks waiting for their own parent as well
		// as active staging. The paid FIFO itself never rejects scheduling gaps.
		if m.Kind == client.Continuation || m.Opcode == 7 {
			if !ws.uploadFrames.tryReserve(ws.done, len(m.Body), maxPendingUploadFrames, maxPendingUploadFrameBytes) {
				ws.rejectUploadMemoryOrdered(memory.parent)
				ws.releaseInputMemory(m)
				continue
			}
			ws.markUploadFrame(m, memory.parent)
			if !ws.enqueueRequest(m) {
				return
			}
			continue
		}
		if !ws.enqueueRequest(m) {
			return
		}
	}
}

// Only bounded RAM bookkeeping runs on the sole socket reader. A short FIFO
// handoff cannot reject valid work merely because requestLoop lost a timeslice.
func (ws *wsSession) requestSignal() <-chan struct{} {
	ws.requestQueueMu.Lock()
	defer ws.requestQueueMu.Unlock()
	if ws.requestWake == nil {
		ws.requestWake = make(chan struct{}, 1)
	}
	return ws.requestWake
}
func (ws *wsSession) enqueueRequest(m client.Message) bool { return ws.enqueueRequestRoute(m, false) }
func (ws *wsSession) enqueueRequestRoute(m client.Message, auxiliary bool) bool {
	ws.requestQueueMu.Lock()
	defer ws.requestQueueMu.Unlock()
	if ws.requestStopped {
		return false
	}
	select {
	case <-ws.done:
		return false
	default:
	}
	if ws.requestWake == nil {
		ws.requestWake = make(chan struct{}, 1)
	}
	n := &queuedRequest{message: m, auxiliary: auxiliary}
	if ws.requestTail == nil {
		ws.requestHead = n
	} else {
		ws.requestTail.next = n
	}
	ws.requestTail = n
	select {
	case ws.requestWake <- struct{}{}:
	default:
	}
	return true
}
func (ws *wsSession) takeQueuedRequest() (client.Message, bool) {
	m, _, ok := ws.takeQueuedRequestItem()
	return m, ok
}
func (ws *wsSession) takeQueuedRequestItem() (client.Message, bool, bool) {
	ws.requestQueueMu.Lock()
	defer ws.requestQueueMu.Unlock()
	if ws.requestHead == nil {
		return client.Message{}, false, false
	}
	n := ws.requestHead
	ws.requestHead = n.next
	if ws.requestHead == nil {
		ws.requestTail = nil
	}
	return n.message, n.auxiliary, true
}
func (ws *wsSession) discardQueuedRequests() {
	ws.requestQueueMu.Lock()
	ws.requestStopped = true
	ws.requestHead, ws.requestTail = nil, nil
	ws.requestQueueMu.Unlock()
}
func (ws *wsSession) writeLoop() {
	defer func() { ws.close(); ws.clearTelemetryMemory(); ws.releaseQueuedOutputMemory() }()
	observe := func(start time.Time) {
		if ws.authorization != nil && ws.authorization.bucket != nil && len(ws.responses) > 0 {
			ws.server.ioPriority.recordDelay(ws.authorization.bucketID, loadNetwork, time.Since(start))
		}
	}
	borrowed := func(job borrowedWriteJob) {
		start := time.Now()
		result := job.run()
		observe(start)
		job.done <- result
	}
	write := func(wire []byte) bool {
		if ws.sendPeerUDP(wire) {
			return true
		}
		defer ws.releaseOutputMemory(wire)
		start := time.Now()
		defer observe(start)
		ws.conn.SetWriteDeadline(start.Add(10 * time.Second))
		ok := ws.conn.WriteMessage(websocket.BinaryMessage, wire) == nil
		if ok {
			ws.server.netOut.Add(uint64(len(wire)))
		}
		return ok
	}
	resyncReady := ws.subscriptionResync.ready()
	var carried [][]byte
	advance := func(replies [][]byte) bool {
		var ok bool
		carried, ok = ws.writeSubscriptionResyncStep(write, replies)
		return ok
	}
	for {
		if len(carried) != 0 {
			// A continuous mutation producer must not monopolize the writer.
			// Service shutdown and independent output between finite notice cuts.
			select {
			case <-ws.done:
				return
			case terminal := <-ws.terminal:
				ws.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
				_ = ws.conn.WriteMessage(websocket.BinaryMessage, terminal.wire)
				close(terminal.done)
				return
			default:
			}
			select {
			case job := <-ws.borrowedWrites:
				borrowed(job)
			case <-ws.telemetry.wake:
				for _, wire := range ws.telemetry.take() {
					if !write(wire) {
						return
					}
				}
			default:
			}
			if !advance(carried) {
				return
			}
			continue
		}
		// A busy stream of borrowed reads or normal replies must not starve
		// invalidation. Each selected mailbox still drains only a finite cut.
		select {
		case <-resyncReady:
			if !advance(nil) {
				return
			}
			continue
		default:
		}
		var batch [][]byte
		select {
		case <-ws.done:
			return
		case terminal := <-ws.terminal:
			ws.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			_ = ws.conn.WriteMessage(websocket.BinaryMessage, terminal.wire)
			close(terminal.done)
			return
		case job := <-ws.borrowedWrites:
			borrowed(job)
			continue
		case b := <-ws.responses:
			batch = [][]byte{b}
		case <-resyncReady:
			if !advance(nil) {
				return
			}
			continue
		case <-ws.telemetry.wake:
			batch = ws.telemetry.take()
		}
		for _, b := range batch {
			if orderedMutationReply(b) {
				// Publication queued any RESYNC before this ACK. Recheck after
				// selecting it: the mailbox may have filled since the fast check.
				select {
				case <-resyncReady:
					if !advance([][]byte{b}) {
						return
					}
					continue
				default:
				}
			}
			if !write(b) {
				return
			}
		}
	}
}

func (ws *wsSession) requestLoop() {
	wake := ws.requestSignal()
	defer ws.discardQueuedRequests()
	defer ws.close()
	defer ws.server.objectSubscriptions.closeSession(ws)
	defer func() {
		ws.objectMu.Lock()
		for id, r := range ws.objectContexts {
			r.cancel()
			delete(ws.objectContexts, id)
		}
		ws.objectMu.Unlock()
	}()
	defer func() {
		ws.uploadMu.Lock()
		ids := make([]client.ID, 0, len(ws.uploads))
		for id := range ws.uploads {
			ids = append(ids, id)
		}
		ws.uploadMu.Unlock()
		for _, id := range ids {
			ws.discardUpload(id)
		}
	}()
	var calls sync.WaitGroup
	defer func() {
		ws.close()
		calls.Wait()
		// No checkpoint on disconnect. Drop RAM-only bookkeeping only after
		// admitted callbacks have stopped writing their completion records.
		ws.fenceMu.Lock()
		ws.releaseConnectionTrackingMemory()
		ws.connectionJobs = nil
		ws.connectionTouches = nil
		ws.connectionFences = nil
		ws.connectionFailures = nil
		ws.uploadTails = nil
		ws.fenceMu.Unlock()
	}()
	startCall := func(run func()) bool {
		calls.Add(1)
		go func() { defer calls.Done(); run() }()
		return true
	}
	for {
		m, auxiliary, queued := ws.takeQueuedRequestItem()
		if !queued {
			select {
			case <-ws.done:
				return
			case <-wake:
				continue
			}
		}
		{
			p, ok := ws.principalNow()
			if !ok {
				// Report revocation before closing so reads do not reconnect
				// as if the transport had failed.
				if ws.conn != nil && ws.authorization != nil && ws.authorization.bucket != nil {
					frame := websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "bucket access revoked")
					_ = ws.conn.WriteControl(websocket.CloseMessage, frame, time.Now().Add(time.Second))
				}
				return
			}
			if auxiliary {
				// These authenticated peer operations bypass client fence admission,
				// but retain the same paid frame and worker lifetime as other routes.
				startCall(func() {
					calls.Add(1)
					if ws.server.launchPGRequest(ws.ctx, m, p, func(body []byte) {
						defer calls.Done()
						defer ws.releaseInputMemory(m)
						_ = ws.sendMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: body})
					}) {
						return
					}
					calls.Done()
					defer ws.releaseInputMemory(m)
					body, status := ws.server.dispatchAs(m, ws, p)
					if status != 0 && (m.Kind == client.Request || status >= 300) {
						_ = ws.sendMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: body})
					}
				})
				continue
			}
			if m.Kind == client.Continuation || m.Opcode == 7 {
				d := client.Decoder{B: m.Body}
				id := d.ID()
				previous, finished := ws.takeUploadFrame(m, id)
				startCall(func() {
					defer ws.releaseUploadFrame(len(m.Body))
					defer ws.releaseInputMemory(m)
					defer ws.finishConnectionUploadFrames(id, finished)
					if previous != nil {
						select {
						case <-previous:
						case <-ws.done:
							return
						}
					}
					if err := ws.objectTransfer(m, p, startCall); err != nil {
						ws.close()
					}
				})
				continue
			}
			calls.Add(1)
			if ws.server.launchPGRequest(ws.ctx, m, p, func(body []byte) {
				defer calls.Done()
				ws.completeConnectionMessageBeforeReply(m, 200, body, func() {
					if err := ws.queueMessage(ws.ctx, client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: body}); err != nil {
						ws.close()
					}
				})
			}) {
				continue
			}
			calls.Done()
			// Global mutations serialize under the controller lock, never the
			// socket reader. Storage headers run independently as well: transfer
			// frames wait only for their own parent's headerReady, above.
			if m.Opcode == client.Hello || m.Opcode == client.Ping {
				ws.executeRequest(m, p)
			} else {
				startCall(func() { ws.executeRequest(m, p) })
			}

		}
	}
}
func (ws *wsSession) executeRequest(m client.Message, p principal) {
	if !isObjectSubscriptionControl(m.Opcode) {
		ws.fenceMu.Lock()
		header := ws.connectionJobs[m.ID]
		ws.fenceMu.Unlock()
		// Capture this incarnation: a queued response can let the peer reuse
		// its ID before this worker's deferred cleanup runs.
		defer func() {
			if header != nil {
				header.headerOnce.Do(func() { close(header.headerReady) })
			}
		}()
	}
	body, status := ws.server.dispatchAs(m, ws, p)
	if status == 0 {
		return
	}
	// A negative private dispatch status means the sole writer already emitted
	// the frame. Retire contexts/fence jobs normally without a duplicate reply.
	alreadySent := status < 0
	if alreadySent {
		status = -status
	}
	if m.Kind != client.Continuation && usesObjectRequestContext(m.Opcode) {
		ws.releaseObjectContext(m.ID)
	}
	ws.completeConnectionMessageBeforeReply(m, status, body, func() {
		if alreadySent {
			return
		}
		if m.Kind == client.Request || m.Kind == client.FireAndForget && ws.connectionFenceCap.Load() && (status >= 300 || m.Opcode == 0x0100 || m.Opcode == 0x0101 || m.Opcode == 0x0107 || m.Opcode == client.ConnectionSync) {
			if err := ws.queueMessage(ws.ctx, client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: body}); err != nil {
				ws.close()
			}
		}
	})
}
func (ws *wsSession) subscribe(id client.ID, f client.StatsFilter) {
	ws.subMu.Lock()
	ws.subscription = id
	ws.filter = f
	ws.clearTelemetryMemory()
	ws.subMu.Unlock()
	ws.server.withStatsSnapshots(f, ws.pushStats)
}
func (ws *wsSession) unsubscribe(id client.ID) {
	ws.subMu.Lock()
	if ws.subscription == id {
		ws.subscription = client.ID{}
		ws.clearTelemetryMemory()
	}
	ws.subMu.Unlock()
}
func (ws *wsSession) pushStats(snapshot client.StatsSnapshot) {
	if ws.authorization != nil && ws.authorization.clusterPeer && checkPeerOperation(ws.server.protocolVersion(), ws.authorization.peerProfile, client.StatsSnapshotMessage) != nil {
		return
	}
	ws.subMu.Lock()
	id, f := ws.subscription, ws.filter
	ws.subMu.Unlock()
	if id == (client.ID{}) || !matches(f.Nodes, snapshot.Node) {
		return
	}
	if f.Scope == 0 {
		ws.server.mu.RLock()
		local := ws.server.cfg.Node.ID == snapshot.Node.String()
		ws.server.mu.RUnlock()
		if !local {
			return
		}
	}
	p, ok := ws.principalNow()
	if !ok || (!p.isAdmin() && !p.isPeer()) {
		return
	}
	bound, valid := statsMemoryBound(snapshot)
	if !valid {
		return
	}
	credit, available := ws.reserveMemory(bound)
	if !available {
		return
	} // latest snapshot will be offered again, no storage work
	retained := false
	defer func() {
		if !retained {
			credit.Release()
		}
	}()
	data := client.EncodeStats(filterSnapshot(snapshot, f))
	const chunk = 1 << 20
	count := (len(data) + chunk - 1) / chunk
	// Each source owns one complete pending batch; another source cannot
	// overwrite it. Coalescing never mixes incomplete snapshot fragments.
	if count > 64 {
		ws.close()
		return
	}
	batch := make([][]byte, 0, count)
	for part := 0; part < count; part++ {
		e := client.Encoder{}
		e.ID(id)
		e.ID(snapshot.Node)
		e.ID(snapshot.BootID)
		e.U64(snapshot.Sequence)
		e.U32(uint32(part))
		e.U32(uint32(count))
		e.Blob(data[part*chunk : min(len(data), (part+1)*chunk)])
		eventID, _ := parseID(newID())
		batch = append(batch, client.EncodeMessage(client.Message{Kind: client.Push, Opcode: client.StatsSnapshotMessage, ID: client.ID(eventID), Body: e.B}))
	}
	ws.subMu.Lock()
	defer ws.subMu.Unlock()
	if ws.subscription != id {
		return
	}
	retained = true // putTelemetryMemory takes credit on success AND failure
	if !ws.putTelemetryMemory(snapshot.Node, batch, credit) {
		// The consumer must reconnect/resubscribe rather than receiving silently
		// incomplete cluster telemetry when its bounded budget is exhausted.
		ws.close()
	}
}

func (ws *wsSession) releaseUploadFrame(n int) { ws.uploadFrames.release(n) }

// A refused chunk follows exactly its transfer predecessors, never blocks the
// receiver, and cannot race an admitted header or later END completion.
func (ws *wsSession) rejectUploadMemoryOrdered(parent client.ID) {
	previous, finished := ws.connectionUploadFrame(parent)
	ws.rejectUploadMemoryAfter(parent, previous, finished)
}
func (ws *wsSession) rejectUploadMemoryAfter(parent client.ID, previous <-chan struct{}, finished chan struct{}) {
	ws.loops.Add(1)
	go func() {
		defer ws.loops.Done()
		defer ws.finishConnectionUploadFrames(parent, finished)
		if previous != nil {
			select {
			case <-previous:
			case <-ws.done:
				return
			}
		}
		ws.rejectUploadMemory(parent)
	}()
}
