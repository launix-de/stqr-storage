// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func transportMemorySession(t *testing.T, physical, percent uint64) *wsSession {
	t.Helper()
	s := &Server{memory: memoryBudgetState{probe: func() (uint64, error) { return physical, nil }}}
	if err := s.memory.configure(percent); err != nil {
		t.Fatal(err)
	}
	return connectionTestSession(s)
}
func transportMemoryUsed(ws *wsSession) uint64 {
	used, _ := ws.server.memoryBudgetPool().Usage()
	return used
}
func TestTransportMemorySharedNodeAndConnectionLimits(t *testing.T) {
	a := transportMemorySession(t, 1<<30, 1)
	b := connectionTestSession(a.server)
	first, ok := a.reserveMemory(8 << 20)
	if !ok {
		t.Fatal("first")
	}
	defer first.Release()
	second, ok := b.reserveMemory(7 << 20)
	if !ok {
		t.Fatal("second")
	}
	defer second.Release()
	if _, ok = b.reserveMemory(1); ok {
		t.Fatal("node floor lost")
	}
	control, ok := b.reserveControlMemory(1 << 20)
	if !ok {
		t.Fatal("Sync headroom unavailable")
	}
	control.Release()
	scoped := transportMemorySession(t, 64<<20, 50)
	held, ok := scoped.reserveMemory(5 << 20)
	if !ok {
		t.Fatal("scope first")
	}
	defer held.Release()
	if _, ok = scoped.reserveMemory(1 << 20); ok {
		t.Fatal("per-connection cap ignored despite node capacity")
	}
}
func TestTransportMemoryRefreshPolicyPreservesLiveCredits(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 50)
	held, ok := ws.reserveMemory(20 << 20)
	if !ok {
		t.Fatal("initial policy")
	}
	ws.server.applyMemoryPolicy(1)
	if _, ok = ws.reserveMemory(1); ok {
		t.Fatal("shrink ignored")
	}
	if used := transportMemoryUsed(ws); used != 20<<20 {
		t.Fatal("live credit discarded", used)
	}
	held.Release()
	next, ok := ws.reserveMemory(1)
	if !ok {
		t.Fatal("release did not restore capacity")
	}
	next.Release()
	ws.memory.mu.Lock()
	_, limit := ws.memory.scope.Usage()
	ws.memory.mu.Unlock()
	if limit != 16<<20 {
		t.Fatal("connection policy was not refreshed", limit)
	}
}
func TestTransportMemoryParserLifetimeAndGrowth(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 1)
	request := connectionTestMessage(0x0100, client.Request)
	request.Body = bytes.Repeat([]byte{7}, 100<<10)
	m, buffer, err := ws.readMemoryMessage(bytes.NewReader(client.EncodeMessage(request)))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(m.Body, request.Body) {
		t.Fatal("body")
	}
	expected := uint64(cap(buffer.data) + 4096)
	if used := transportMemoryUsed(ws); used != expected {
		t.Fatal("capacity/scratch accounting", used, expected)
	}
	if !ws.retainInputMemory(m, buffer) || !ws.tryAdmitClientMessage(m) {
		t.Fatal("admission")
	}
	if transportMemoryUsed(ws) == 0 {
		t.Fatal("queued input uncharged")
	}
	ws.completeConnectionMessage(m, 200, nil)
	if used := transportMemoryUsed(ws); used != 0 {
		t.Fatal("completed input leaked", used)
	}
}
func TestTransportMemoryPressureLeavesSyncReadableAndTracksNoACKFailure(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 1)
	held, ok := ws.reserveMemory(15 << 20)
	if !ok {
		t.Fatal("fill retained budget")
	}
	defer held.Release()
	request := connectionTestMessage(0x0102, client.FireAndForget)
	request.Body = bytes.Repeat([]byte{1}, 1<<20)
	m, _, err := ws.readMemoryMessage(bytes.NewReader(client.EncodeMessage(request)))
	if !errors.Is(err, errTransportMemory) {
		t.Fatal("expected bounded refusal", err)
	}
	if !ws.rejectMemoryMessage(m) {
		t.Fatal("could not report retryable failure")
	}
	wire := <-ws.responses
	reply, e := client.DecodeMessage(wire)
	if e != nil {
		t.Fatal(e)
	}
	d := client.Decoder{B: reply.Body}
	if status := d.V(); status != 503 {
		t.Fatal("budget must not return413", status)
	}
	ws.releaseOutputMemory(wire)
	syncMessage := connectionTestMessage(client.ConnectionSync, client.Request)
	syncRequest, buffer, err := ws.readMemoryMessage(bytes.NewReader(client.EncodeMessage(syncMessage)))
	if err != nil {
		t.Fatal("retention blocked explicit Sync parser", err)
	}
	if !ws.retainInputMemory(syncRequest, buffer) || !ws.tryAdmitClientMessage(syncRequest) {
		t.Fatal("Sync admission")
	}
	_, status := ws.executeConnectionSync(context.Background(), syncRequest)
	if status != 503 {
		t.Fatal("failed noACK write was falsely confirmed", status)
	}
	ws.completeConnectionMessage(syncRequest, status, nil)
	if used := transportMemoryUsed(ws); used != 15<<20 {
		t.Fatal("parser/fence leaked", used)
	}
}
func TestTransportMemoryQueuedOutputLifetimeAndClose(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 1)
	m := connectionTestMessage(0x0100, client.Response)
	m.Body = bytes.Repeat([]byte{3}, 1<<20)
	if err := ws.queueMessage(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	wire := <-ws.responses
	if used := transportMemoryUsed(ws); used != uint64(len(wire)) {
		t.Fatal("dequeue freed active write", used)
	}
	if !bytes.Equal(wire, client.EncodeMessage(m)) {
		t.Fatal("wire changed")
	}
	ws.releaseOutputMemory(wire)
	if used := transportMemoryUsed(ws); used != 0 {
		t.Fatal("wire credit leaked", used)
	}
	if !ws.tryQueueMessage(m) {
		t.Fatal("nonblocking queue")
	}
	ws.close()
	ws.releaseQueuedOutputMemory()
	if used := transportMemoryUsed(ws); used != 0 {
		t.Fatal("closed queue leaked", used)
	}
	if ws.tryQueueMessage(m) {
		t.Fatal("closed admission")
	}
}
func TestTransportMemoryBlockedQueueCancelAndNonblockingPush(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 1)
	for i := 0; i < cap(ws.responses); i++ {
		ws.responses <- []byte{1}
	}
	m := connectionTestMessage(client.Ping, client.Response)
	if ws.tryQueueMessage(m) {
		t.Fatal("push blocked/full queue accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- ws.queueMessage(ctx, m) }()
	deadline := time.Now().Add(time.Second)
	for transportMemoryUsed(ws) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancel stuck")
	}
	if used := transportMemoryUsed(ws); used != 0 {
		t.Fatal("cancelled waiter leaked", used)
	}
}
func TestTransportMemoryPeerTransferCreditDoesNotCaptureBuffer(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 1)
	m := connectionTestMessage(client.Ping, client.Response)
	m.Body = []byte("reply")
	_, buffer, err := ws.readMemoryMessage(bytes.NewReader(client.EncodeMessage(m)))
	if err != nil {
		t.Fatal(err)
	}
	release := buffer.detachRelease()
	buffer.release()
	if transportMemoryUsed(ws) == 0 {
		t.Fatal("caller retained reply became uncharged")
	}
	release()
	release()
	if used := transportMemoryUsed(ws); used != 0 {
		t.Fatal("detached credit leaked", used)
	}
}
func TestTransportMemoryTelemetryReplacementAndTakenBatch(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 1)
	ws.telemetry = newStatsSendQueue()
	source := client.NewRequestID()
	makeBatch := func() [][]byte { return [][]byte{make([]byte, 128), make([]byte, 128)} }
	first, _ := ws.reserveMemory(256)
	old := makeBatch()
	if !ws.putTelemetryMemory(source, old, first) {
		t.Fatal("first")
	}
	second, _ := ws.reserveMemory(256)
	pending := makeBatch()
	if !ws.putTelemetryMemory(source, pending, second) {
		t.Fatal("replace")
	}
	if used := transportMemoryUsed(ws); used != 256 {
		t.Fatal("superseded telemetry leaked", used)
	}
	taken := ws.telemetry.take()
	third, _ := ws.reserveMemory(256)
	if !ws.putTelemetryMemory(source, makeBatch(), third) {
		t.Fatal("next")
	}
	if used := transportMemoryUsed(ws); used != 512 {
		t.Fatal("taken writer batch freed prematurely", used)
	}
	ws.releaseOutputMemory(taken[0])
	if used := transportMemoryUsed(ws); used != 512 {
		t.Fatal("partial batch release", used)
	}
	ws.releaseOutputMemory(taken[1])
	ws.clearTelemetryMemory()
	if used := transportMemoryUsed(ws); used != 0 {
		t.Fatal("telemetry leaked", used)
	}
}
func TestTransportMemoryReceiverUploadOrderPrecedesDispatch(t *testing.T) {
	ws := connectionTestSession(nil)
	header := connectionTestMessage(0x0102, client.Request)
	if !ws.admitConnectionMessage(header) {
		t.Fatal("header")
	}
	a, b := connectionTestMessage(header.Opcode, client.Continuation), connectionTestMessage(header.Opcode, client.Continuation)
	ws.markUploadFrame(a, header.ID)
	ws.markUploadFrame(b, header.ID)
	beforeB, finishB := ws.takeUploadFrame(b, header.ID)
	beforeA, finishA := ws.takeUploadFrame(a, header.ID)
	if beforeA != ws.connectionJobs[header.ID].headerReady || beforeB != finishA {
		t.Fatal("dispatch order replaced receiver order")
	}
	ws.connectionHeaderReady(header.ID)
	ws.finishConnectionUploadFrames(header.ID, finishA)
	ws.finishConnectionUploadFrames(header.ID, finishB)
}

func TestTransportMemoryFailureCreditSurvivesOverlappingFence(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 1)
	work := connectionTestMessage(0x102, client.FireAndForget)
	if !ws.admitConnectionMessage(work) {
		t.Fatal("work")
	}
	first := connectionTestMessage(client.ConnectionSync, client.Request)
	if !ws.admitConnectionMessage(first) {
		t.Fatal("first")
	}
	ws.completeConnectionMessage(work, 503, client.ResponseBody(503, nil, "refused"))
	later := connectionTestMessage(client.ConnectionSync, client.Request)
	if !ws.admitConnectionMessage(later) {
		t.Fatal("later")
	}
	_, status := ws.executeConnectionSync(context.Background(), later)
	if status != 503 {
		t.Fatal(status)
	}
	ws.completeConnectionMessage(later, status, nil)
	if used := transportMemoryUsed(ws); used == 0 {
		t.Fatal("earlier fence lost retained job/failure credit")
	}
	_, status = ws.executeConnectionSync(context.Background(), first)
	if status != 503 {
		t.Fatal(status)
	}
	ws.completeConnectionMessage(first, status, nil)
	if used := transportMemoryUsed(ws); used != 0 {
		t.Fatal("last fence leaked", used)
	}
}

func TestTransportMemorySub8MiBFrameHasNoArbitraryBudget413(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 1)
	m := connectionTestMessage(0x102, client.Request)
	m.Body = make([]byte, 7<<20)
	decoded, buffer, err := ws.readMemoryMessage(bytes.NewReader(client.EncodeMessage(m)))
	if err != nil {
		t.Fatal("legal frame below8MiB could not be admitted", err)
	}
	if len(decoded.Body) != len(m.Body) {
		t.Fatal("truncated frame")
	}
	buffer.release()
	if used := transportMemoryUsed(ws); used != 0 {
		t.Fatal("leaked", used)
	}
}
func TestTransportMemoryRejectsForgedControlKindBeforeBodyAllocation(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 1)
	ws.conn = &websocket.Conn{}
	m := connectionTestMessage(client.ConnectionSync, client.Push)
	m.Body = make([]byte, 1<<20)
	r := bytes.NewReader(client.EncodeMessage(m))
	_, _, err := ws.readMemoryMessage(r)
	if !errors.Is(err, client.ErrProtocol) || r.Len() != len(m.Body) || transportMemoryUsed(ws) != 0 {
		t.Fatal("forged kind allocated or consumed body", err, r.Len(), transportMemoryUsed(ws))
	}
}
func TestTransportMemoryTouchLedgerIsChargedUntilRetired(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 1)
	a, b := &volume.Volume{}, &volume.Volume{}
	ws.observeConnectionVolume(a, 1)
	ws.observeConnectionVolume(a, 2)
	ws.observeConnectionVolume(b, 1)
	if used := transportMemoryUsed(ws); used != 1024 {
		t.Fatal("touch ledger not charged once pervolume", used)
	}
	ws.fenceMu.Lock()
	ws.releaseConnectionTrackingMemory()
	ws.fenceMu.Unlock()
	if used := transportMemoryUsed(ws); used != 0 {
		t.Fatal("closed touch ledger leaked", used)
	}
}

func TestTransportMemoryTunnelBuffersRemainBoundedAndCancel(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 1)
	_, credit, err := ws.server.reserveBucketTunnelMemory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	incoming := make(chan *websocket.Conn, 2)
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, e := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if e == nil {
			incoming <- c
		}
	}))
	defer host.Close()
	dial := func() (*websocket.Conn, *websocket.Conn) {
		c, _, e := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(host.URL, "http"), nil)
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { c.Close() })
		server := <-incoming
		t.Cleanup(func() { server.Close() })
		return c, server
	}
	sender, source := dial()
	receiver, target := dial()
	stopped := make(chan error, 1)
	go func() { stopped <- relayBucketMessages(target, source, make([]byte, bucketTunnelCopyBuffer)) }()
	payload := bytes.Repeat([]byte{7}, 7<<20)
	written := make(chan error, 1)
	go func() { written <- sender.WriteMessage(websocket.BinaryMessage, payload) }()
	receiver.SetReadDeadline(time.Now().Add(5 * time.Second))
	kind, reader, err := receiver.NextReader()
	if err != nil || kind != websocket.BinaryMessage {
		t.Fatal(kind, err)
	}
	hash := sha256.New()
	n, err := io.Copy(hash, reader)
	if err != nil || n != int64(len(payload)) {
		t.Fatal(n, err)
	}
	expected := sha256.Sum256(payload)
	if !bytes.Equal(hash.Sum(nil), expected[:]) {
		t.Fatal("opaque relay changed payload")
	}
	if err = <-written; err != nil {
		t.Fatal(err)
	}
	if used := transportMemoryUsed(ws); used != bucketTunnelMemoryBytes {
		t.Fatal("relay retained payload or lost live buffer credit", used)
	}
	// Abort a second fragmented input before its final frame. The relay must
	// never close its writer successfully and certify a shortened native message.
	partial, e := sender.NextWriter(websocket.BinaryMessage)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = partial.Write(make([]byte, 128<<10)); e != nil {
		t.Fatal(e)
	}
	sender.Close()
	select {
	case e = <-stopped:
		if e == nil {
			t.Fatal("truncated source reported success")
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled relay did not stop")
	}
	target.Close()
	_, incomplete, e := receiver.NextReader()
	if e == nil {
		if _, e = io.Copy(io.Discard, incomplete); e == nil {
			t.Fatal("truncated request became a complete short message")
		}
	}
	credit.Release()
	if used := transportMemoryUsed(ws); used != 0 {
		t.Fatal("closed tunnel leaked", used)
	}
}
func TestTransportMemoryTunnelAdmissionCannotConsumeSyncHeadroom(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 1)
	held, ok := ws.reserveMemory(15 << 20)
	if !ok {
		t.Fatal("pressure")
	}
	defer held.Release()
	if _, credit, err := ws.server.reserveBucketTunnelMemory(context.Background()); !errors.Is(err, errTransportMemory) || credit != nil {
		t.Fatal("tunnel bypassed retained/control split", err)
	}
	if used := transportMemoryUsed(ws); used != 15<<20 {
		t.Fatal("failed tunnel admission leaked", used)
	}
}

func TestTransportMemoryPeerErrorAndEmptyRepliesDoNotEscapeReleasedBacking(t *testing.T) {
	for _, q := range []struct {
		name string
		body []byte
		err  error
	}{
		{"error", []byte("untrusted error payload"), errors.New("rejected")},
		{"empty", make([]byte, 0, 4096), nil},
	} {
		t.Run(q.name, func(t *testing.T) {
			ws := transportMemorySession(t, 1<<30, 1)
			credit, ok := ws.reserveMemory(4096)
			if !ok {
				t.Fatal("credit")
			}
			body, err := finishPeerReply(peerReply{body: q.body, err: q.err, release: credit.Release})
			if body != nil || err != q.err {
				t.Fatal("released backing escaped", body, err)
			}
			if used := transportMemoryUsed(ws); used != 0 {
				t.Fatal("reply credit leaked", used)
			}
		})
	}
}

func TestTransportMemoryTunnelDialDiagnosticIsBoundedAndClosesBody(t *testing.T) {
	body := &transportDiagnosticBody{Reader: bytes.NewReader(bytes.Repeat([]byte("x"), 4096))}
	err := bucketTunnelDialError(&http.Response{StatusCode: 409, Body: body})
	if !body.closed || body.Len() != 3072 || !strings.Contains(err.Error(), "HTTP 409") || len(err.Error()) > 1200 {
		t.Fatal("lost or unbounded diagnostic", body.closed, body.Len(), err)
	}
	escaped := bucketTunnelDialError(&http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader("refused\nretry"))})
	if strings.Contains(escaped.Error(), "\n") {
		t.Fatal("unescaped remote body", escaped)
	}
}

type transportDiagnosticBody struct {
	*bytes.Reader
	closed bool
}

func (b *transportDiagnosticBody) Close() error { b.closed = true; return nil }

func TestTransportMemoryInlineRangeCapacityAndBoundary(t *testing.T) {
	ws := transportMemorySession(t, 1<<30, 50)
	e := client.Encoder{B: make([]byte, 80)}
	e.U16(0x103)
	e.U64(123)
	e.Bool(true)
	e.U64(2 << 20)
	e.Bool(false)
	e.Bool(true)
	e.U64(43)
	e.Blob([]byte("compare"))
	e.U8(0)
	e.U64(1 << 20)
	e.Blob(bytes.Repeat([]byte{0xab}, 1<<20))
	frame := client.EncodeMessage(client.Message{Kind: client.Request, Opcode: client.ObjectAccepted, ID: client.NewRequestID(), Body: e.B})
	for _, wire := range [][]byte{frame, frame[:len(frame)-1], append(bytes.Clone(frame), 7)} {
		for _, split := range []int{24, 250} {
			msg, buf, err := ws.readMemoryMessage(io.MultiReader(bytes.NewReader(wire[:split]), bytes.NewReader(wire[split:])))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(client.EncodeMessage(msg), wire) {
				t.Fatal("lost frame boundary")
			}
			if len(wire) == len(frame) && cap(msg.Body) != len(e.B) {
				t.Fatal("overallocated inline body", cap(msg.Body))
			}
			buf.release()
			if used := transportMemoryUsed(ws); used != 0 {
				t.Fatal("retained input", used)
			}
		}
	}
}
