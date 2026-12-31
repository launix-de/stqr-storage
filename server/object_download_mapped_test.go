// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

type mappedIdentityWriter struct {
	header, payload []byte
	calls           int
	closed          bool
	fail            int
}

func (w *mappedIdentityWriter) Write(p []byte) (int, error) {
	w.calls++
	if w.fail == w.calls {
		return 0, io.ErrClosedPipe
	}
	want := w.header
	if w.calls == 2 {
		want = w.payload
	}
	if len(p) != len(want) || len(p) > 0 && &p[0] != &want[0] {
		return 0, errors.New("copied header or borrowed payload")
	}
	return len(p), nil
}
func (w *mappedIdentityWriter) Close() error { w.closed = true; return nil }
func TestMappedDownloadWritesBorrowedPayload(t *testing.T) {
	header := []byte("header")
	payload := bytes.Repeat([]byte("p"), 1<<20)
	view := volume.ReadView{Length: uint64(len(payload)), Segments: []volume.ReadSegment{{Data: payload, Length: uint64(len(payload)), Borrowed: true}}}
	w := &mappedIdentityWriter{header: header, payload: payload}
	if count, err := writeMappedFrame(w, header, view); err != nil || count != uint64(len(payload)) || w.calls != 2 || !w.closed {
		t.Fatal(count, err, w)
	}
	if n := testing.AllocsPerRun(20, func() {
		w.calls = 0
		w.closed = false
		if _, err := writeMappedFrame(w, header, view); err != nil {
			panic(err)
		}
	}); n != 0 {
		t.Fatal("frame output allocated", n)
	}
	for _, fail := range []int{1, 2} {
		w.calls = 0
		w.closed = false
		w.fail = fail
		if _, err := writeMappedFrame(w, header, view); !errors.Is(err, io.ErrClosedPipe) || w.closed {
			t.Fatal("partial frame flushed", err, w)
		}
	}
}

type mappedBlockedConn struct {
	net.Conn
	observe           func([]byte)
	armed             atomic.Bool
	entered           chan struct{}
	closed            chan struct{}
	release           chan struct{}
	once, enteredOnce sync.Once
}

func (c *mappedBlockedConn) Write(p []byte) (int, error) {
	if c.observe != nil {
		c.observe(p)
	}
	if c.armed.Load() {
		c.enteredOnce.Do(func() { close(c.entered) })
		select {
		case <-c.closed:
			return 0, net.ErrClosed
		case <-c.release:
		}
	}
	return c.Conn.Write(p)
}
func (c *mappedBlockedConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

type mappedListener struct {
	net.Listener
	accepted chan *mappedBlockedConn
}

func (l mappedListener) Accept() (net.Conn, error) {
	c, e := l.Listener.Accept()
	if e != nil {
		return nil, e
	}
	wrapped := &mappedBlockedConn{Conn: c, entered: make(chan struct{}), closed: make(chan struct{}), release: make(chan struct{})}
	l.accepted <- wrapped
	return wrapped, nil
}

func mappedSocket(t *testing.T, s *Server) (*wsSession, *websocket.Conn, *mappedBlockedConn) {
	t.Helper()
	ready := make(chan *wsSession, 1)
	accepted := make(chan *mappedBlockedConn, 1)
	host := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{WriteBufferSize: wsHeaderBuffer}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		ready <- &wsSession{server: s, conn: conn, ctx: context.Background(), done: make(chan struct{})}
	}))
	host.Listener = mappedListener{host.Listener, accepted}
	host.Start()
	t.Cleanup(host.Close)
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(host.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	ws := <-ready
	ws.borrowedWrites = make(chan borrowedWriteJob)
	go func() {
		for {
			select {
			case <-ws.done:
				return
			case job := <-ws.borrowedWrites:
				job.done <- job.run()
			}
		}
	}()
	t.Cleanup(ws.close)
	return ws, c, <-accepted
}

func TestMappedDownloadWireAndCancellation(t *testing.T) {
	s, reader, writer, ctx := subscriptionClients(t)
	id := client.ObjectID{121}
	payload := bytes.Repeat([]byte("mapped"), 4096)
	if _, err := writer.Put(ctx, id, payload, client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	b, err := s.Bucket(volume.ID(reader.BucketID()))
	if err != nil {
		t.Fatal(err)
	}
	p := userPrincipal(t, s)
	for _, ranged := range []bool{false, true} {
		ws, c, _ := mappedSocket(t, s)
		op := &objectMutation{bucket: b, object: volume.ObjectID(id)}
		m := client.Message{Kind: client.Request, Opcode: 0x100, ID: client.NewRequestID()}
		length := uint64(math.MaxUint64)
		e := client.Encoder{}
		e.ID(reader.BucketID())
		e.B = append(e.B, id[:]...)
		e.U64(0)
		e.U64(0)
		e.ID(client.ID{})
		if ranged {
			m.Opcode = 0x101
			op.offset = 7
			length = 37
			e.U64(op.offset)
			e.U64(length)
		}
		e.Bool(false)
		m.Body = e.B
		body, status, err := s.executeObjects(m, nil, p)
		if err != nil {
			t.Fatal(err)
		}
		want := client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: s.durabilityResponse(status, body, b.ID())})
		done := make(chan error, 1)
		go func() {
			sent, code, _, err := ws.directObjectDownload(ctx, m, p, op, length, nil, client.ID{})
			if !sent || code != status {
				err = errors.New("response not sent")
			}
			done <- err
		}()
		_, got, err := c.ReadMessage()
		if err != nil || !bytes.Equal(got, want) {
			t.Fatal("wire encoding differs", len(got), len(want), err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	// A condition error is returned before acquiring a frame writer.
	ws, _, blocked := mappedSocket(t, s)
	op := &objectMutation{bucket: b, object: volume.ObjectID(id)}
	m := client.Message{Kind: client.Request, Opcode: 0x100, ID: client.NewRequestID()}
	if sent, _, _, err := ws.directObjectDownload(ctx, m, p, op, 100, &volume.Options{Compare: []byte("wrong")}, client.ID{}); sent || !errors.Is(err, volume.ErrPrecondition) {
		t.Fatal("condition emitted frame", sent, err)
	}
	// Deterministic network backpressure after NextWriter: cancellation must close
	// the partial frame and release the volume handle, not emit an error frame.
	blocked.armed.Store(true)
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan bool, 1)
	go func() {
		sent, _, _, err := ws.directObjectDownload(cancelCtx, m, p, op, math.MaxUint64, nil, client.ID{})
		done <- sent && err != nil
	}()
	select {
	case <-blocked.entered:
	case <-time.After(time.Second):
		t.Fatal("network write did not start")
	}
	cancel()
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("partial frame failure not marked sent")
		}
	case <-time.After(time.Second):
		t.Fatal("cancel did not release mapped writer")
	}
	if _, err := writer.Put(ctx, id, []byte("unlocked"), client.PutOptions{Accepted: true}); err != nil {
		t.Fatal("volume stayed locked", err)
	}
}

func TestMappedDownloadQueuedCancellation(t *testing.T) {
	ws := &wsSession{done: make(chan struct{}), borrowedWrites: make(chan borrowedWriteJob)}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// No server/bucket is needed: a queued job must not even begin storage I/O.
	if sent, _, _, err := ws.directObjectDownload(ctx, client.Message{}, principal{}, nil, 0, nil, client.ID{}); sent || !errors.Is(err, context.Canceled) {
		t.Fatal(sent, err)
	}
	close(ws.done)
	if sent, _, _, err := ws.directObjectDownload(context.Background(), client.Message{}, principal{}, nil, 0, nil, client.ID{}); sent || !errors.Is(err, context.Canceled) {
		t.Fatal(sent, err)
	}
}

func TestMappedDownloadRetiresConnectionWork(t *testing.T) {
	_, reader, writer, ctx := subscriptionClients(t)
	id := client.ObjectID{122}
	if _, err := writer.Put(ctx, id, []byte("mapped reply"), client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 16; i++ {
		if data, _, err := reader.Get(ctx, id); err != nil || string(data) != "mapped reply" {
			t.Fatal(string(data), err)
		}
	}
	fenceCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := reader.Sync(fenceCtx); err != nil {
		t.Fatal("direct replies left unfinished connection jobs", err)
	}
}

func TestMappedDownloadRejectsBindingBeforeFrame(t *testing.T) {
	s := startDaemonTestNode(t, t.TempDir()+"/node.yaml", nil, false).node
	addTestVolume(t, s, "mapped-owner", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, s, "mapped-owner")
	id := volume.ObjectID{124}
	p := quotaPrincipal(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := b.Put(ctx, p, id, []byte("bound"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	ctx = context.WithValue(ctx, objectBindingKey{}, objectBinding{bucket: volume.ID{0xde}, object: id})
	ws := &wsSession{server: s}
	op := &objectMutation{bucket: b, object: id}
	if sent, _, _, err := ws.directObjectDownload(ctx, client.Message{}, p, op, 5, nil, client.ID{}); sent || statusOf(err) != 400 {
		t.Fatal("wrong binding emitted response", sent, err)
	}
}

func TestMappedDownloadFragmentCaptureReleasesLockBeforeNetwork(t *testing.T) {
	s, reader, writer, ctx := subscriptionClients(t)
	id := client.ObjectID{125}
	payload := bytes.Repeat([]byte("f"), 1<<20)
	if _, err := writer.Put(ctx, id, payload, client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	b, err := s.Bucket(volume.ID(reader.BucketID()))
	if err != nil {
		t.Fatal(err)
	}
	ws, c, blocked := mappedSocket(t, s)
	blocked.armed.Store(true)
	op := &objectMutation{bucket: b, object: volume.ObjectID(id)}
	done := make(chan error, 1)
	principal := userPrincipal(t, s)
	go func() {
		sent, _, _, err := ws.directObjectDownload(ctx, client.Message{}, principal, op, 1<<20, nil, client.ID{})
		if !sent && err == nil {
			err = errors.New("fragmented snapshot reread through dispatch")
		}
		done <- err
	}()
	select {
	case <-blocked.entered:
	case <-time.After(time.Second):
		t.Fatal("capture did not reach socket")
	}
	mutationCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if _, err := writer.Put(mutationCtx, id, []byte("new content"), client.PutOptions{Accepted: true}); err != nil {
		t.Fatal("owned capture retained volume lock", err)
	}
	close(blocked.release)
	_, got, err := c.ReadMessage()
	if err != nil || !bytes.HasSuffix(got, payload) {
		t.Fatal("captured snapshot changed during concurrent put", len(got), err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestMappedDownloadCloneLocalAndInherited(t *testing.T) {
	s, reader, writer, ctx := subscriptionClients(t)
	id := client.ObjectID{126}
	payload := []byte("local clone source")
	if _, err := writer.Put(ctx, id, payload, client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	source, err := s.Bucket(volume.ID(reader.BucketID()))
	if err != nil {
		t.Fatal(err)
	}
	target, _ := createProtocolBucket(t, s, "mapped-inherited")
	if err := referenceAdminClone(t, s, source, target); err != nil {
		t.Fatal(err)
	}
	if len(source.storageDescription().ClonePeers) == 0 {
		t.Fatal("source has no clone edges")
	}
	p := userPrincipal(t, s)
	ws, c, _ := mappedSocket(t, s)
	done := make(chan error, 1)
	go func() {
		sent, _, _, err := ws.directObjectDownload(ctx, client.Message{}, p, &objectMutation{bucket: source, object: volume.ObjectID(id)}, 1024, nil, client.ID{})
		if !sent && err == nil {
			err = errors.New("local clone source skipped mapped path")
		}
		done <- err
	}()
	_, wire, err := c.ReadMessage()
	if err != nil || !bytes.HasSuffix(wire, payload) {
		t.Fatal("local source reply", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// An inherited missing object must return to dispatch before beginning a frame
	// or doing peer/COW I/O in the sole socket writer.
	inherited := &wsSession{server: s}
	if sent, _, _, err := inherited.directObjectDownload(ctx, client.Message{}, p, &objectMutation{bucket: target, object: volume.ObjectID(id)}, 1024, nil, client.ID{}); sent || err != nil {
		t.Fatal("inherited read did not defer to COW path", sent, err)
	}
	if got, _, err := target.Get(ctx, p, volume.ObjectID(id)); err != nil || !bytes.Equal(got, payload) {
		t.Fatal("inherited fallback", string(got), err)
	}
}

func TestMappedDownloadReusesFullPinForStreaming(t *testing.T) {
	s, reader, writer, ctx := subscriptionClients(t)
	id := client.ObjectID{0x73}
	data := bytes.Repeat([]byte{0x42}, inlineObjectDownload+73)
	if _, err := writer.Put(ctx, id, data, client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	b, err := s.Bucket(volume.ID(reader.BucketID()))
	if err != nil {
		t.Fatal(err)
	}
	ws := &wsSession{server: s}
	op := &objectMutation{bucket: b, object: volume.ObjectID(id), offset: 7}
	sent, _, read, err := ws.directObjectDownload(ctx, client.Message{}, userPrincipal(t, s), op, math.MaxUint64, nil, client.ID{})
	if sent || err != nil || read == nil {
		t.Fatal("missing stream pin", sent, err)
	}
	defer read.Close()
	var buf bytes.Buffer
	if _, err = read.WriteTo(&buf); err != nil || !bytes.Equal(buf.Bytes(), data[7:]) {
		t.Fatal("incomplete range", buf.Len(), err)
	}
}

// Inspect the slice delivered to the network after Gorilla framing. A real
// TCPConn consumes the same buffers using writev instead of separate writes.
func TestMappedDownloadPageReachesSocket(t *testing.T) {
	ws, peer, wire := mappedSocket(t, nil)
	data := bytes.Repeat([]byte{0xab}, 4096)
	borrowed := false
	wire.observe = func(p []byte) {
		if len(p) == len(data) && &p[0] == &data[0] {
			borrowed = true
		}
	}
	writer, err := ws.conn.(*websocket.Conn).NextWriter(websocket.BinaryMessage)
	if err != nil {
		t.Fatal(err)
	}
	view := volume.ReadView{Length: uint64(len(data)), Segments: []volume.ReadSegment{{Data: data, Length: uint64(len(data)), Borrowed: true}}}
	if _, err = writeMappedFrame(writer, []byte{7}, view); err != nil {
		t.Fatal(err)
	}
	if !borrowed {
		t.Fatal("WebSocket copied the entire page")
	}
	peer.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, p, err := peer.ReadMessage()
	if err != nil || len(p) != 1+len(data) || p[0] != 7 || !bytes.Equal(p[1:], data) {
		t.Fatalf("invalid frame: length=%d, err=%v", len(p), err)
	}
}

// Observe entry to the read path without depending on scheduler timing.
type observedReadContext struct {
	context.Context
	once    sync.Once
	entered chan struct{}
}

func (c *observedReadContext) Err() error {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Err()
}

func TestMappedDownloadReadyKeyOvertakesBlockedKey(t *testing.T) {
	s, reader, writer, ctx := subscriptionClients(t)
	b, err := s.Bucket(volume.ID(reader.BucketID()))
	if err != nil {
		t.Fatal(err)
	}
	p := userPrincipal(t, s)
	fast, slow := volume.ObjectID{17}, volume.ObjectID{18}
	// Avoid a stripe shared with the bucket, user, inventory or second GET.
	probe, err := acquireObjectAdmission(ctx, b, p, fast, volume.ID{}, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	for probe.guard.Covers(stripelock.Object(b.ID(), slow), false) {
		slow[31]++
	}
	probe.Close()
	for _, id := range []volume.ObjectID{fast, slow} {
		if _, err := writer.Put(ctx, client.ObjectID(id), id[:], client.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	ws, peer, _ := mappedSocket(t, s)
	guard := stripelock.Lock(stripelock.Object(b.ID(), slow))
	defer guard.Close()
	results := make(chan error, 2)
	get := func(c context.Context, id volume.ObjectID) {
		msg := client.Message{Kind: client.Request, Opcode: 0x100, ID: client.ID{id[0]}}
		_, _, _, err := ws.directObjectDownload(c, msg, p, &objectMutation{bucket: b, object: id}, 32, nil, client.ID{})
		results <- err
	}
	first := &observedReadContext{Context: ctx, entered: make(chan struct{})}
	go get(first, slow)
	<-first.entered
	go get(ctx, fast)
	peer.SetReadDeadline(time.Now().Add(5 * time.Second))
	for _, id := range []volume.ObjectID{fast, slow} {
		_, raw, err := peer.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		m, err := client.DecodeMessage(raw)
		if err != nil || m.ID != (client.ID{id[0]}) || !bytes.HasSuffix(m.Body, id[:]) {
			t.Fatal("unexpected response", m.ID, err)
		}
		guard.Close()
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
}

func TestMappedDownloadSegmentBudget(t *testing.T) {
	buf := make([]byte, 1<<20)
	var view volume.ReadView
	for i := 0; i < len(buf); i += volume.PageSize {
		view.Segments = append(view.Segments, volume.ReadSegment{Data: buf[i : i+volume.PageSize], Length: volume.PageSize})
	}
	if !mappedDownloadFits(view, true) || mappedDownloadFits(view, false) {
		t.Fatal("contiguous pages have different UDP and WebSocket budgets")
	}
	for i := range view.Segments {
		view.Segments[i] = volume.ReadSegment{Data: buf[2*i : 2*i+1], Length: 1}
	}
	if mappedDownloadFits(view, true) {
		t.Fatal("unbounded scatter list")
	}
}
