// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

func TestCompatibilityMemoryAdmissionPrecedesSourceConsumption(t *testing.T) {
	before, limit := compatibilityMemory.Usage()
	held, e := compatibilityMemory.Reserve(context.Background(), nil, limit-before)
	if e != nil {
		t.Fatal(e)
	}
	defer held.Release()
	for _, prepare := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		if prepare {
			_, e = preparePayload(ctx, failingReader{}, 1024)
		} else {
			_, e = newReplaySource(ctx, failingReader{}, 1024)
		}
		cancel()
		if !errors.Is(e, context.DeadlineExceeded) {
			t.Fatalf("allocated/read before byte admission: %v", e)
		}
	}
}
func TestCompatibilityMemoryCreditsReleaseOnEveryOwnedExit(t *testing.T) {
	before, _ := compatibilityMemory.Usage()
	ctx := context.Background()
	source := func() io.Reader { return struct{ io.Reader }{bytes.NewReader(make([]byte, 1024))} }
	r, e := newReplaySource(ctx, source(), 1024)
	if e != nil {
		t.Fatal(e)
	}
	during, _ := compatibilityMemory.Usage()
	if during != before+1024 {
		t.Fatalf("uncharged allocation: %d", during)
	}
	r.Close()
	r.Close()
	if _, e = newReplaySource(ctx, source(), 2048); !errors.Is(e, io.ErrUnexpectedEOF) {
		t.Fatal(e)
	}
	p, e := preparePayload(ctx, source(), 1024)
	if e != nil {
		t.Fatal(e)
	}
	p.close()
	p.close()
	if _, e = preparePayload(ctx, source(), 2048); !errors.Is(e, io.ErrUnexpectedEOF) {
		t.Fatal(e)
	}
	store := newFencedS3Store()
	_, e = NewS3(store).Put(ctx, "bad-checksum", source(), 1024, S3PutOptions{ContentMD5: "invalid"})
	if !errors.Is(e, ErrS3Checksum) {
		t.Fatal(e)
	}
	after, _ := compatibilityMemory.Usage()
	if after != before {
		t.Fatalf("retained compatibility charge: before%d/after%d", before, after)
	}
}

func TestQueuedFireAndForgetKeepsCreditUntilActualDiscard(t *testing.T) {
	before, _ := wireMemory.Usage()
	transport := &objectTransport{send: make(chan outboundObject, 1), done: make(chan struct{})}
	if e := transport.enqueue(context.Background(), outboundObject{message: Message{Kind: FireAndForget, Opcode: 5, Body: make([]byte, 1024)}}, false); e != nil {
		t.Fatal(e)
	}
	during, _ := wireMemory.Usage()
	if during <= before {
		t.Fatal("queued fire-and-forget released byte credit at enqueue return")
	}
	queued := <-transport.send
	queued.credit.Release()
	after, _ := wireMemory.Usage()
	if after != before {
		t.Fatal("discard did not release frame credit")
	}
	close(transport.done)
	if e := transport.enqueue(context.Background(), outboundObject{}, false); !errors.Is(e, ErrClosed) {
		t.Fatal(e)
	}
	after, _ = wireMemory.Usage()
	if after != before {
		t.Fatal("closed enqueue leaked byte credit")
	}
}
func TestReceiveBudgetExhaustionAbortsOnlyAffectedRequest(t *testing.T) {
	before, limit := receiveMemory.Usage()
	held, e := receiveMemory.Reserve(context.Background(), nil, limit-before)
	if e != nil {
		t.Fatal(e)
	}
	defer held.Release()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	id, other := NewRequestID(), NewRequestID()
	p := &pendingObject{messageReady: make(chan struct{}, 1), reply: make(chan wireReply, 1), stopDelivery: cancel}
	transport := &objectTransport{pending: map[ID]*pendingObject{id: p, other: {}}, send: make(chan outboundObject, 1), done: make(chan struct{})}
	transport.queueReply(id, Message{Kind: Push, Opcode: 13, Body: make([]byte, 64)})
	result := <-p.reply
	var local *incomingTransferError
	if !errors.As(result.err, &local) || !errors.Is(result.err, ErrWouldBlock) {
		t.Fatalf("missing local budget error: %v", result.err)
	}
	select {
	case <-ctx.Done():
	default:
		t.Fatal("delivery worker not cancelled")
	}
	if transport.pending[other] == nil {
		t.Fatal("unrelated request was terminated")
	}
	select {
	case <-transport.done:
		t.Fatal("shared connection closed")
	default:
	}
	queued := <-transport.send
	queued.credit.Release()
}

func TestReceiptBudgetBackpressureLeavesFenceProgressAvailable(t *testing.T) {
	before, limit := receiptMemory.Usage()
	held, e := receiptMemory.Reserve(context.Background(), nil, limit-before)
	if e != nil {
		t.Fatal(e)
	}
	defer held.Release()
	transport := &objectTransport{capabilities: CapabilityConnectionSync, send: make(chan outboundObject, 1), done: make(chan struct{})}
	write := Message{Kind: FireAndForget, Opcode: ObjectAccepted, ID: NewRequestID(), Body: make([]byte, 82)}
	if e = transport.enqueueOperation(context.Background(), write, true); !errors.Is(e, ErrWouldBlock) {
		t.Fatalf("receipt state was admitted without bytes: %v", e)
	}
	fence := Message{Kind: Request, Opcode: ConnectionSync, ID: NewRequestID()}
	if e = transport.enqueueOperation(context.Background(), fence, false); e != nil {
		t.Fatalf("receipt exhaustion blocked the fence that can release it: %v", e)
	}
	queued := <-transport.send
	queued.credit.Release()
}
func TestClientCloseReleasesRetiredUnsyncedReceiptCredits(t *testing.T) {
	before, _ := receiptMemory.Usage()
	peer, host := newWirePeer(t)
	peer.helloCaps.Store(CapabilityConnectionSync | CapabilityDurability)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, e := Dial(ctx, host.URL, "user", "credential", peer.bucket, "fs")
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if e = c.PutAsync(ctx, ObjectID{61}, []byte("accepted"), PutOptions{}); e != nil {
		t.Fatal(e)
	}
	old := c.transport
	during, _ := receiptMemory.Usage()
	if during != before+256 {
		t.Fatalf("unsynced FF tracking uncharged: %d", during)
	}
	for peer.commits.Load() == 0 {
		select {
		case <-ctx.Done():
			t.Fatal("write did not reach peer")
		case <-time.After(time.Millisecond):
		}
	}
	old.fail(io.EOF)
	if _, e = c.Stat(ctx, ObjectID{61}); e != nil {
		t.Fatal(e)
	}
	if c.transport == old {
		t.Fatal("test did not replace transport")
	}
	if e = c.Close(); e != nil {
		t.Fatal(e)
	}
	after, _ := receiptMemory.Usage()
	if after != before {
		t.Fatalf("retired socket retained credits after Close: %d/%d", before, after)
	}
	if peer.fences.Load() != 0 {
		t.Fatal("Close performed an unsolicited Sync")
	}
}

func TestEmbeddedNodeBudgetAdmissionIsNonblockingAndRollsBackClass(t *testing.T) {
	node := memorybudget.New(4096)
	ctx := WithMemoryBudget(context.Background(), node)
	before, _ := compatibilityMemory.Usage()
	credit, e := reserveSDKMemory(ctx, compatibilityMemory, 1024, true)
	if e != nil {
		t.Fatal(e)
	}
	used, _ := node.Usage()
	if used != 1024 {
		t.Fatalf("node allocation not charged: %d", used)
	}
	credit.Release()
	credit.Release()
	held, e := node.Reserve(context.Background(), nil, 4096)
	if e != nil {
		t.Fatal(e)
	}
	_, e = newReplaySource(ctx, failingReader{}, 1024)
	if !errors.Is(e, ErrWouldBlock) {
		t.Fatalf("node pressure did not reject before reading: %v", e)
	}
	after, _ := compatibilityMemory.Usage()
	if after != before {
		t.Fatal("class credit retained while node admission failed")
	}
	held.Release()
	used, _ = node.Usage()
	if used != 0 {
		t.Fatal("node credits not released")
	}
}
func TestDialRetainsEmbeddingBudgetForSubsequentOperations(t *testing.T) {
	node := memorybudget.New(8 << 20)
	peer, host := newWirePeer(t)
	ctx, cancel := context.WithTimeout(WithMemoryBudget(context.Background(), node), 3*time.Second)
	defer cancel()
	c, e := Dial(ctx, host.URL, "user", "credential", peer.bucket, "fs")
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	beforeClass, _ := compatibilityMemory.Usage()
	node.SetLimit(0)
	_, e = c.PutFrom(context.Background(), ObjectID{62}, failingReader{}, 1024, PutOptions{})
	if !errors.Is(e, ErrWouldBlock) {
		t.Fatalf("subsequent operation escaped embedding budget: %v", e)
	}
	if peer.nativeHeaders.Load() != 0 {
		t.Fatal("node budget rejected after submitting mutation")
	}
	if afterClass, _ := compatibilityMemory.Usage(); afterClass != beforeClass {
		t.Fatal("failed node admission retained class credit", beforeClass, afterClass)
	}
	// The HELLO writer may still be returning from WriteMessage after its
	// response reached Dial. Keep that in-flight frame charged until it returns;
	// Close joins the socket workers and establishes the exact zero-use boundary.
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	used, _ := node.Usage()
	if used != 0 {
		t.Fatalf("failed node admission retained bytes after Close: %d", used)
	}
}

// sdkPostWriteConn makes the legal scheduling gap deterministic: the peer has
// received the frame, while the client's WriteMessage still owns its buffers.
type sdkPostWriteConn struct {
	net.Conn
	armed            bool
	entered, release chan struct{}
	unblock          sync.Once
}

func (c *sdkPostWriteConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	if c.armed && err == nil && n == len(b) {
		c.armed = false
		close(c.entered)
		<-c.release
	}
	return n, err
}
func (c *sdkPostWriteConn) resume() { c.unblock.Do(func() { close(c.release) }) }

func TestSDKHandshakeWireCreditLivesUntilWriterReturns(t *testing.T) {
	node := memorybudget.New(8 << 20)
	peer, host := newWirePeer(t)
	ctx, cancel := context.WithTimeout(WithMemoryBudget(context.Background(), node), 3*time.Second)
	defer cancel()
	gate := &sdkPostWriteConn{entered: make(chan struct{}), release: make(chan struct{})}
	dialer := websocket.Dialer{Subprotocols: []string{"stqr.v2"}, NetDialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		gate.Conn = conn
		return gate, nil
	}}
	request := &http.Request{Header: make(http.Header)}
	request.SetBasicAuth("user", "credential")
	request.Header.Set(BucketHeader, peer.bucket.String())
	request.Header.Set(FormatHeader, "fs")
	conn, _, err := dialer.DialContext(ctx, strings.Replace(host.URL, "http://", "ws://", 1)+"/api/ws", request.Header)
	if err != nil {
		t.Fatal(err)
	}
	gate.armed = true // HTTP upgrade has completed; only the transport writer follows.
	life, stop := context.WithCancel(context.Background())
	c := &Client{memory: node, bucket: peer.bucket, done: make(chan struct{}), life: life, cancel: stop}
	transport := newObjectTransport(conn, c)
	c.transport = transport
	hello := Encoder{}
	hello.U16(2)
	hello.U16(2)
	hello.U64(CapabilityDurability | CapabilityObjectReferences | CapabilityConnectionSync | CapabilityAcceptedReferences | CapabilityAcceptedStreams | CapabilityResumableLease | CapabilityDigestTrailer)
	hello.Text("stqr-go")
	type result struct {
		reply wireReply
		err   error
	}
	done := make(chan result, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		r, err := transport.roundTrip(ctx, Message{Kind: Request, Opcode: Hello, ID: NewRequestID(), Body: hello.B}, false, nil)
		done <- result{r, err}
	}()
	defer func() {
		gate.resume()
		c.Close()
		<-finished
		select {
		case leftover := <-done:
			leftover.reply.close()
		default:
		}
	}()
	select {
	case <-gate.entered:
	case <-ctx.Done():
		t.Fatal("writer did not reach post-write gate", ctx.Err())
	}
	select {
	case result := <-done:
		if result.err != nil {
			t.Fatal(result.err)
		}
		if result.reply.status != 200 {
			result.reply.close()
			t.Fatal("HELLO status", result.reply.status)
		}
		result.reply.close()
	case <-ctx.Done():
		t.Fatal("reply waited for writer retirement", ctx.Err())
	}
	want := uint64(2 * (len(hello.B) + 64))
	if used, _ := node.Usage(); used != want || want != 168 {
		t.Fatal("in-flight HELLO wire is not charged", used, want)
	}
	node.SetLimit(0)
	if _, err := c.PutFrom(context.Background(), ObjectID{62}, failingReader{}, 1024, PutOptions{}); !errors.Is(err, ErrWouldBlock) {
		t.Fatal("pressure escaped before source consumption", err)
	}
	if used, _ := node.Usage(); used != want || peer.nativeHeaders.Load() != 0 {
		t.Fatal("rejected operation changed paid frame or reached peer", used, want, peer.nativeHeaders.Load())
	}
	gate.resume()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if used, _ := node.Usage(); used != 0 {
		t.Fatal("Close retained retired frame credit", used)
	}
	if peer.fences.Load() != 0 {
		t.Fatal("Close implicitly synced")
	}
}

func TestSubscriptionCacheChargesNodeAndDropsStateOnPressure(t *testing.T) {
	node := memorybudget.New(4096)
	ctx := WithMemoryBudget(context.Background(), node)
	sub := &Subscription{retention: &subscriptionRetention{}, cacheContext: ctx, ready: true, valid: true, cursor: 1}
	sub.applyLocked(ObjectUpdate{Cursor: 2, Parts: 1, Change: UpdateReplace, NewLength: 3, Data: []byte("old")})
	used, _ := node.Usage()
	if used != 131 {
		t.Fatalf("cache allocation uncharged: %d", used)
	}
	node.SetLimit(used)
	sub.applyLocked(ObjectUpdate{Cursor: 3, Parts: 1, Change: UpdateReplace, NewLength: 3, Data: []byte("new")})
	if sub.valid || len(sub.data) != 0 || !errors.Is(sub.err, ErrSubscriptionResync) {
		t.Fatal("cache pressure retained an uncharged/stale snapshot")
	}
	used, _ = node.Usage()
	if used != 0 {
		t.Fatal("invalid cache retained node credit")
	}
	node.SetLimit(4096)
	sub = &Subscription{retention: &subscriptionRetention{}, cacheContext: ctx}
	sub.receive(nil, ObjectUpdate{Cursor: 1, Parts: 1, Change: UpdateReplace, NewLength: 3, Data: []byte("new")})
	used, _ = node.Usage()
	if used != 131 {
		t.Fatalf("pending update uncharged: %d", used)
	}
	sub.invalidate()
	used, _ = node.Usage()
	if used != 0 || len(sub.pending) != 0 {
		t.Fatal("invalidation retained pending cache memory")
	}
}

func TestEmbeddedRetentionPreservesControlHeadroom(t *testing.T) {
	node := memorybudget.New(8192)
	ctx := WithMemoryBudget(context.Background(), node)
	retained, e := reserveSDKMemory(ctx, compatibilityMemory, 7168, true)
	if e != nil {
		t.Fatal(e)
	}
	defer retained.Release()
	before, _ := compatibilityMemory.Usage()
	if extra, e := reserveSDKMemory(ctx, compatibilityMemory, 1, true); !errors.Is(e, ErrWouldBlock) {
		extra.Release()
		t.Fatalf("retention consumed control headroom: %v", e)
	}
	after, _ := compatibilityMemory.Usage()
	if after != before {
		t.Fatal("headroom rejection leaked class credit")
	}
	transport := &objectTransport{memory: node, capabilities: CapabilityConnectionSync, send: make(chan outboundObject, 1), done: make(chan struct{})}
	if e = transport.enqueueOperation(context.Background(), Message{Kind: Request, Opcode: ConnectionSync, ID: NewRequestID()}, false); e != nil {
		t.Fatalf("retention blocked the control fence: %v", e)
	}
	queued := <-transport.send
	queued.credit.Release()
	retained.Release()
	used, _ := node.Usage()
	if used != 0 {
		t.Fatalf("node credits leaked: %d", used)
	}
}

// A server can send an entire healthy burst while a sink is descheduled (for
// example while bytes.Buffer grows). Frame count is not resource exhaustion.
func TestReceiveBurstIsBoundedByBytesNotFourFrames(t *testing.T) {
	before, _ := receiveMemory.Usage()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	id := NewRequestID()
	p := &pendingObject{context: ctx, messageReady: make(chan struct{}, 1), reply: make(chan wireReply, 1), stopDelivery: cancel}
	transport := &objectTransport{pending: map[ID]*pendingObject{id: p}, send: make(chan outboundObject, 1), done: make(chan struct{})}
	defer p.discardReplies()
	for i := 0; i < 32; i++ {
		transport.queueReply(id, Message{Kind: Push, Opcode: uint16(i), Body: make([]byte, 16<<10)})
	}
	if transport.pending[id] != p {
		t.Fatal("healthy burst rejected solely by frame count")
	}
	for i := 0; i < 32; i++ {
		q := p.popReply()
		if q == nil {
			t.Fatal("lost burst frame", i)
		}
		if q.message.Opcode != uint16(i) {
			t.Fatal("burst reordered", i, q.message.Opcode)
		}
		q.credit.Release()
	}
	if q := p.popReply(); q != nil {
		t.Fatal("extra burst frame")
	}
	if after, _ := receiveMemory.Usage(); after != before {
		t.Fatal("consumed burst leaked", before, after)
	}
}

// Public nil/closed receiver errors must precede buffer/source work. Budget
// context propagation is optional setup, not an earlier receiver dereference.
func TestSDKMemoryNilClientPreservesReadyErrorsWithoutIO(t *testing.T) {
	node := memorybudget.New(4096)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, receiver := range []struct {
		name   string
		client *Client
	}{
		{"nil", nil}, {"zero", &Client{}}, {"closed", &Client{closed: true, memory: node}},
	} {
		for _, request := range []struct {
			name string
			ctx  context.Context
			want error
		}{
			{"open", context.Background(), ErrClosed}, {"cancelled", cancelled, context.Canceled},
			{"budgeted-open", WithMemoryBudget(context.Background(), node), ErrClosed},
			{"budgeted-cancelled", WithMemoryBudget(cancelled, node), context.Canceled},
		} {
			t.Run(receiver.name+"/"+request.name, func(t *testing.T) {
				c := receiver.client
				source := bytes.NewReader([]byte("payload"))
				var sink bytes.Buffer
				operations := []struct {
					name string
					call func() error
				}{
					{"get", func() error { _, _, e := c.Get(request.ctx, ObjectID{}); return e }},
					{"get-range", func() error { _, _, e := c.GetRange(request.ctx, ObjectID{}, 0, 7); return e }},
					{"get-to", func() error { _, e := c.GetTo(request.ctx, ObjectID{}, &sink); return e }},
					{"get-range-to", func() error { _, e := c.GetRangeTo(request.ctx, ObjectID{}, 0, 7, &sink); return e }},
					{"get-range-matching", func() error {
						_, e := c.GetRangeToMatching(request.ctx, ObjectID{}, 0, 7, ReadCondition{}, &sink)
						return e
					}},
					{"put", func() error { _, e := c.PutFrom(request.ctx, ObjectID{}, source, 7, PutOptions{}); return e }},
					{"put-range", func() error { _, e := c.PutRangeFrom(request.ctx, ObjectID{}, 0, source, 7, PutOptions{}); return e }},
					{"append", func() error { _, e := c.AppendFrom(request.ctx, ObjectID{}, source, 7, AppendOptions{}); return e }},
				}
				for _, op := range operations {
					if err := op.call(); !errors.Is(err, request.want) {
						t.Fatalf("%s: %v, want %v", op.name, err, request.want)
					}
					if source.Len() != 7 || sink.Len() != 0 {
						t.Fatal("rejected operation performed source/sink I/O", op.name, source.Len(), sink.Len())
					}
					if used, _ := node.Usage(); used != 0 {
						t.Fatal("rejected operation retained node credit", op.name, used)
					}
				}
			})
		}
	}
}

func TestSDKMemoryNilTransportPreservesCancelledRequest(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var transport *objectTransport
	if _, err := transport.roundTrip(ctx, Message{Kind: Request, Opcode: Hello, ID: NewRequestID()}, false, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
