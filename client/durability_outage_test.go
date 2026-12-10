// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// A wire proxy rejects only fences: acknowledged mutations reach the original
// independent native peer once. The received IDs/bodies expose accidental replay
// or replacement of an old boot-qualified proof by a new connection fence.
type fenceOutageProxy struct {
	mu     sync.Mutex
	seen   map[uint16][]Message
	reject func(uint16, int) (int, bool)
}

func newFenceOutageProxy(t *testing.T, backend *httptest.Server, reject func(uint16, int) (int, bool), readProof ...CommitMark) (*fenceOutageProxy, *httptest.Server) {
	t.Helper()
	p := &fenceOutageProxy{seen: make(map[uint16][]Message), reject: reject}
	host := newSignedTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstream, err := (&websocket.Upgrader{Subprotocols: []string{"stqr.v2"}}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer downstream.Close()
		upstream, _, err := (&websocket.Dialer{Subprotocols: []string{"stqr.v2"}}).Dial("ws"+strings.TrimPrefix(backend.URL, "http"), nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer upstream.Close()
		for {
			kind, raw, err := downstream.ReadMessage()
			if err != nil {
				return
			}
			m, err := DecodeMessage(raw)
			if err != nil {
				t.Error(err)
				return
			}
			if m.Opcode == ConnectionSync || m.Opcode == BucketSync {
				p.mu.Lock()
				p.seen[m.Opcode] = append(p.seen[m.Opcode], m)
				attempt := len(p.seen[m.Opcode])
				p.mu.Unlock()
				status, drop := p.reject(m.Opcode, attempt)
				if drop && status == 0 {
					return
				}
				if status != 0 {
					replyOpcode := m.Opcode
					if status == -1 {
						replyOpcode++
						status = 200
					}
					raw = EncodeMessage(Message{Kind: Response, Opcode: replyOpcode, ID: m.ID, Body: ResponseBody(status, nil, "")})
					if err = downstream.WriteMessage(websocket.BinaryMessage, raw); err != nil {
						return
					}
					if drop {
						return
					}
					continue
				}
			}
			if err = upstream.WriteMessage(kind, raw); err != nil {
				return
			}
			kind, raw, err = upstream.ReadMessage()
			if err != nil {
				return
			}
			if len(readProof) != 0 && m.Opcode == objectGet {
				response, decodeErr := DecodeMessage(raw)
				if decodeErr != nil {
					t.Error(decodeErr)
					return
				}
				body := Decoder{B: response.Body}
				code := body.V()
				body.Blob()
				if body.Err != nil {
					t.Error(body.Err)
					return
				}
				headers := Encoder{}
				headers.V(1)
				headers.V(DurabilityHeader)
				headers.Blob(readProof[0].MarshalBinary())
				replacement := Encoder{}
				replacement.V(code)
				replacement.Blob(headers.B)
				replacement.B = append(replacement.B, body.B...)
				response.Body = replacement.B
				raw = EncodeMessage(response)
			}
			if err = downstream.WriteMessage(kind, raw); err != nil {
				return
			}
		}
	}))
	t.Cleanup(host.Close)
	return p, host
}
func (p *fenceOutageProxy) messages(op uint16) []Message {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]Message(nil), p.seen[op]...)
}

func TestFenceOutageLiveConnectionRetriesAndKeepsCut(t *testing.T) {
	p, backend := newDeferredFSPeer(t, CapabilityDurability|CapabilityConnectionSync)
	rejected := make(chan struct{})
	proxy, host := newFenceOutageProxy(t, backend, func(op uint16, attempt int) (int, bool) {
		if op == ConnectionSync && attempt == 1 {
			close(rejected)
			return 503, false
		}
		return 0, false
	})
	c := dialConnectionTest(t, host)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := c.Put(ctx, ObjectID{1}, []byte("first"), PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	synced := make(chan error, 1)
	go func() { synced <- c.Sync(ctx) }()
	select {
	case <-rejected:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := c.Put(ctx, ObjectID{2}, []byte("later"), PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if err := <-synced; err != nil {
		t.Fatal(err)
	}
	frames := proxy.messages(ConnectionSync)
	if len(frames) != 2 || frames[0].ID != frames[1].ID {
		t.Fatal("fence retry identity", len(frames))
	}
	if !c.transport.hasConnectionWork() {
		t.Fatal("retry retired a later submission outside the original cut")
	}
	if err := c.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if c.transport.hasConnectionWork() || p.accepted.Load() != 2 || p.durable.Load() != 0 || p.fences.Load() != 2 {
		t.Fatal("mutation replay or cut loss", p.accepted.Load(), p.fences.Load())
	}
}

func TestFenceOutageRecoveredPrefixRetriesWithoutMutationReplay(t *testing.T) {
	for _, failure := range []string{"busy", "transport"} {
		t.Run(failure, func(t *testing.T) {
			p, backend := newDeferredFSPeer(t, CapabilityDurability|CapabilityConnectionSync)
			p.recoverReceipts.Store(true)
			proxy, host := newFenceOutageProxy(t, backend, func(op uint16, attempt int) (int, bool) {
				if op == BucketSync && attempt == 1 {
					if failure == "transport" {
						return 0, true
					}
					return 503, false
				}
				return 0, false
			})
			c := dialConnectionTest(t, host)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			payload := []byte("accepted once")
			if _, err := c.Put(ctx, ObjectID{1}, payload, PutOptions{Accepted: true}); err != nil {
				t.Fatal(err)
			}
			old := c.transport
			old.fail(io.EOF)
			if err := c.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			frames := proxy.messages(BucketSync)
			if len(frames) != 2 || frames[0].ID != frames[1].ID || !bytes.Equal(frames[0].Body, frames[1].Body) {
				t.Fatal("old prefix changed across retry", len(frames))
			}
			got, _, err := p.memory.Get(ctx, ObjectID{1})
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatal("accepted bytes lost", err)
			}
			if old.hasConnectionWork() || p.accepted.Load() != 1 || p.fences.Load() != 0 || p.receiptFences.Load() != 1 {
				t.Fatal("replay or replacement fence", p.accepted.Load(), p.fences.Load(), p.receiptFences.Load())
			}
		})
	}
}

func TestFenceOutageTerminalAndCancellationRetainProof(t *testing.T) {
	for _, detached := range []bool{false, true} {
		for _, status := range []int{410, 426, 503} {
			t.Run(strconv.Itoa(status)+map[bool]string{false: "live", true: "detached"}[detached], func(t *testing.T) {
				p, backend := newDeferredFSPeer(t, CapabilityDurability|CapabilityConnectionSync)
				p.recoverReceipts.Store(true)
				_, host := newFenceOutageProxy(t, backend, func(uint16, int) (int, bool) { return status, false })
				c := dialConnectionTest(t, host)
				ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
				defer cancel()
				if _, err := c.Put(ctx, ObjectID{1}, []byte("retain"), PutOptions{Accepted: true}); err != nil {
					t.Fatal(err)
				}
				old := c.transport
				if detached {
					old.fail(io.EOF)
				}
				err := c.Sync(ctx)
				if status == 503 {
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Fatal("cancellation", err)
					}
				} else {
					var s *StatusError
					if !errors.As(err, &s) || s.Status != status {
						t.Fatal("terminal status", err)
					}
				}
				if !old.hasConnectionWork() || p.accepted.Load() != 1 {
					t.Fatal("failed proof discarded or replayed")
				}
			})
		}
	}
}

// A read can observe another client's non-durable accepted prefix. Read-only
// history is not permission to discard that real boot-qualified dependency.
func TestFenceOutageReadObservedReceiptRemainsRequired(t *testing.T) {
	p, backend := newDeferredFSPeer(t, CapabilityDurability|CapabilityConnectionSync)
	if _, err := p.memory.CAS(context.Background(), ObjectID{8}, 0, nil, []byte("observed"), CASOptions{Scope: CASObject, MutationOptions: MutationOptions{Absent: true}}); err != nil {
		t.Fatal(err)
	}
	_, host := newFenceOutageProxy(t, backend, func(uint16, int) (int, bool) { return 0, false }, CommitMark{Boot: p.boot, Sequence: 1})
	c := dialConnectionTest(t, host)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, _, err := c.Get(ctx, ObjectID{8}); err != nil {
		t.Fatal(err)
	}
	old := c.transport
	if !old.hasConnectionWork() {
		t.Fatal("read dependency not observed")
	}
	old.fail(io.EOF)
	var terminal *StatusError
	if err := c.Sync(ctx); !errors.As(err, &terminal) || terminal.Status != 410 {
		t.Fatal("unproved read dependency was discarded", err)
	}
	p.recoverReceipts.Store(true)
	if err := c.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if old.hasConnectionWork() || p.accepted.Load() != 0 || p.fences.Load() != 0 || p.receiptFences.Load() != 2 {
		t.Fatal("read dependency was replayed, substituted or retained")
	}
}

func TestFenceOutageConcurrentSyncCancellation(t *testing.T) {
	_, backend := newDeferredFSPeer(t, CapabilityDurability|CapabilityConnectionSync)
	rejected := make(chan struct{})
	proxy, host := newFenceOutageProxy(t, backend, func(op uint16, attempt int) (int, bool) {
		if op == ConnectionSync && attempt == 1 {
			close(rejected)
		}
		return 503, false
	})
	c := dialConnectionTest(t, host)
	if _, err := c.Put(context.Background(), ObjectID{1}, []byte("queued fence"), PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstDone := make(chan struct{})
	go func() { defer close(firstDone); _ = c.Sync(firstCtx) }()
	defer func() {
		cancelFirst()
		select {
		case <-firstDone:
		case <-time.After(time.Second):
			t.Error("first Sync did not cancel")
		}
	}()
	select {
	case <-rejected:
	case <-time.After(time.Second):
		t.Fatal("first fence did not reach peer")
	}
	secondCtx, cancelSecond := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelSecond()
	secondDone := make(chan error, 1)
	go func() { secondDone <- c.Sync(secondCtx) }()
	select {
	case err := <-secondDone:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("queued Sync lost its cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("queued Sync ignored its deadline while first fence kept retrying")
	}
	select {
	case <-firstDone:
		t.Fatal("second caller terminated the first fence")
	default:
	}
	messages := proxy.messages(ConnectionSync)
	for _, m := range messages {
		if m.ID != messages[0].ID {
			t.Fatal("canceled waiter admitted a second fence")
		}
	}
}

func TestFenceOutageTerminalWire(t *testing.T) {
	for _, status := range []int{-1, 410} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			p, backend := newDeferredFSPeer(t, CapabilityDurability|CapabilityConnectionSync)
			p.recoverReceipts.Store(true)
			proxy, host := newFenceOutageProxy(t, backend, func(op uint16, _ int) (int, bool) {
				if op == ConnectionSync {
					return status, status == 410
				}
				return 0, false
			})
			c := dialConnectionTest(t, host)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if _, err := c.Put(ctx, ObjectID{1}, []byte("terminal"), PutOptions{Accepted: true}); err != nil {
				t.Fatal(err)
			}
			old := c.transport
			check := func(err error) {
				t.Helper()
				if status == -1 {
					if !errors.Is(err, ErrProtocol) {
						t.Fatal("wrong opcode was replaced by receipt recovery", err)
					}
				} else {
					var s *StatusError
					if !errors.As(err, &s) || s.Status != 410 {
						t.Fatal("terminal status plus close was replaced by recovery", err)
					}
				}
			}
			check(c.Sync(ctx))
			if status == -1 {
				select {
				case <-old.done:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				check(c.Sync(ctx)) // An already failed transport keeps its protocol cause.
			}
			if len(proxy.messages(BucketSync)) != 0 || !old.hasConnectionWork() || p.accepted.Load() != 1 {
				t.Fatal("terminal result caused recovery, proof discard or mutation replay")
			}
		})
	}
}

func TestFenceOutageTerminalDisconnected(t *testing.T) {
	for _, cause := range []error{ErrProtocol, &StatusError{Status: 410}, &StatusError{Status: 426}, &UnknownOutcomeError{RequestID: ID{7}, Cause: io.EOF}, context.Canceled, context.DeadlineExceeded} {
		t.Run(cause.Error(), func(t *testing.T) {
			p, backend := newDeferredFSPeer(t, CapabilityDurability|CapabilityConnectionSync)
			p.recoverReceipts.Store(true)
			c := dialConnectionTest(t, backend)
			if _, err := c.Put(context.Background(), ObjectID{1}, []byte("known ACK"), PutOptions{Accepted: true}); err != nil {
				t.Fatal(err)
			}
			old := c.transport
			old.fail(cause)
			if err := c.Sync(context.Background()); err != cause {
				t.Fatal("terminal dead-transport cause changed", err, cause)
			}
			if p.receiptFences.Load() != 0 || !old.hasConnectionWork() {
				t.Fatal("terminal transport was recovered or its proof discarded")
			}
		})
	}
}
