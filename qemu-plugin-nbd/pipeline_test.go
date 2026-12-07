// SPDX-License-Identifier: GPL-3.0-only
package nbd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

type nbdPeer struct {
	t    *testing.T
	conn net.Conn
	done <-chan error
}

func startNBDPeer(t *testing.T, c *Catalog, opt Options) *nbdPeer {
	t.Helper()
	a, b := net.Pipe()
	b.SetDeadline(time.Now().Add(5 * time.Second))
	done := make(chan error, 1)
	go func() { done <- nbdSession(context.Background(), a, c, opt) }()
	p := &nbdPeer{t, b, done}
	t.Cleanup(func() {
		b.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("session failed to join workers")
		}
	})
	if _, err := io.ReadFull(b, make([]byte, 18)); err != nil {
		t.Fatal(err)
	}
	if err := send(b, uint32(3), nbdOptionMagic, uint32(1), uint32(0)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(b, make([]byte, 10)); err != nil {
		t.Fatal(err)
	}
	return p
}
func (p *nbdPeer) request(cmd, flags uint16, handle, off uint64, length uint32, data []byte) {
	p.t.Helper()
	if err := send(p.conn, uint32(0x25609513), flags, cmd, handle, off, length); err != nil {
		p.t.Fatalf("request handle %d command %d could not progress: %v", handle, cmd, err)
	}
	if cmd == 1 {
		if _, err := p.conn.Write(data); err != nil {
			p.t.Fatal(err)
		}
	}
}
func (p *nbdPeer) reply(n int) (uint64, uint32, []byte) {
	return p.replySize(func(uint64) int { return n })
}
func (p *nbdPeer) replySize(size func(uint64) int) (uint64, uint32, []byte) {
	p.t.Helper()
	var h [16]byte
	if _, err := io.ReadFull(p.conn, h[:]); err != nil {
		p.t.Fatal(err)
	}
	if binary.BigEndian.Uint32(h[:]) != 0x67446698 {
		p.t.Fatal("interleaved reply header")
	}
	code := binary.BigEndian.Uint32(h[4:])
	data := make([]byte, size(binary.BigEndian.Uint64(h[8:])))
	if code == 0 {
		if _, err := io.ReadFull(p.conn, data); err != nil {
			p.t.Fatal(err)
		}
	}
	return binary.BigEndian.Uint64(h[8:]), code, data
}
func pipelineCatalog(t *testing.T, s Store) *Catalog {
	t.Helper()
	c := NewCatalog(s)
	if _, err := c.Create(context.Background(), Metadata{Name: "disk", Size: 4 * StripeSize}); err != nil {
		t.Fatal(err)
	}
	return c
}
func TestNBDPipelineIndependentReadAndOverlapOrder(t *testing.T) {
	gate, releaseGate := testGate()
	defer releaseGate()
	ready := make(chan struct{})
	close(ready)
	s := &visibleBlockStore{testStore: newTestStore(), started: make(chan string, 16)}
	s.gate = func(data []byte) <-chan struct{} {
		if data[0] == 1 {
			return gate
		}
		return ready
	}
	c := pipelineCatalog(t, s)
	p := startNBDPeer(t, c, Options{DefaultExport: "disk"})
	p.request(1, 0, 1, 0, 512, bytes.Repeat([]byte{1}, 512))
	<-s.started
	p.request(0, 0, 2, StripeSize, 512, nil)
	if h, code, data := p.reply(512); h != 2 || code != 0 || !bytes.Equal(data, make([]byte, 512)) {
		t.Fatal("independent read stalled", h, code)
	}
	p.request(1, 0, 3, 0, 512, bytes.Repeat([]byte{3}, 512))
	p.request(0, 0, 4, 0, 512, nil)
	waitBlockOperations(t, c, 3)
	select {
	case <-s.started:
		t.Fatal("overlapping write overtook first write")
	default:
	}
	releaseGate()
	seen := map[uint64]bool{}
	for i := 0; i < 3; i++ {
		h, code, data := p.replySize(func(h uint64) int {
			if h == 4 {
				return 512
			}
			return 0
		})
		if code != 0 || seen[h] || h != 1 && h != 3 && h != 4 {
			t.Fatal(h, code)
		}
		seen[h] = true
		if h == 4 && !bytes.Equal(data, bytes.Repeat([]byte{3}, 512)) {
			t.Fatal("read visibility")
		}
	}
	s.fenceMu.Lock()
	defer s.fenceMu.Unlock()
	if s.fences != 0 {
		t.Fatal("ordinary overlap forced durability", s.fences)
	}
}

type pipelineFenceStore struct {
	*visibleBlockStore
	fenceStarted chan struct{}
	fenceGate    <-chan struct{}
}

func (s *pipelineFenceStore) Sync(ctx context.Context) error {
	if s.fenceStarted != nil {
		s.fenceStarted <- struct{}{}
	}
	if s.fenceGate != nil {
		select {
		case <-s.fenceGate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.visibleBlockStore.Sync(ctx)
}
func TestNBDPipelineFlushCapturesWritesAndBlocksLaterRequests(t *testing.T) {
	writeGate, releaseWrite := testGate()
	defer releaseWrite()
	fenceGate, releaseFence := testGate()
	defer releaseFence()
	s := &pipelineFenceStore{visibleBlockStore: &visibleBlockStore{testStore: newTestStore(), started: make(chan string, 8), gate: func([]byte) <-chan struct{} { return writeGate }}, fenceStarted: make(chan struct{}, 1), fenceGate: fenceGate}
	c := pipelineCatalog(t, s)
	p := startNBDPeer(t, c, Options{DefaultExport: "disk"})
	p.request(1, 0, 1, 0, 512, make([]byte, 512))
	<-s.started
	p.request(3, 0, 2, 0, 0, nil)
	p.request(1, 0, 3, StripeSize, 512, make([]byte, 512))
	waitBlockOperations(t, c, 3)
	select {
	case <-s.fenceStarted:
		t.Fatal("flush missed admitted write")
	default:
	}
	releaseWrite()
	select {
	case <-s.fenceStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("flush did not reach native fence")
	}
	select {
	case <-s.started:
		t.Fatal("post-flush write overtook native fence")
	default:
	}
	releaseFence()
	seen := map[uint64]bool{}
	for i := 0; i < 3; i++ {
		h, code, _ := p.reply(0)
		if code != 0 || seen[h] || h < 1 || h > 3 {
			t.Fatal(h, code)
		}
		seen[h] = true
	}

}

// Accepted writes are visible immediately, while only the explicit FUA fence
// confirms durability. An offered no-ACK interface must never be selected.
type acceptedFUAStore struct {
	*testStore
	noACK   int
	failure error
}

func (s *acceptedFUAStore) PutAsync(context.Context, client.ObjectID, []byte, client.PutOptions) error {
	s.noACK++
	return errors.New("unsafe no-ACK write")
}
func (s *acceptedFUAStore) PutRangeAsync(context.Context, client.ObjectID, uint64, []byte, client.PutOptions) error {
	s.noACK++
	return errors.New("unsafe no-ACK write")
}
func (s *acceptedFUAStore) Sync(ctx context.Context) error { s.testStore.Sync(ctx); return s.failure }
func TestNBDPipelineFUAAcceptedVisibilityAndFenceFailure(t *testing.T) {
	for _, failure := range []error{nil, client.ErrFull, errors.New("uncertain owner outcome")} {
		t.Run(stringError(failure), func(t *testing.T) {
			s := &acceptedFUAStore{testStore: newTestStore(), failure: failure}
			c := pipelineCatalog(t, s)
			p := startNBDPeer(t, c, Options{DefaultExport: "disk"})
			p.request(1, 0, 1, StripeSize, 512, make([]byte, 512))
			p.reply(0)
			if s.noACK != 0 || s.syncs != 0 {
				t.Fatal("ordinary write bypassed visibility ACK")
			}
			payload := bytes.Repeat([]byte{7}, int(StripeSize+512))
			p.request(1, 1, 2, 0, uint32(len(payload)), payload)
			_, code, _ := p.reply(0)
			want := uint32(0)
			if failure != nil {
				want = 5
			}
			if errors.Is(failure, client.ErrFull) {
				want = 28
			}
			if code != want {
				t.Fatal("FUA hid fence failure", code, want)
			}
			if s.noACK != 0 || s.syncs != 1 {
				t.Fatal("FUA requires accepted ACKs and one explicit fence", s.noACK, s.syncs)
			}
			p.request(0, 0, 3, 0, 512, nil)
			_, code, data := p.reply(512)
			if code != 0 || !bytes.Equal(data, payload[:512]) {
				t.Fatal("accepted write visibility lost", code)
			}
		})
	}
}
func stringError(err error) string {
	if err == nil {
		return "success"
	}
	return err.Error()
}

func TestNBDPipelineDisconnectCancelsWorkersWithoutSync(t *testing.T) {
	gate, releaseGate := testGate()
	defer releaseGate()
	s := &visibleBlockStore{testStore: newTestStore(), started: make(chan string, 2), gate: func([]byte) <-chan struct{} { return gate }}
	c := pipelineCatalog(t, s)
	p := startNBDPeer(t, c, Options{DefaultExport: "disk"})
	p.request(1, 0, 1, 0, 512, make([]byte, 512))
	<-s.started
	p.conn.Close()
	// Waiting for export release proves all context-aware backend users exited.
	deadline := time.Now().Add(5 * time.Second)
	for {
		c.mu.Lock()
		owned := c.writers
		busy := len(owned) != 0
		c.mu.Unlock()
		if !busy {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("disconnect retained export")
		}
		time.Sleep(time.Millisecond)
	}
	c.writeMu.Lock()
	n := len(c.operations)
	c.writeMu.Unlock()
	if n != 0 {
		t.Fatal("orphaned operations", n)
	}
	if s.fences != 0 {
		t.Fatal("disconnect requested Sync")
	}
}

func TestRequestBudgetBoundsBytesAndRequests(t *testing.T) {
	b := newRequestBudget(Options{MaxInFlightRequests: 2, MaxInFlightBytes: 32 << 20})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.acquire(ctx, 32<<20); err != nil {
		t.Fatal(err)
	}
	blocked := make(chan error, 1)
	go func() { blocked <- b.acquire(ctx, 512) }()
	select {
	case <-blocked:
		t.Fatal("allocated beyond byte budget")
	case <-time.After(10 * time.Millisecond):
	}
	b.release(32 << 20)
	if err := <-blocked; err != nil {
		t.Fatal(err)
	}
	if err := b.acquire(ctx, 0); err != nil {
		t.Fatal(err)
	}
	go func() { blocked <- b.acquire(ctx, 0) }()
	select {
	case <-blocked:
		t.Fatal("admitted beyond request budget")
	case <-time.After(10 * time.Millisecond):
	}
	cancel()
	if err := <-blocked; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	b.release(0)
	b.release(512)
}

func TestNBDPipelineGlobalFlushAcrossConnections(t *testing.T) {
	writeGate, releaseWrite := testGate()
	defer releaseWrite()
	fenceGate, releaseFence := testGate()
	defer releaseFence()
	s := &pipelineFenceStore{visibleBlockStore: &visibleBlockStore{testStore: newTestStore(), started: make(chan string, 8), gate: func([]byte) <-chan struct{} { return writeGate }}, fenceStarted: make(chan struct{}, 1), fenceGate: fenceGate}
	c := pipelineCatalog(t, s)
	if _, err := c.Create(context.Background(), Metadata{Name: "other", Size: StripeSize}); err != nil {
		t.Fatal(err)
	}
	first := startNBDPeer(t, c, Options{DefaultExport: "disk"})
	second := startNBDPeer(t, c, Options{DefaultExport: "other"})
	first.request(1, 0, 1, 0, 512, make([]byte, 512))
	<-s.started
	second.request(3, 0, 2, 0, 0, nil)
	// Writes on different connections have no wire-order guarantee. Wait until
	// the flush is admitted before submitting the write it must block.
	waitBlockOperations(t, c, 2)
	first.request(1, 0, 3, StripeSize, 512, make([]byte, 512))
	waitBlockOperations(t, c, 3)
	releaseWrite()
	// The first client deliberately has not read its write reply. A slow reply
	// reader must not retain catalog admission or block another export's fence.
	select {
	case <-s.fenceStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("global flush missed prior connection or waited for its reply reader")
	}
	select {
	case <-s.started:
		t.Fatal("post-barrier write crossed connections")
	default:
	}
	releaseFence()
	if h, code, _ := second.reply(0); h != 2 || code != 0 {
		t.Fatal(h, code)
	}
	for i := 0; i < 2; i++ {
		_, code, _ := first.reply(0)
		if code != 0 {
			t.Fatal(code)
		}
	}
}

func TestNBDPipelineBackpressureBeforePayloadAllocation(t *testing.T) {
	gate, releaseGate := testGate()
	defer releaseGate()
	s := &visibleBlockStore{testStore: newTestStore(), started: make(chan string, 8), gate: func([]byte) <-chan struct{} { return gate }}
	c := pipelineCatalog(t, s)
	p := startNBDPeer(t, c, Options{DefaultExport: "disk", MaxInFlightRequests: 2})
	p.request(1, 0, 1, 0, 512, make([]byte, 512))
	<-s.started
	p.request(0, 0, 2, 0, 512, nil)
	waitBlockOperations(t, c, 2)
	if err := send(p.conn, uint32(0x25609513), uint16(0), uint16(1), uint64(3), uint64(StripeSize), uint32(512)); err != nil {
		t.Fatal(err)
	}
	p.conn.SetWriteDeadline(time.Now().Add(50 * time.Millisecond))
	n, err := p.conn.Write(make([]byte, 512))
	if err == nil || n != 0 {
		t.Fatal("reader accepted third payload despite full request budget", n, err)
	}
	releaseGate()
	p.conn.Close()
}

func testGate() (chan struct{}, func()) {
	gate := make(chan struct{})
	var once sync.Once
	return gate, func() { once.Do(func() { close(gate) }) }
}

type failedAcceptedWriteStore struct {
	*acceptedFUAStore
	attempts int
	failure  error
}

func (s *failedAcceptedWriteStore) PutRange(context.Context, client.ObjectID, uint64, []byte, client.PutOptions) (client.ObjectInfo, error) {
	s.attempts++
	return client.ObjectInfo{}, s.failure
}
func TestNBDPipelineFUAWriteFailureStillFencesAcceptedPrefix(t *testing.T) {
	for _, failure := range []error{client.ErrFull, &client.UnknownOutcomeError{RequestID: client.ID{1}, Cause: errors.New("unknown transport result")}} {
		t.Run(stringError(failure), func(t *testing.T) {
			s := &failedAcceptedWriteStore{acceptedFUAStore: &acceptedFUAStore{testStore: newTestStore()}, failure: failure}
			c := pipelineCatalog(t, s)
			p := startNBDPeer(t, c, Options{DefaultExport: "disk"})
			payload := bytes.Repeat([]byte{9}, int(StripeSize+512))
			p.request(1, 1, 1, 0, uint32(len(payload)), payload)
			_, code, _ := p.reply(0)
			want := uint32(5)
			if errors.Is(failure, client.ErrFull) {
				want = 28
			}
			if code != want {
				t.Fatal("write failure lost", code)
			}
			if s.syncs != 1 || s.noACK != 0 || s.attempts != 1 {
				t.Fatal("accepted prefix not fenced or uncertain write replayed", s.syncs, s.noACK, s.attempts)
			}
			p.request(0, 0, 2, 0, 512, nil)
			_, code, data := p.reply(512)
			if code != 0 || !bytes.Equal(data, payload[:512]) {
				t.Fatal("accepted prefix lost", code)
			}
		})
	}
}
