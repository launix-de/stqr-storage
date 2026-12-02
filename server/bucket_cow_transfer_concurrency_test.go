// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type blockingCOWRead struct {
	entered, release chan struct{}
	once             sync.Once
}

func (r *blockingCOWRead) ReadAt(b []byte, off int64) (int, error) {
	r.once.Do(func() { close(r.entered) })
	<-r.release
	return bytes.NewReader([]byte("a")).ReadAt(b, off)
}

func TestCOWTransferReadsRunIndependentlyAndCloseWaitsForUses(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{ctx: ctx, cancel: cancel, cfg: Config{MaxRAMPercent: 1}, memory: memoryBudgetState{probe: func() (uint64, error) { return 1 << 30, nil }}}
	if err := s.initMemoryBudget(); err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); s.workers.Wait() })
	blocked := &blockingCOWRead{entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(blocked.release) }) }
	defer unblock()
	var closed atomic.Int32
	first, err := s.cowRegister(&cowSnapshot{Info: volume.Info{Length: 1}, Data: blocked, Close: func() error { closed.Add(1); return nil }})
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.cowRegister(&cowSnapshot{Info: volume.Info{Length: 1}, Data: bytes.NewReader([]byte("b"))})
	if err != nil {
		t.Fatal(err)
	}
	message := func(id client.ID, op uint16) client.Message {
		e := client.Encoder{}
		e.ID(id)
		if op == peerCowRead {
			e.U64(0)
			e.U64(1)
		}
		return client.Message{Kind: client.Request, Opcode: op, ID: client.NewRequestID(), Body: e.B}
	}
	firstDone := make(chan error, 1)
	go func() { _, e := s.cowPeerMessage(ctx, message(first, peerCowRead)); firstDone <- e }()
	select {
	case <-blocked.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("first read did not enter payload")
	}
	secondDone := make(chan error, 1)
	go func() {
		body, e := s.cowPeerMessage(ctx, message(second, peerCowRead))
		if e == nil {
			d := client.Decoder{B: body}
			if string(d.Blob()) != "b" || d.Done() != nil {
				e = client.ErrProtocol
			}
		}
		secondDone <- e
	}()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("unrelated COW transfer blocked behind payload reader")
	}
	closing := make(chan error, 1)
	go func() { _, e := s.cowPeerMessage(ctx, message(first, peerCowClose)); closing <- e }()
	deadline := time.Now().Add(3 * time.Second)
	for {
		s.cow.mu.Lock()
		_, exists := s.cow.entries[first]
		s.cow.mu.Unlock()
		if !exists {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("close did not retire registry entry")
		}
		time.Sleep(time.Millisecond)
	}
	if closed.Load() != 0 {
		t.Fatal("snapshot freed during payload read")
	}
	unblock()
	for _, done := range []chan error{firstDone, closing} {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("read/close did not complete")
		}
	}
	if closed.Load() != 1 {
		t.Fatal("snapshot close was not exactly once")
	}
	if _, err = s.cowPeerMessage(ctx, message(second, peerCowClose)); err != nil {
		t.Fatal(err)
	}
	if used, _ := s.memoryBudgetPool().Usage(); used != 0 {
		t.Fatal("COW descriptor or scratch credit leaked", used)
	}
}
