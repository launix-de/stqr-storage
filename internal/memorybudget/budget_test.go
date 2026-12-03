// SPDX-License-Identifier: GPL-3.0-only
package memorybudget

import (
	"context"
	"errors"
	"math"
	"runtime"
	"sync"
	"testing"
	"time"
)

func queued(t *testing.T, p *Pool, n int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		p.mu.Lock()
		got := p.waiters.Len()
		p.mu.Unlock()
		if got == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("waiters=%d want %d", got, n)
		}
		runtime.Gosched()
	}
}
func TestAtomicNodeScopeAndCreditTransfer(t *testing.T) {
	p := New(10)
	a, b := p.NewScope(6), p.NewScope(4)
	c, ok := p.TryReserve(a, 6)
	if !ok {
		t.Fatal("initial reserve")
	}
	if _, ok = p.TryReserve(a, 1); ok {
		t.Fatal("scope exceeded")
	}
	if c.Transfer(b) {
		t.Fatal("transferred into full/undersized target")
	}
	if c.Transfer(New(20).NewScope(20)) {
		t.Fatal("foreign pool accepted")
	}
	c.Detach()
	if used, _ := a.Usage(); used != 0 {
		t.Fatal("detach retained scope", used)
	}
	if used, _ := p.Usage(); used != 6 {
		t.Fatal("detach released node bytes", used)
	}
	d, ok := p.TryReserve(b, 4)
	if !ok {
		t.Fatal("unrelated scope unavailable")
	}
	if _, ok = p.TryReserve(nil, 1); ok {
		t.Fatal("node ceiling exceeded")
	}
	if !c.Transfer(a) {
		t.Fatal("reassignment lost existing charge")
	}
	c.Release()
	c.Release()
	d.Release()
	if used, _ := p.Usage(); used != 0 {
		t.Fatal("release leaked", used)
	}
	if c.Transfer(nil) {
		t.Fatal("released credit revived")
	}
}
func TestZeroOverflowAndInvalidReservations(t *testing.T) {
	p := New(0)
	c, ok := p.TryReserve(nil, 0)
	if !ok || c.Bytes() != 0 {
		t.Fatal("zero", ok)
	}
	c.Release()
	if _, ok = p.TryReserve(nil, 1); ok {
		t.Fatal("zero means unlimited")
	}
	if _, err := p.Reserve(context.Background(), nil, 1); !errors.Is(err, ErrTooLarge) {
		t.Fatal(err)
	}
	if _, err := p.Reserve(context.Background(), New(1).NewScope(1), 0); !errors.Is(err, ErrScope) {
		t.Fatal(err)
	}
	p = New(math.MaxUint64)
	c, ok = p.TryReserve(nil, math.MaxUint64)
	if !ok {
		t.Fatal("full uint64 reserve")
	}
	if _, ok = p.TryReserve(nil, 1); ok {
		t.Fatal("usage wrapped")
	}
	c.Release()
	if used, _ := p.Usage(); used != 0 {
		t.Fatal(used)
	}
	if _, err := p.Reserve(nil, nil, 0); err == nil {
		t.Fatal("nil context accepted")
	}
}
func TestFIFOAndCancellation(t *testing.T) {
	p := New(10)
	held, _ := p.TryReserve(nil, 7)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan *Credit, 1)
	go func() {
		c, e := p.Reserve(ctx, nil, 8)
		if e == nil {
			first <- c
		} else {
			first <- nil
		}
	}()
	queued(t, p, 1)
	if _, ok := p.TryReserve(nil, 1); ok {
		t.Fatal("tiny new request starved prior large waiter")
	}
	cancelled := make(chan error, 1)
	cctx, stop := context.WithCancel(context.Background())
	go func() {
		c, e := p.Reserve(cctx, nil, 2)
		if c != nil {
			c.Release()
		}
		cancelled <- e
	}()
	queued(t, p, 2)
	stop()
	if err := <-cancelled; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	held.Release()
	select {
	case c := <-first:
		if c == nil {
			t.Fatal("first failed")
		}
		c.Release()
	case <-time.After(3 * time.Second):
		t.Fatal("waiter stranded")
	}
	queued(t, p, 0)
	if used, _ := p.Usage(); used != 0 {
		t.Fatal("cancel leaked credits", used)
	}
}
func TestFullConnectionDoesNotBlockOtherScopes(t *testing.T) {
	p := New(10)
	a, b := p.NewScope(4), p.NewScope(10)
	held, _ := p.TryReserve(a, 4)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pending := make(chan *Credit, 1)
	go func() { c, _ := p.Reserve(ctx, a, 1); pending <- c }()
	queued(t, p, 1)
	other, err := p.Reserve(context.Background(), b, 6)
	if err != nil {
		t.Fatal(err)
	}
	other.Release()
	held.Detach() // frees only the connection; the node allocation remains alive
	select {
	case c := <-pending:
		if c == nil {
			t.Fatal("scope waiter failed")
		}
		c.Release()
	case <-time.After(3 * time.Second):
		t.Fatal("detach did not wake scope waiter")
	}
	held.Release()
}
func TestShrinkPreservesChargesAndWakesOrRejectsWaiters(t *testing.T) {
	p := New(10)
	scope := p.NewScope(10)
	held, _ := p.TryReserve(scope, 8)
	p.SetLimit(2)
	scope.SetLimit(2)
	if used, limit := p.Usage(); used != 8 || limit != 2 {
		t.Fatal(used, limit)
	}
	if used, limit := scope.Usage(); used != 8 || limit != 2 {
		t.Fatal(used, limit)
	}
	done := make(chan *Credit, 1)
	go func() { c, _ := p.Reserve(context.Background(), scope, 1); done <- c }()
	queued(t, p, 1)
	held.Release()
	c := <-done
	if c == nil {
		t.Fatal("no credit after shrink drain")
	}
	c.Release()
	held, _ = p.TryReserve(nil, 2)
	result := make(chan error, 1)
	go func() {
		c, e := p.Reserve(context.Background(), nil, 2)
		if c != nil {
			c.Release()
		}
		result <- e
	}()
	queued(t, p, 1)
	p.SetLimit(1)
	if err := <-result; !errors.Is(err, ErrTooLarge) {
		t.Fatal(err)
	}
	held.Release()
}
func TestConcurrentReservationsCancellationAndRelease(t *testing.T) {
	p := New(128)
	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			scope := p.NewScope(16)
			for n := 0; n < 40; n++ {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				c, e := p.Reserve(ctx, scope, uint64(1+(i+n)%7))
				cancel()
				if e != nil {
					t.Error(e)
					return
				}
				c.Detach()
				if !c.Transfer(scope) {
					t.Error("transfer failed")
				}
				c.Release()
				c.Release()
			}
		}(i)
	}
	wg.Wait()
	if used, _ := p.Usage(); used != 0 {
		t.Fatal("concurrent leak", used)
	}
	for n := 0; n < 30; n++ {
		p := New(1)
		held, _ := p.TryReserve(nil, 1)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			c, _ := p.Reserve(ctx, nil, 1)
			if c != nil {
				c.Release()
			}
		}()
		queued(t, p, 1)
		go held.Release()
		cancel()
		<-done
		held.Release()
		if used, _ := p.Usage(); used != 0 {
			t.Fatal("grant/cancel race leaked", used)
		}
	}
}

func TestShrinkRejectsImpossibleWaiterBehindBlockedHead(t *testing.T) {
	p := New(10)
	held, _ := p.TryReserve(nil, 10)
	first := make(chan *Credit, 1)
	go func() { c, _ := p.Reserve(context.Background(), nil, 8); first <- c }()
	queued(t, p, 1)
	second := make(chan error, 1)
	go func() {
		c, e := p.Reserve(context.Background(), nil, 9)
		if c != nil {
			c.Release()
		}
		second <- e
	}()
	queued(t, p, 2)
	p.SetLimit(8)
	select {
	case e := <-second:
		if !errors.Is(e, ErrTooLarge) {
			t.Fatal(e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("impossible waiter hid behind an occupied node")
	}
	held.Release()
	c := <-first
	if c == nil {
		t.Fatal("possible waiter rejected")
	}
	c.Release()
}

func TestReserveFloorPreservesNodeHeadroom(t *testing.T) {
	p := New(10)
	scope := p.NewScope(8)
	if _, ok := p.TryReserveFloor(scope, 8, 3); ok {
		t.Fatal("consumed headroom")
	}
	held, ok := p.TryReserveFloor(scope, 7, 3)
	if !ok {
		t.Fatal("valid retention rejected")
	}
	if _, ok = p.TryReserveFloor(scope, 1, 3); ok {
		t.Fatal("floor ignored")
	}
	control, ok := p.TryReserve(nil, 3)
	if !ok {
		t.Fatal("headroom inaccessible to control")
	}
	if _, ok = p.TryReserveFloor(New(10).NewScope(10), 0, 0); ok {
		t.Fatal("foreign scope accepted")
	}
	control.Release()
	p.SetLimit(5)
	if _, ok = p.TryReserveFloor(nil, 0, 1); ok {
		t.Fatal("shrink admitted retention")
	}
	held.Release()
	if _, ok = p.TryReserveFloor(nil, 1, math.MaxUint64); ok {
		t.Fatal("floor overflow")
	}
	c, ok := p.TryReserveFloor(scope, 4, 1)
	if !ok {
		t.Fatal("post-release retention rejected")
	}
	c.Release()
	p.SetLimit(10)
	if _, ok = p.TryReserveFloor(scope, 9, 0); ok {
		t.Fatal("scope cap ignored")
	}
	if n, _ := p.Usage(); n != 0 {
		t.Fatal("leaked credits", n)
	}
}
func TestReserveFloorConcurrentAdmission(t *testing.T) {
	p := New(100)
	var wg sync.WaitGroup
	start := make(chan struct{})
	release := make(chan struct{})
	held := make(chan *Credit, 200)
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if c, ok := p.TryReserveFloor(nil, 1, 20); ok {
				held <- c
			}
			<-release
		}()
	}
	close(start)
	deadline := time.Now().Add(3 * time.Second)
	for len(held) < 80 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if n, _ := p.Usage(); n != 80 {
		t.Errorf("retained=%d, want80", n)
	}
	control, ok := p.TryReserve(nil, 20)
	if !ok {
		t.Error("control headroom lost")
	}
	if control != nil {
		control.Release()
	}
	close(release)
	wg.Wait()
	close(held)
	for c := range held {
		c.Release()
	}
	if n, _ := p.Usage(); n != 0 {
		t.Fatal("leaked", n)
	}
}
