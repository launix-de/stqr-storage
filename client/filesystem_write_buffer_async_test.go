// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"errors"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestFileWriteBufferInflightAllowsNewerOverlappingWrites(t *testing.T) {
	ctx := context.Background()
	id := ObjectID{1}
	entered, resume := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	var remote [8]byte
	b := NewFileWriteBuffer(func(_ context.Context, _ ObjectID, p []byte, off int64) (int, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-resume
		}
		copy(remote[off:], p)
		return len(p), nil
	})
	b.Write(ctx, id, []byte("old!"), 0)
	done := make(chan error, 1)
	go func() { done <- b.Flush(ctx, id) }()
	<-entered
	writeDone := make(chan error, 1)
	go func() { _, err := b.Write(ctx, id, []byte("NEW!"), 0); writeDone <- err }()
	select {
	case err := <-writeDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		close(resume)
		t.Fatal("same inode write waited for ACK")
	}
	got := make([]byte, 4)
	if !b.ReadLocal(id, got, 0) || string(got) != "NEW!" {
		t.Fatal("newer local bytes lost", string(got))
	}
	if end, _, ok := b.Pending(id); !ok || end != 4 {
		t.Fatal(end, ok)
	}
	var released atomic.Bool
	b.DeferRelease(id, RequestID{1}, func(context.Context) error { released.Store(true); return nil })
	if released.Load() {
		t.Fatal("reference released before ACK")
	}
	b.mu.Lock()
	charged := b.bytes
	b.mu.Unlock()
	if charged != 8 {
		t.Fatal("inflight bytes escaped bound", charged)
	}
	close(resume)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if string(remote[:4]) != "NEW!" || !released.Load() {
		t.Fatal(string(remote[:4]), released.Load())
	}
}

func TestFileWriteBufferFailedSnapshotRetriesBeforeNewerBytes(t *testing.T) {
	ctx := context.Background()
	id := ObjectID{1}
	entered, resume := make(chan struct{}), make(chan struct{})
	var calls int
	var remote [4]byte
	b := NewFileWriteBuffer(func(_ context.Context, _ ObjectID, p []byte, off int64) (int, error) {
		calls++
		if calls == 1 {
			close(entered)
			<-resume
			return 0, syscall.EIO
		}
		copy(remote[off:], p)
		return len(p), nil
	})
	b.Write(ctx, id, []byte("old!"), 0)
	done := make(chan error, 1)
	go func() { done <- b.Flush(ctx, id) }()
	<-entered
	b.Write(ctx, id, []byte("NEW!"), 0)
	close(resume)
	if err := <-done; !errors.Is(err, syscall.EIO) {
		t.Fatal(err)
	}
	if err := b.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	if calls != 3 || string(remote[:]) != "NEW!" {
		t.Fatal("retry reordered overlapping data", calls, string(remote[:]))
	}
}

func TestFileWriteBufferBackgroundWorkersAreBoundedAndDrainAfterCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan ObjectID, 16)
	var active, peak atomic.Int32
	var canceled atomic.Bool
	b := NewFileWriteBuffer(func(ctx context.Context, id ObjectID, p []byte, _ int64) (int, error) {
		if canceled.Load() {
			return len(p), nil
		}
		n := active.Add(1)
		defer active.Add(-1)
		for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
		}
		entered <- id
		<-ctx.Done()
		return 0, ctx.Err()
	})
	for i := 1; i <= 16; i++ {
		b.Write(ctx, ObjectID{byte(i)}, []byte("queued"), 0)
	}
	b.StartBackground(ctx)
	for i := 0; i < 4; i++ {
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("independent inode did not publish")
		}
	}
	select {
	case <-entered:
		t.Fatal("more than four background RPCs")
	case <-time.After(20 * time.Millisecond):
	}
	b.StopBackground()
	cancel()
	canceled.Store(true)
	if err := b.FlushAll(context.Background()); err != nil {
		t.Fatal("live shutdown drain", err)
	}
	if peak.Load() != 4 || b.bytes != 0 {
		t.Fatal(peak.Load(), b.bytes)
	}
}

func TestFileWriteBufferReadLocalDoesNotInventMissingBytes(t *testing.T) {
	b := NewFileWriteBuffer(func(context.Context, ObjectID, []byte, int64) (int, error) { panic("unexpected publication") })
	id := ObjectID{1}
	ctx := context.Background()
	b.Write(ctx, id, []byte("a"), 1)
	b.Write(ctx, id, []byte("c"), 3)
	if b.ReadLocal(id, make([]byte, 4), 0) {
		t.Fatal("unwritten bytes reported as local data")
	}
	b.Write(ctx, id, []byte("b"), 2)
	got := make([]byte, 3)
	if !b.ReadLocal(id, got, 1) || string(got) != "abc" {
		t.Fatal(string(got))
	}
}

// A deterministic slow backend makes request coalescing measurable without a
// network, production bucket or filesystem-specific object operations.
func BenchmarkFileWriteBufferSlowACK(b *testing.B) {
	for _, buffered := range []bool{false, true} {
		name := "publish-each-write"
		if buffered {
			name = "coalesced"
		}
		b.Run(name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				write := func(context.Context, ObjectID, []byte, int64) (int, error) {
					time.Sleep(time.Millisecond)
					return 128, nil
				}
				if buffered {
					write = func(_ context.Context, _ ObjectID, p []byte, _ int64) (int, error) {
						time.Sleep(time.Millisecond)
						return len(p), nil
					}
				}
				buf := NewFileWriteBuffer(write)
				for j := 0; j < 32; j++ {
					buf.Write(context.Background(), ObjectID{1}, make([]byte, 128), int64(j*128))
					if !buffered {
						buf.Flush(context.Background(), ObjectID{1})
					}
				}
				buf.FlushAll(context.Background())
			}
		})
	}
}

func TestFileWriteBufferFullReleaseBacklogDrainsAfterMountCancellation(t *testing.T) {
	mount, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan struct{})
	var calls atomic.Int32
	b := NewFileWriteBuffer(func(ctx context.Context, _ ObjectID, p []byte, _ int64) (int, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-ctx.Done()
			return 0, ctx.Err()
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return len(p), nil
	})
	id := ObjectID{1}
	b.Write(mount, id, []byte("shutdown bytes"), 0)
	var released atomic.Int32
	for i := 0; i < fileReleaseBufferLimit; i++ {
		token := RequestID{byte(i), byte(i >> 8)}
		b.DeferRelease(id, token, func(ctx context.Context) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			released.Add(1)
			return nil
		})
	}
	b.StartBackground(mount)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("background did not enter ACK wait")
	}
	cancel()
	b.StopBackground()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.DeferRelease(id, RequestID{0xff, 0xff}, func(ctx context.Context) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			released.Add(1)
			return nil
		})
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("full release queue waited for canceled background/unmount")
	}
	if released.Load() != fileReleaseBufferLimit || calls.Load() != 2 {
		t.Fatal("pressure drain did not retry bytes with a live context", released.Load(), calls.Load())
	}
	if err := b.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if released.Load() != fileReleaseBufferLimit+1 {
		t.Fatal(released.Load())
	}
}

func TestFileWriteBufferCancellationDoesNotHideBackendFailure(t *testing.T) {
	mount, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered, resume := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	b := NewFileWriteBuffer(func(_ context.Context, _ ObjectID, p []byte, _ int64) (int, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-resume
			return 0, syscall.EIO
		}
		return len(p), nil
	})
	b.Write(mount, ObjectID{1}, []byte("retry"), 0)
	b.StartBackground(mount)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("background did not start")
	}
	cancel()
	b.StopBackground()
	close(resume)
	if err := b.FlushAll(context.Background()); !errors.Is(err, syscall.EIO) {
		t.Fatal("concurrent cancellation hid backend failure", err)
	}
	if err := b.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestFileWriteBufferPressureRetriesAvailableSnapshotBeforeWaiting(t *testing.T) {
	ctx := context.Background()
	a, c := ObjectID{1}, ObjectID{3}
	entered, resume := make(chan struct{}), make(chan struct{})
	failed := true
	b := NewFileWriteBuffer(func(_ context.Context, id ObjectID, p []byte, _ int64) (int, error) {
		if id == a {
			close(entered)
			<-resume
		}
		if id == (ObjectID{2}) && failed {
			return 0, syscall.EIO
		}
		return len(p), nil
	})
	b.Write(ctx, a, make([]byte, fileWriteBufferLimit/2), 0)
	b.Write(ctx, ObjectID{2}, make([]byte, fileWriteBufferLimit/2), 0)
	if err := b.Flush(ctx, ObjectID{2}); !errors.Is(err, syscall.EIO) {
		t.Fatal(err)
	}
	failed = false
	done := make(chan error, 1)
	go func() { done <- b.Flush(ctx, a) }()
	<-entered
	wait, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	n, err := b.Write(wait, c, []byte("x"), 0)
	close(resume)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if n != 1 || err != nil {
		t.Fatal("pressure waited for busy inode despite retryable capacity", n, err)
	}
}
