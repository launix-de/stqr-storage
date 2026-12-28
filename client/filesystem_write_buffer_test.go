// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestFileWriteBufferCoalescesOnlyWrittenRanges(t *testing.T) {
	ctx := context.Background()
	id := ObjectID{1}
	remote := bytes.Repeat([]byte("r"), 64)
	calls := 0
	b := NewFileWriteBuffer(func(_ context.Context, got ObjectID, p []byte, off int64) (int, error) {
		if got != id {
			t.Fatal("wrong inode")
		}
		calls++
		copy(remote[off:], p)
		return len(p), nil
	})
	for off := 4; off < 20; off += 4 {
		p := []byte("data")
		if n, err := b.Write(ctx, id, p, int64(off)); n != len(p) || err != nil {
			t.Fatal(n, err)
		}
		p[0] = 'X' // The buffer must own its bytes after Write returns.
	}
	if calls != 0 {
		t.Fatal("ordinary burst published eagerly", calls)
	}
	if end, stamp, ok := b.Pending(id); !ok || end != 20 || stamp == 0 {
		t.Fatal(end, stamp, ok)
	}
	remote[1] = 'z' // An independent remote writer updates an unwritten byte.
	if err := b.Flush(ctx, id); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || remote[1] != 'z' || string(remote[4:20]) != "datadatadatadata" || remote[20] != 'r' {
		t.Fatal(calls, string(remote))
	}
	if _, _, ok := b.Pending(id); ok {
		t.Fatal("successful flush remained pending")
	}
	if _, err := b.Write(ctx, id, []byte("A"), 2); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Write(ctx, id, []byte("B"), 8); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || remote[2] != 'A' || remote[8] == 'B' {
		t.Fatal("noncontiguous boundary", calls, string(remote))
	}
	if err := b.FlushAll(ctx); err != nil || calls != 3 || remote[8] != 'B' {
		t.Fatal(err, calls)
	}
}

func TestFileWriteBufferBoundAndRetry(t *testing.T) {
	ctx := context.Background()
	var failed bool
	var short bool
	calls := 0
	b := NewFileWriteBuffer(func(_ context.Context, _ ObjectID, p []byte, _ int64) (int, error) {
		calls++
		if len(p) > fileWriteBufferLimit {
			t.Fatal("publication exceeds limit", len(p))
		}
		if failed {
			return 0, syscall.EIO
		}
		if short {
			return len(p) - 1, nil
		}
		return len(p), nil
	})
	for i := 0; i < 4; i++ {
		if n, err := b.Write(ctx, ObjectID{byte(i)}, make([]byte, fileWriteBufferLimit/4), 0); n != fileWriteBufferLimit/4 || err != nil {
			t.Fatal(n, err)
		}
	}
	if b.bytes != fileWriteBufferLimit || calls != 0 {
		t.Fatal(b.bytes, calls)
	}
	failed = true
	if n, err := b.Write(ctx, ObjectID{7}, []byte("x"), 0); n != 0 || !errors.Is(err, syscall.EIO) {
		t.Fatal(n, err)
	}
	if b.bytes != fileWriteBufferLimit {
		t.Fatal("failed flush discarded bytes", b.bytes)
	}
	failed = false
	short = true
	if err := b.Flush(ctx, ObjectID{0}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatal(err)
	}
	if b.bytes != fileWriteBufferLimit {
		t.Fatal("short write discarded bytes", b.bytes)
	}
	short = false
	if err := b.FlushAll(ctx); err != nil || b.bytes != 0 {
		t.Fatal(err, b.bytes)
	}
	if n, err := b.Write(ctx, ObjectID{8}, make([]byte, fileWriteBufferLimit+1), 0); n != fileWriteBufferLimit+1 || err != nil {
		t.Fatal(n, err)
	}
	if b.bytes != 1 {
		t.Fatal("large write not split at mount bound", b.bytes)
	}
	if err := b.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Write(ctx, ObjectID{}, []byte("x"), -1); !errors.Is(err, syscall.EINVAL) {
		t.Fatal(err)
	}
	if _, err := b.Write(ctx, ObjectID{}, []byte("xx"), math.MaxInt64); !errors.Is(err, syscall.EFBIG) {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := b.Write(cancelled, ObjectID{}, []byte("x"), 0); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestFileWriteBufferConcurrentPublish(t *testing.T) {
	ctx := context.Background()
	// Separate backing slots permit concurrent callbacks for distinct inodes.
	var remote [17][]byte
	b := NewFileWriteBuffer(func(_ context.Context, id ObjectID, p []byte, off int64) (int, error) {
		end := int(off) + len(p)
		if len(remote[id[0]]) < end {
			remote[id[0]] = append(remote[id[0]], make([]byte, end-len(remote[id[0]]))...)
		}
		copy(remote[id[0]][off:], p)
		return len(p), nil
	})
	var workers sync.WaitGroup
	for i := 1; i <= 16; i++ {
		workers.Add(1)
		go func(i int) {
			defer workers.Done()
			id := ObjectID{byte(i)}
			for off := 0; off < 128*1024; off += 4096 {
				p := bytes.Repeat([]byte{byte(i)}, 4096)
				if n, err := b.Write(ctx, id, p, int64(off)); n != len(p) || err != nil {
					t.Errorf("write %d %v", n, err)
					return
				}
				if off%16384 == 0 {
					if err := b.FlushAll(ctx); err != nil {
						t.Error(err)
						return
					}
				}
			}
		}(i)
	}
	workers.Wait()
	if err := b.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 16; i++ {
		want := bytes.Repeat([]byte{byte(i)}, 128*1024)
		if !bytes.Equal(remote[i], want) {
			t.Fatalf("concurrent publication lost bytes for inode %d", i)
		}
	}
}

func TestFileWriteBufferRetainsFinalReferenceUntilPublicationAndRelease(t *testing.T) {
	ctx := context.Background()
	id := ObjectID{9}
	token := RequestID{8}
	writeErr, releaseErr := error(syscall.EIO), error(syscall.EIO)
	released := 0
	b := NewFileWriteBuffer(func(_ context.Context, _ ObjectID, p []byte, _ int64) (int, error) {
		if writeErr != nil {
			return 0, writeErr
		}
		return len(p), nil
	})
	if _, err := b.Write(ctx, id, []byte("owned"), 0); err != nil {
		t.Fatal(err)
	}
	b.DeferRelease(id, token, func(context.Context) error { released++; return releaseErr })
	if err := b.FlushAll(ctx); !errors.Is(err, syscall.EIO) || released != 0 {
		t.Fatal("unpublished data lost its pin", released, err)
	}
	writeErr = nil
	if err := b.FlushAll(ctx); !errors.Is(err, syscall.EIO) || released != 1 || b.bytes != 0 {
		t.Fatal("release failure lost retry state", released, b.bytes, err)
	}
	releaseErr = nil
	if err := b.FlushAll(ctx); err != nil || released != 2 {
		t.Fatal("release did not recover", released, err)
	}
	if err := b.FlushAll(ctx); err != nil || released != 2 {
		t.Fatal("retired pin released again", released, err)
	}
}

func TestFileWriteBufferPressureSkipsBusyInode(t *testing.T) {
	ctx := context.Background()
	a, b, c := ObjectID{1}, ObjectID{2}, ObjectID{3}
	entered, resume := make(chan struct{}), make(chan struct{})
	buf := NewFileWriteBuffer(func(_ context.Context, id ObjectID, p []byte, _ int64) (int, error) {
		if id == a {
			close(entered)
			<-resume
		}
		return len(p), nil
	})
	for _, id := range []ObjectID{a, b} {
		if _, err := buf.Write(ctx, id, make([]byte, fileWriteBufferLimit/2), 0); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan error, 1)
	go func() { done <- buf.Flush(ctx, a) }()
	<-entered
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	n, err := buf.Write(wait, c, []byte("x"), 0)
	_, _, stillPending := buf.Pending(a)
	_, _, otherPending := buf.Pending(b)
	close(resume)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if n != 1 || err != nil || !stillPending || otherPending || buf.bytes != 1 {
		t.Fatalf("write %d %v pending %t %t bytes %d", n, err, stillPending, otherPending, buf.bytes)
	}
}
