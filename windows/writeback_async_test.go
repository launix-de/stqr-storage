// SPDX-License-Identifier: GPL-3.0-only
package winfs

import (
	"context"
	"github.com/launix-de/stqr-storage/client"
	"sync"
	"testing"
	"time"
)

func TestWindowsHeldACKDoesNotBlockWriteReadCleanupOrOtherInode(t *testing.T) {
	f, view, h := bufferedFixture(t)
	entered, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	view.mu.Lock()
	view.writeGate = func(ctx context.Context) error {
		hold := false
		once.Do(func() { hold = true; close(entered) })
		if hold {
			select {
			case <-resume:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	view.mu.Unlock()
	var resumed sync.Once
	unblock := func() { resumed.Do(func() { close(resume) }) }
	t.Cleanup(unblock)
	syncHandle, err := f.Open("/buffered", OpenOptions{Read: true, Write: true}, 0)
	if err != nil {
		t.Fatal(err)
	}
	other, err := f.Open("/independent", OpenOptions{Create: true, Read: true, Write: true}, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.nativeClose(other)
	f.writes.StartBackground(f.Context)
	if _, err = f.Write(h, []byte("old!"), 0); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("background publication did not start")
	}
	start := time.Now()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := f.Write(h, []byte("NEW!"), 0); err != nil {
			t.Error(err)
		}
		got := make([]byte, 4)
		if n, err := f.Read(h, got, 0); err != nil || n != 4 || string(got) != "NEW!" {
			t.Error(n, string(got), err)
		}
		if _, err := f.Write(other, []byte("other"), 0); err != nil {
			t.Error(err)
		}
		got = make([]byte, 5)
		if n, err := f.Read(other, got, 0); err != nil || n != 5 || string(got) != "other" {
			t.Error(n, string(got), err)
		}
		if err := f.nativeFlush(h); err != nil {
			t.Error(err)
		}
		if err := f.nativeClose(h); err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		unblock()
		t.Fatal("write/read/native close waited for ACK")
	}
	t.Logf("held ACK: local write/read/cleanup and another inode completed in %s", time.Since(start))
	syncDone := make(chan error, 1)
	go func() { syncDone <- f.Sync("", syncHandle) }()
	select {
	case err := <-syncDone:
		t.Fatal("Sync returned before ACK", err)
	case <-time.After(20 * time.Millisecond):
	}
	unblock()
	if err := <-syncDone; err != nil {
		t.Fatal(err)
	}
	if err := f.nativeClose(syncHandle); err != nil {
		t.Fatal(err)
	}
	if err := f.Publish(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkWindowsSlowACK(b *testing.B) {
	for _, barrier := range []bool{false, true} {
		name := "ordinary-close"
		if barrier {
			name = "sync-each-write"
		}
		b.Run(name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				// Use the ordinary core, with a reproducible 1 ms acceptance delay.
				base, err := client.OpenFilesystem(context.Background(), client.NewMemoryFilesystemStore(), client.FSOptions{Create: true})
				if err != nil {
					b.Fatal(err)
				}
				view := &observedWriteView{FilesystemView: base, writeGate: func(context.Context) error { time.Sleep(time.Millisecond); return nil }}
				f := New(context.Background(), view, false)
				f.writes.StopBackground()
				h, err := f.Open("/bench", OpenOptions{Create: true, Write: true}, 0600)
				if err != nil {
					b.Fatal(err)
				}
				for j := 0; j < 32; j++ {
					if _, err := f.Write(h, make([]byte, 128), int64(j*128)); err != nil {
						b.Fatal(err)
					}
					if barrier {
						if err := f.Sync("", h); err != nil {
							b.Fatal(err)
						}
					}
				}
				if err := f.nativeClose(h); err != nil {
					b.Fatal(err)
				}
				if err := f.Publish(context.Background()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestWindowsNativeCloseFullReleaseBacklogAfterCancellation(t *testing.T) {
	base, _ := fixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	f := New(ctx, base.Volume, false)
	f.writes.StopBackground()
	h, err := f.Open("/pressure-shutdown", OpenOptions{Create: true, Write: true}, 0600)
	if err != nil {
		t.Fatal(err)
	}
	id := mustHandle(t, f, h).id
	cancel()
	// Fill only the bounded ownership queue; the final real handle below proves
	// native close can make progress before unmount permits the shutdown drain.
	for i := 0; i < 1024; i++ {
		f.writes.DeferRelease(id, client.RequestID{byte(i), byte(i >> 8)}, func(ctx context.Context) error { return ctx.Err() })
	}
	done := make(chan error, 1)
	go func() { done <- f.nativeClose(h) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("native close deadlocked with stopped background scheduler")
	}
	if err := f.Publish(context.Background()); err != nil {
		t.Fatal(err)
	}
}
