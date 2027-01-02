// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package client

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

type fuseHeldACKView struct {
	*Filesystem
	entered  chan struct{}
	resume   chan struct{}
	once     sync.Once
	calls    atomic.Int32
	releases atomic.Int32
}

func (v *fuseHeldACKView) WriteAt(ctx context.Context, id ObjectID, p []byte, off int64) (int, error) {
	hold := false
	v.once.Do(func() { hold = true; close(v.entered) })
	v.calls.Add(1)
	if hold {
		select {
		case <-v.resume:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return v.Filesystem.WriteAt(ctx, id, p, off)
}
func (v *fuseHeldACKView) Release(ctx context.Context, id ObjectID, token RequestID) error {
	err := v.Filesystem.Release(ctx, id, token)
	if err == nil {
		v.releases.Add(1)
	}
	return err
}
func waitFUSEAsync(t *testing.T, done <-chan struct{}, message string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal(message)
	}
}
func TestFilesystemFUSEHeldACKDoesNotBlockWriteReadOrClose(t *testing.T) {
	base, _ := newTestFS(t)
	view := &fuseHeldACKView{Filesystem: base, entered: make(chan struct{}), resume: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root := NewFUSERoot(view)
	root.numbers.buffer.StartBackground(ctx)
	t.Cleanup(func() {
		select {
		case <-view.resume:
		default:
			close(view.resume)
		}
		root.numbers.buffer.StopBackground()
		cancel()
		_ = root.numbers.buffer.FlushAll(context.Background())
	})
	fusefs.NewNodeFS(root, &fusefs.Options{NullPermissions: true})
	var entry fuse.EntryOut
	inode, h, _, errno := root.Create(ctx, "async", syscall.O_RDWR, 0600, &entry)
	if errno != 0 {
		t.Fatal(errno)
	}
	node := inode.Operations().(*FSNode)
	other, _, errno := node.Open(ctx, syscall.O_RDWR)
	if errno != 0 {
		t.Fatal(errno)
	}
	if _, errno = node.Write(ctx, h, []byte("old!"), 0); errno != 0 {
		t.Fatal(errno)
	}
	waitFUSEAsync(t, view.entered, "background publication did not start")
	localStart := time.Now()
	localDone := make(chan struct{})
	go func() {
		defer close(localDone)
		if _, e := node.Write(ctx, h, []byte("NEW!"), 0); e != 0 {
			t.Error(e)
			return
		}
		result, e := node.Read(ctx, h, make([]byte, 4), 0)
		if e != 0 {
			t.Error(e)
			return
		}
		got, status := result.Bytes(nil)
		if status != 0 || string(got) != "NEW!" {
			t.Error(string(got), status)
		}
		if e = node.Flush(ctx, h); e != 0 {
			t.Error(e)
		}
		if e = h.(*fsOpenFile).Release(ctx); e != 0 {
			t.Error(e)
		}
	}()
	waitFUSEAsync(t, localDone, "ordinary write/read/close waited for remote ACK")
	t.Logf("held ACK: local write/read/close completed in %s", time.Since(localStart))
	if view.releases.Load() != 0 {
		t.Fatal("close released pin before accepted bytes")
	}
	if end, _, ok := root.numbers.buffer.Pending(node.id); !ok || end != 4 {
		t.Fatal(end, ok)
	}
	syncDone := make(chan struct{})
	go func() {
		defer close(syncDone)
		if e := node.Fsync(ctx, other, 0); e != 0 {
			t.Error(e)
		}
	}()
	select {
	case <-syncDone:
		t.Fatal("fsync returned before ACK")
	case <-time.After(20 * time.Millisecond):
	}
	close(view.resume)
	waitFUSEAsync(t, syncDone, "fsync failed to complete after ACK")
	if errno = other.(*fsOpenFile).Release(ctx); errno != 0 {
		t.Fatal(errno)
	}
	if err := root.numbers.buffer.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 4)
	if _, err := base.ReadAt(ctx, node.id, got, 0); err != nil && err != io.EOF || string(got) != "NEW!" {
		t.Fatal(string(got), err)
	}
	if view.releases.Load() != 2 {
		t.Fatal("deferred references not retired", view.releases.Load())
	}
}

func TestFilesystemKernelMountCloseWhileACKHeld(t *testing.T) {
	if os.Getenv("STQR_TEST_FUSE") != "1" {
		t.Skip("set STQR_TEST_FUSE=1 to exercise a real kernel mount")
	}
	base, err := OpenFilesystem(context.Background(), NewMemoryFilesystemStore(), FSOptions{Create: true, UID: uint32(os.Getuid()), GID: uint32(os.Getgid())})
	if err != nil {
		t.Fatal(err)
	}
	view := &fuseHeldACKView{Filesystem: base, entered: make(chan struct{}), resume: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	buffer := NewFileWriteBuffer(view.WriteAt)
	mountpoint := t.TempDir()
	mounted, err := MountFilesystem(view, mountpoint, FSMountOptions{Context: ctx, WriteBuffer: buffer})
	if err != nil {
		t.Fatal(err)
	}
	var resumed sync.Once
	unblock := func() { resumed.Do(func() { close(view.resume) }) }
	t.Cleanup(func() {
		unblock()
		_ = mounted.Unmount()
		mounted.Wait()
		buffer.StopBackground()
		cancel()
		if err := buffer.FlushAll(context.Background()); err != nil {
			t.Error(err)
		}
	})
	name := filepath.Join(mountpoint, "held-ack")
	h, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.Write([]byte("first")); err != nil {
		t.Fatal(err)
	}
	waitFUSEAsync(t, view.entered, "kernel write never reached background publication")
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := h.WriteAt([]byte("tail"), 5); err != nil {
			t.Error(err)
		}
		if err := h.Close(); err != nil {
			t.Error(err)
		}
	}()
	waitFUSEAsync(t, done, "kernel write/close waited for ACK")
	if view.releases.Load() != 0 {
		t.Fatal("kernel close released dirty inode")
	}
	unblock()
	if err := buffer.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(name)
	if err != nil || string(got) != "firsttail" {
		t.Fatal(string(got), err)
	}
}

func BenchmarkFilesystemFUSESlowACK(b *testing.B) {
	for _, barrier := range []bool{false, true} {
		name := "ordinary-close"
		if barrier {
			name = "fsync-each-write"
		}
		b.Run(name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				base, err := OpenFilesystem(context.Background(), NewMemoryFilesystemStore(), FSOptions{Create: true})
				if err != nil {
					b.Fatal(err)
				}
				root := NewFUSERoot(&fuseSlowACKView{Filesystem: base})
				root.numbers.buffer.StopBackground()
				fusefs.NewNodeFS(root, &fusefs.Options{NullPermissions: true})
				var entry fuse.EntryOut
				inode, h, _, e := root.Create(context.Background(), "bench", syscall.O_RDWR, 0600, &entry)
				if e != 0 {
					b.Fatal(e)
				}
				node := inode.Operations().(*FSNode)
				for j := 0; j < 32; j++ {
					if _, e := node.Write(context.Background(), h, make([]byte, 128), int64(j*128)); e != 0 {
						b.Fatal(e)
					}
					if barrier {
						if e := node.Fsync(context.Background(), h, 0); e != 0 {
							b.Fatal(e)
						}
					}
				}
				h.(*fsOpenFile).Release(context.Background())
				if err := root.numbers.buffer.FlushAll(context.Background()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

type fuseSlowACKView struct{ *Filesystem }

func (v *fuseSlowACKView) WriteAt(ctx context.Context, id ObjectID, p []byte, off int64) (int, error) {
	time.Sleep(time.Millisecond)
	return v.Filesystem.WriteAt(ctx, id, p, off)
}
