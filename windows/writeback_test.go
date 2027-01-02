// SPDX-License-Identifier: GPL-3.0-only
package winfs

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

type observedWriteView struct {
	FilesystemView
	mu        sync.Mutex
	writes    int
	syncs     int
	writeErr  error
	syncErr   error
	writeGate func(context.Context) error
}

func (v *observedWriteView) WriteAt(ctx context.Context, id client.ObjectID, data []byte, off int64) (int, error) {
	v.mu.Lock()
	v.writes++
	err, gate := v.writeErr, v.writeGate
	v.mu.Unlock()
	if err == nil && gate != nil {
		err = gate(ctx)
	}
	if err != nil {
		return 0, err
	}
	return v.FilesystemView.WriteAt(ctx, id, data, off)
}
func (v *observedWriteView) Sync(ctx context.Context, id client.ObjectID) error {
	v.mu.Lock()
	v.syncs++
	err := v.syncErr
	v.mu.Unlock()
	if err != nil {
		return err
	}
	return v.FilesystemView.Sync(ctx, id)
}
func (v *observedWriteView) observed() (int, int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.writes, v.syncs
}
func bufferedFixture(t *testing.T) (*Filesystem, *observedWriteView, uint64) {
	t.Helper()
	base, _ := fixture(t)
	view := &observedWriteView{FilesystemView: base.Volume}
	ctx, cancel := context.WithCancel(context.Background())
	f := New(ctx, view, false)
	f.writes.StopBackground()
	h, err := f.Open("/buffered", OpenOptions{Create: true, Read: true, Write: true}, 0600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		f.writes.StopBackground()
		cancel()
		view.mu.Lock()
		view.writeErr, view.syncErr = nil, nil
		view.mu.Unlock()
		if err := f.Publish(context.Background()); err != nil {
			t.Error(err)
		}
		_ = f.Close(h)
	})
	return f, view, h
}

func TestBufferedWindowsWritesCoalesceAcrossGetattr(t *testing.T) {
	f, view, h := bufferedFixture(t)
	want := make([]byte, 0, 64*128)
	for i := 0; i < 64; i++ {
		data := bytes.Repeat([]byte{byte(i)}, 128)
		want = append(want, data...)
		if n, err := f.Write(h, data, int64(i*128)); n != len(data) || err != nil {
			t.Fatal(n, err)
		}
		for j := range data {
			data[j] = 255 // The buffer must own the source bytes.
		}
		// FileInfoTimeout=0 can make WinFsp ask for fresh attributes after each
		// write. Those callbacks must not turn every staged write into an RPC.
		info, err := f.Stat("", h)
		if err != nil || info.Size != uint64(len(want)) || info.MtimeNS == 0 {
			t.Fatal(info, err)
		}
		if info, err = f.Lookup("/buffered"); err != nil || info.Size != uint64(len(want)) {
			t.Fatal(info, err)
		}
	}
	if writes, syncs := view.observed(); writes != 0 || syncs != 0 {
		t.Fatalf("ordinary writes/Getattr eagerly published or synced: writes=%d syncs=%d", writes, syncs)
	}
	// The staging buffer owns its source; callers can immediately reuse it.
	if err := f.Flush(h); err != nil {
		t.Fatal(err)
	}
	if writes, syncs := view.observed(); writes != 1 || syncs != 0 {
		t.Fatalf("Flush did not coalesce accepted publication: writes=%d syncs=%d", writes, syncs)
	}
	got := make([]byte, len(want))
	if n, err := f.Read(h, got, 0); err != nil || n != len(got) || !bytes.Equal(got, want) {
		t.Fatal(n, err)
	}
	if err := f.Sync("", h); err != nil {
		t.Fatal(err)
	}
	if _, syncs := view.observed(); syncs != 1 {
		t.Fatal("explicit Sync omitted durability fence", syncs)
	}
}

func TestBufferedWindowsPublicationErrorRetainsUnlinkedPin(t *testing.T) {
	f, view, h := bufferedFixture(t)
	if _, err := f.Write(h, []byte("survives close failure"), 0); err != nil {
		t.Fatal(err)
	}
	info, err := f.Stat("", h)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Remove("/buffered", false); err != nil {
		t.Fatal(err)
	}
	view.mu.Lock()
	view.writeErr = syscall.EIO
	view.mu.Unlock()
	if err := f.Close(h); !errors.Is(err, syscall.EIO) {
		t.Fatal("close hid publication failure", err)
	}
	if _, err := f.get(h); err != nil {
		t.Fatal("failed close dropped retryable handle/pin", err)
	}
	if _, err := view.Stat(f.Context, info.ID); err != nil {
		t.Fatal("failed close reclaimed unlinked inode", err)
	}
	view.mu.Lock()
	view.writeErr = nil
	view.mu.Unlock()
	got := make([]byte, len("survives close failure"))
	if n, err := f.Read(h, got, 0); err != nil || n != len(got) || string(got) != "survives close failure" {
		t.Fatal(n, string(got), err)
	}
	if err := f.Close(h); err != nil {
		t.Fatal(err)
	}
	if _, err := view.Stat(f.Context, info.ID); !errors.Is(err, client.ErrNotFound) && !errors.Is(err, syscall.ENOENT) {
		t.Fatal("successful final close retained unlinked inode", err)
	}
}

func TestBufferedWindowsMetadataAndAppendOrdering(t *testing.T) {
	f, view, h := bufferedFixture(t)
	if n, err := f.Write(h, []byte("abcdef"), 0); err != nil || n != 6 {
		t.Fatal(n, err)
	}
	when := uint64(time.Unix(1700000000, 123).UnixNano())
	if err := f.Setattr("", h, client.FSAttributes{MtimeNS: &when}); err != nil {
		t.Fatal(err)
	}
	if info, err := view.Stat(f.Context, mustHandle(t, f, h).id); err != nil || info.MtimeNS != when {
		t.Fatal("late writeback replaced explicit timestamp", info, err)
	}
	if _, err := f.Write(h, []byte("ghi"), 6); err != nil {
		t.Fatal(err)
	}
	appendHandle, err := f.Open("/buffered", OpenOptions{Write: true, Append: true}, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close(appendHandle)
	if n, err := f.Write(appendHandle, []byte("j"), 0); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	got := make([]byte, 10)
	if n, err := f.Read(h, got, 0); err != nil || n != 10 || string(got) != "abcdefghij" {
		t.Fatal("append used stale EOF", n, string(got), err)
	}
	size := uint64(3)
	if _, err := f.Write(h, []byte("pending"), 10); err != nil {
		t.Fatal(err)
	}
	if err := f.Setattr("", h, client.FSAttributes{Size: &size}); err != nil {
		t.Fatal(err)
	}
	if err := f.Flush(h); err != nil {
		t.Fatal(err)
	}
	if info, err := f.Stat("", h); err != nil || info.Size != 3 {
		t.Fatal("late writeback re-extended truncate", info, err)
	}
}

func mustHandle(t *testing.T, f *Filesystem, h uint64) handle {
	t.Helper()
	v, err := f.get(h)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestBufferedWindowsShutdownUsesLiveContext(t *testing.T) {
	base, _ := fixture(t)
	view := &observedWriteView{FilesystemView: base.Volume}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := New(ctx, view, false)
	h, err := f.Open("/shutdown", OpenOptions{Create: true, Read: true, Write: true}, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(h, []byte("shutdown"), 0); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := f.Publish(context.Background()); err != nil {
		t.Fatal("shutdown used cancelled mount context", err)
	}
	if writes, syncs := view.observed(); writes != 1 || syncs != 0 {
		t.Fatal(writes, syncs)
	}
}

func TestBufferedWindowsSyncPropagatesFenceError(t *testing.T) {
	f, view, h := bufferedFixture(t)
	if _, err := f.Write(h, []byte("publish before fence"), 0); err != nil {
		t.Fatal(err)
	}
	view.mu.Lock()
	view.syncErr = syscall.EIO
	view.mu.Unlock()
	if err := f.Sync("", h); !errors.Is(err, syscall.EIO) {
		t.Fatal("durability failure hidden", err)
	}
	if writes, syncs := view.observed(); writes != 1 || syncs != 1 {
		t.Fatal("Sync did not publish before its failed durability fence", writes, syncs)
	}
}

func TestBufferedWindowsBackgroundPublicationReportsErrors(t *testing.T) {
	f, view, h := bufferedFixture(t)
	view.mu.Lock()
	view.writeErr = syscall.EIO
	view.mu.Unlock()
	if _, err := f.Write(h, []byte("periodic"), 0); err != nil {
		t.Fatal(err)
	}
	f.writes.StartBackground(f.Context)
	awaitWindowsWrites(t, view, 1)
	view.mu.Lock()
	view.writeErr = nil
	view.mu.Unlock()
	awaitWindowsWrites(t, view, 2)
	if err := f.Flush(h); !errors.Is(err, syscall.EIO) {
		t.Fatal("successful retry erased background failure", err)
	}
	if err := f.Flush(h); err != nil {
		t.Fatal(err)
	}
}

func TestBufferedWindowsPartialWriteReportsAcceptedPrefix(t *testing.T) {
	f, view, h := bufferedFixture(t)
	view.mu.Lock()
	view.writeErr = syscall.EIO
	view.mu.Unlock()
	data := bytes.Repeat([]byte("p"), (8<<20)+1)
	n, err := f.Write(h, data, 0)
	if n != 8<<20 || !errors.Is(err, syscall.EIO) {
		t.Fatalf("lost staged prefix on publication failure: n=%d err=%v", n, err)
	}
	view.mu.Lock()
	view.writeErr = nil
	view.mu.Unlock()
	if err := f.Flush(h); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, n)
	if count, err := f.Read(h, got, 0); err != nil || count != n || !bytes.Equal(got, data[:n]) {
		t.Fatal(count, err)
	}
}

func TestBufferedWindowsIdleWriterPublishes(t *testing.T) {
	f, view, h := bufferedFixture(t)
	f.writes.StartBackground(f.Context)
	if _, err := f.Write(h, []byte("held open"), 0); err != nil {
		t.Fatal(err)
	}
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		writes, syncs := view.observed()
		if writes > 0 {
			if writes != 1 || syncs != 0 {
				t.Fatalf("idle publication added requests or durability: writes=%d syncs=%d", writes, syncs)
			}
			return
		}
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatal("open writer's buffered bytes never reached background publication")
		}
	}
}

func TestBufferedWindowsCancellationDuringBackgroundPublication(t *testing.T) {
	base, _ := fixture(t)
	view := &observedWriteView{FilesystemView: base.Volume}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := New(ctx, view, false)
	h, err := f.Open("/cancel-background", OpenOptions{Create: true, Write: true}, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(h, []byte("retry during shutdown"), 0); err != nil {
		t.Fatal(err)
	}
	f.writes.StopBackground()
	entered := make(chan struct{})
	view.mu.Lock()
	view.writeGate = func(ctx context.Context) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	}
	view.mu.Unlock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = f.writes.FlushAll(ctx)
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("background publication never entered backend")
	}
	cancel()
	<-done
	view.mu.Lock()
	view.writeGate = nil
	view.mu.Unlock()
	if err := f.Publish(context.Background()); err != nil {
		t.Fatal("intentional cancellation survived successful shutdown retry", err)
	}
	if writes, syncs := view.observed(); writes != 2 || syncs != 0 {
		t.Fatal(writes, syncs)
	}
	info, err := view.Lookup(context.Background(), client.FilesystemRootID(), "cancel-background")
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len("retry during shutdown"))
	if n, err := view.ReadAt(context.Background(), info.ID, got, 0); err != nil || n != len(got) || string(got) != "retry during shutdown" {
		t.Fatal(n, string(got), err)
	}
}

func TestWindowsBuffersSeveralBlocksBeforePublication(t *testing.T) {
	f, view, h := bufferedFixture(t)
	f.writes.StopBackground()
	for i := 0; i < 2; i++ {
		if n, err := f.Write(h, bytes.Repeat([]byte{byte(i + 1)}, client.FSObjectSize), int64(i*client.FSObjectSize)); err != nil || n != client.FSObjectSize {
			t.Fatal(n, err)
		}
	}
	if writes, syncs := view.observed(); writes != 0 || syncs != 0 {
		t.Fatal("WinFsp waited for a prior block publication", writes, syncs)
	}
	if err := f.Flush(h); err != nil {
		t.Fatal(err)
	}
	if writes, syncs := view.observed(); writes != 1 || syncs != 0 {
		t.Fatal("WinFsp did not publish a multi-block window", writes, syncs)
	}
}

func awaitWindowsWrites(t *testing.T, view *observedWriteView, count int) {
	t.Helper()
	until := time.After(3 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if n, _ := view.observed(); n >= count {
			return
		}
		select {
		case <-tick.C:
		case <-until:
			t.Fatal("background write did not arrive")
		}
	}
}
