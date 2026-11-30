// SPDX-License-Identifier: GPL-3.0-only
package winfs

import (
	"context"
	"errors"
	"github.com/launix-de/stqr-storage/client"
	"syscall"
	"testing"
)

func TestReviewNativeCloseFailureSurvivesSuccessfulBackgroundRetry(t *testing.T) {
	f, view, h := bufferedFixture(t)
	id := mustHandle(t, f, h).id
	if _, err := f.Write(h, []byte("last closed writer"), 0); err != nil {
		t.Fatal(err)
	}
	f.ioMu.Lock()
	f.writeback.Stop()
	f.writeback = nil
	f.ioMu.Unlock()
	view.mu.Lock()
	view.writeErr = syscall.EIO
	view.mu.Unlock()
	if err := f.Remove("/buffered", false); err != nil {
		t.Fatal(err)
	}
	// Native Windows Close has no application-visible error result.
	if err := f.nativeClose(h); !errors.Is(err, syscall.EIO) {
		t.Fatal("fault not reached", err)
	}
	f.ioMu.Lock()
	if f.writeback != nil {
		f.writeback.Stop()
		f.writeback = nil
	}
	f.ioMu.Unlock()
	view.mu.Lock()
	view.writeErr = nil
	view.mu.Unlock()
	f.backgroundWriteback()
	if _, err := view.Stat(context.Background(), id); !errors.Is(err, client.ErrNotFound) && !errors.Is(err, syscall.ENOENT) {
		t.Fatal("recovered native close retained pin", err)
	}
	if err := f.Publish(context.Background()); !errors.Is(err, syscall.EIO) {
		t.Fatal("successful background retry erased unreportable native Close failure", err)
	}
}

func TestReviewCancelledNativeCloseDrainsWithLiveShutdownContext(t *testing.T) {
	base, _ := fixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	f := New(ctx, base.Volume, false)
	h, err := f.Open("/native-cancel", OpenOptions{Create: true, Write: true}, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.Write(h, []byte("shutdown"), 0); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err = f.nativeClose(h); !errors.Is(err, context.Canceled) {
		t.Fatal("cancel fixture", err)
	}
	if err = f.Publish(context.Background()); err != nil {
		t.Fatal("normal shutdown cancellation became persistent error", err)
	}
}

func TestReviewUnrelatedNativeCloseRetiresItsOwnPinDespitePriorError(t *testing.T) {
	f, view, h := bufferedFixture(t)
	id := mustHandle(t, f, h).id
	if err := f.Remove("/buffered", false); err != nil {
		t.Fatal(err)
	}
	f.ioMu.Lock()
	f.writebackErr = syscall.EIO
	f.ioMu.Unlock()
	if err := f.nativeClose(h); !errors.Is(err, syscall.EIO) {
		t.Fatal("prior error not retained", err)
	}
	if _, err := view.Stat(context.Background(), id); !errors.Is(err, client.ErrNotFound) && !errors.Is(err, syscall.ENOENT) {
		t.Fatal("unrelated prior error retained a clean inode pin", err)
	}
	if err := f.Publish(context.Background()); !errors.Is(err, syscall.EIO) {
		t.Fatal("native close consumed unreportable prior error", err)
	}
}
