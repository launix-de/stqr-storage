// SPDX-License-Identifier: GPL-3.0-only
package winfs

import (
	"context"
	"errors"
	"syscall"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func TestReviewNativeCloseFailureSurvivesSuccessfulBackgroundRetry(t *testing.T) {
	f, view, h := bufferedFixture(t)
	id := mustHandle(t, f, h).id
	if _, err := f.Write(h, []byte("last closed writer"), 0); err != nil {
		t.Fatal(err)
	}
	view.mu.Lock()
	view.writeErr = syscall.EIO
	view.mu.Unlock()
	if err := f.Remove("/buffered", false); err != nil {
		t.Fatal(err)
	}
	// Native Windows Close has no application-visible error result.
	if err := f.nativeClose(h); err != nil {
		t.Fatal("fault not reached", err)
	}
	f.writes.StartBackground(f.Context)
	awaitWindowsWrites(t, view, 1)
	view.mu.Lock()
	view.writeErr = nil
	view.mu.Unlock()
	awaitWindowsWrites(t, view, 2)
	if err := f.Publish(context.Background()); !errors.Is(err, syscall.EIO) {
		t.Fatal("successful retry erased background failure", err)
	}
	if _, err := view.Stat(context.Background(), id); !errors.Is(err, client.ErrNotFound) && !errors.Is(err, syscall.ENOENT) {
		t.Fatal("recovered native close retained pin", err)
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
	if err = f.nativeClose(h); err != nil {
		t.Fatal("cancel fixture", err)
	}
	if err = f.Publish(context.Background()); err != nil {
		t.Fatal("normal shutdown cancellation became persistent error", err)
	}
}

func TestReviewNativeCloseDoesNotConsumeUnreportableBackgroundError(t *testing.T) {
	f, view, h := bufferedFixture(t)
	if _, err := f.Write(h, []byte("retry"), 0); err != nil {
		t.Fatal(err)
	}
	view.mu.Lock()
	view.writeErr = syscall.EIO
	view.mu.Unlock()
	f.writes.StartBackground(f.Context)
	awaitWindowsWrites(t, view, 1)
	if err := f.nativeClose(h); err != nil {
		t.Fatal(err)
	}
	view.mu.Lock()
	view.writeErr = nil
	view.mu.Unlock()
	awaitWindowsWrites(t, view, 2)
	if err := f.Publish(context.Background()); !errors.Is(err, syscall.EIO) {
		t.Fatal("native close consumed unreportable failure", err)
	}
}
