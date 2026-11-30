// SPDX-License-Identifier: GPL-3.0-only
package winfs

import (
	"context"
	"errors"
	"syscall"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

// pendingInfo supplies the local EOF/timestamps without publishing a staged
// write. WinFsp may request file information after every write callback; flushing
// from Getattr would defeat coalescing. The underlying metadata is still read
// afresh, so this does not create a second read cache hiding remote mutations.
// ioMu is held by the caller.
func (f *Filesystem) pendingInfo(info client.FSInfo) client.FSInfo {
	if f.writes != nil {
		if end, modified, ok := f.writes.Pending(info.ID); ok {
			info.Size = max(info.Size, end)
			info.MtimeNS, info.CtimeNS = modified, modified
		}
	}
	return info
}

func (f *Filesystem) takeWritebackErrorLocked() error {
	err := f.writebackErr
	f.writebackErr = nil
	return err
}

func (f *Filesystem) rememberNativeErrorLocked(err error) {
	if err == nil || errors.Is(err, syscall.EBADF) || f.Context.Err() != nil && errors.Is(err, f.Context.Err()) {
		return
	}
	if f.writebackErr == nil {
		f.writebackErr = err
	}
}

// publishLocked confirms visibility, not physical durability. A failed buffer
// remains owned by the shared write buffer; errors from background publication
// are reported at the next write/flush/close boundary even after a later retry.
func (f *Filesystem) publishLocked(ctx context.Context, id client.ObjectID) error {
	prior := f.takeWritebackErrorLocked()
	if f.writes == nil {
		return prior
	}
	return errors.Join(prior, f.writes.Flush(ctx, id))
}

// Flush is the native close/cleanup flush, which publishes bytes without adding
// a physical fence. Applications request durability through Sync/Fsync.
func (f *Filesystem) Flush(h uint64) error {
	v, release, err := f.acquire(h)
	if err != nil {
		return err
	}
	defer release()
	f.ioMu.Lock()
	defer f.ioMu.Unlock()
	return f.publishLocked(f.Context, v.id)
}

// Native cleanup may discard Flush's result. Preserve it until an operation
// with a reportable result (including explicit Sync or shutdown Publish) sees it.
func (f *Filesystem) nativeFlush(h uint64) error {
	err := f.Flush(h)
	if err != nil {
		f.ioMu.Lock()
		f.rememberNativeErrorLocked(err)
		f.startWritebackLocked()
		f.ioMu.Unlock()
	}
	return err
}

// Publish drains all locally staged data without a durability fence. Shutdown
// supplies a fresh context before the connection's final Sync so cancellation
// cannot strand bytes that have not yet reached the protocol client.
func (f *Filesystem) Publish(ctx context.Context) error {
	f.ioMu.Lock()
	defer f.ioMu.Unlock()
	prior := f.takeWritebackErrorLocked()
	if f.writes == nil {
		return prior
	}
	return errors.Join(prior, f.writes.FlushAll(ctx))
}

func (f *Filesystem) startWritebackLocked() {
	if f.writeback != nil || f.Context.Err() != nil {
		return
	}
	f.writeback = time.AfterFunc(time.Second, f.backgroundWriteback)
}
func (f *Filesystem) backgroundWriteback() {
	f.ioMu.Lock()
	defer f.ioMu.Unlock()
	f.writeback = nil
	if f.Context.Err() != nil {
		return // The shutdown drain uses a separate live context.
	}
	if err := f.writes.FlushAll(f.Context); err != nil {
		if f.Context.Err() != nil && errors.Is(err, f.Context.Err()) {
			// Cancellation can race an in-flight publication. Preserve the
			// buffer for the live shutdown context without manufacturing a
			// persistent error from the intentional cancellation itself.
			return
		}
		if f.writebackErr == nil {
			f.writebackErr = err
		}
		// Bounded RAM is retained; a later successful retry does not erase the
		// recorded error before a foreground operation has observed it.
		f.startWritebackLocked()
	}
}
