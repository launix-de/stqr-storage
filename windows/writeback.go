// SPDX-License-Identifier: GPL-3.0-only
package winfs

import (
	"context"

	"github.com/launix-de/stqr-storage/client"
)

// pendingInfo supplies the local EOF/timestamps without publishing a staged
// write. WinFsp may request file information after every write callback; flushing
// from Getattr would defeat coalescing. The underlying metadata is still read
// afresh, so this does not create a second read cache hiding remote mutations.
func (f *Filesystem) pendingInfo(info client.FSInfo) client.FSInfo {
	if f.writes != nil {
		if end, modified, ok := f.writes.Pending(info.ID); ok {
			info.Size = max(info.Size, end)
			info.MtimeNS, info.CtimeNS = modified, modified
		}
	}
	return info
}

// publishLocked confirms visibility, not physical durability. A failed buffer
// remains owned by the shared write buffer; errors from background publication
// are reported at the next write/flush/close boundary even after a later retry.
func (f *Filesystem) publishLocked(ctx context.Context, id client.ObjectID) error {
	if f.writes == nil {
		return nil
	}
	return f.writes.Flush(ctx, id)
}

// Flush is the direct API publication barrier, which publishes bytes without adding
// a physical fence. Applications request durability through Sync/Fsync.
func (f *Filesystem) Flush(h uint64) error {
	v, release, err := f.acquire(h)
	if err != nil {
		return err
	}
	defer release()
	unlock := f.lockInode(v.id)
	defer unlock()
	return f.publishLocked(f.Context, v.id)
}

// Native cleanup acknowledges local staging; explicit Fsync drains and fences.
func (f *Filesystem) nativeFlush(h uint64) error {
	_, release, err := f.acquire(h)
	if err != nil {
		return err
	}
	defer release()
	// FUSE-style cleanup is an ordinary close boundary. Explicit WinFsp Fsync
	// enters Sync, which drains publication and then executes the durable fence.
	return nil
}

// Publish drains all locally staged data without a durability fence. Shutdown
// supplies a fresh context before the connection's final Sync so cancellation
// cannot strand bytes that have not yet reached the protocol client.
func (f *Filesystem) Publish(ctx context.Context) error {
	if f.writes == nil {
		return nil
	}
	return f.writes.FlushAll(ctx)
}

func (f *Filesystem) statWithPending(id client.ObjectID) (client.FSInfo, error) {
	end, modified, pending := f.writes.Pending(id)
	info, err := f.Volume.Stat(f.Context, id)
	if err == nil && pending {
		info.Size = max(info.Size, end)
		info.MtimeNS, info.CtimeNS = modified, modified
	}
	return info, err
}

// StopWriteback stops new background work before the caller's live-context
// shutdown Publish and final connection Sync. It does not discard staged data.
func (f *Filesystem) StopWriteback() { f.writes.StopBackground() }
