// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// A window spans multiple 1 MiB format blocks, so a flush can use the native
// independent-write burst instead of forcing an ACK after each block.
const fileWriteBufferLimit = 8 << 20

type fileBufferedRange struct {
	offset int64
	data   []byte
	mtime  uint64
}

// FileWriteBuffer coalesces adjacent writes without caching any unwritten bytes.
// Adapters must keep an inode reference while data is pending, publish before
// reads/append/truncate/metadata mutations and close, and call FlushAll before
// shutdown. Flush only waits for WriteAt's acceptance; explicit Sync remains the
// adapter's responsibility. Failed publication retains its exact bytes for retry.
// All methods are concurrency safe; adapters serialize Flush plus a dependent
// operation to prevent a concurrent Write from slipping between them.
type FileWriteBuffer struct {
	// Detect publication across a path lookup, whose inode is initially unknown.
	published atomic.Uint64
	mu        sync.Mutex
	write     func(context.Context, ObjectID, []byte, int64) (int, error)
	pending   map[ObjectID]*fileBufferedRange
	releases  map[ObjectID]map[RequestID]func(context.Context) error
	busy      map[ObjectID]chan struct{}
	bytes     int
}

func NewFileWriteBuffer(write func(context.Context, ObjectID, []byte, int64) (int, error)) *FileWriteBuffer {
	return &FileWriteBuffer{write: write, busy: make(map[ObjectID]chan struct{}), pending: make(map[ObjectID]*fileBufferedRange)}
}

// Hold mu only for accounting. While publication runs, its bytes remain
// charged and visible to Pending. Only callers for this inode need to wait.
func (b *FileWriteBuffer) wait(ctx context.Context, id ObjectID) error {
	for b.busy[id] != nil {
		done := b.busy[id]
		b.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-done:
		}
		b.mu.Lock()
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}
func (b *FileWriteBuffer) flush(ctx context.Context, id ObjectID) error {
	if err := b.wait(ctx, id); err != nil {
		return err
	}
	if b.pending[id] == nil && len(b.releases[id]) == 0 {
		return nil
	}
	done := make(chan struct{})
	b.busy[id] = done
	defer func() { delete(b.busy, id); close(done) }()

	r := b.pending[id]
	if r != nil {
		b.mu.Unlock()
		n, err := b.write(ctx, id, r.data, r.offset)
		b.mu.Lock()
		if err != nil {
			return err
		}
		if n != len(r.data) {
			return io.ErrShortWrite
		}
		b.bytes -= len(r.data)
		delete(b.pending, id)
		b.published.Add(1)
	}
	for len(b.releases[id]) != 0 {
		for token, release := range b.releases[id] {
			b.mu.Unlock()
			err := release(ctx)
			b.mu.Lock()
			if err != nil {
				return err
			}
			delete(b.releases[id], token)
			break
		}
	}
	delete(b.releases, id)
	return nil
}

// DeferRelease takes ownership of a failed final-handle release. Native close
// callbacks are one-shot; retaining only the callback's handle would lose the
// ability to unpin after publication recovers. Callbacks must not reenter b.
// Their inode reference remains held until its bytes have published and the
// callback succeeds, including when no payload remains after an UNPIN error.
func (b *FileWriteBuffer) DeferRelease(id ObjectID, token RequestID, release func(context.Context) error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.releases == nil {
		b.releases = make(map[ObjectID]map[RequestID]func(context.Context) error)
	}
	if b.releases[id] == nil {
		b.releases[id] = make(map[RequestID]func(context.Context) error)
	}
	b.releases[id][token] = release
}

func (b *FileWriteBuffer) flushAll(ctx context.Context) error {
	ids := make(map[ObjectID]struct{}, len(b.pending)+len(b.releases))
	for id := range b.pending {
		ids[id] = struct{}{}
	}
	for id := range b.releases {
		ids[id] = struct{}{}
	}
	for id := range ids {
		if err := b.flush(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

func (b *FileWriteBuffer) Write(ctx context.Context, id ObjectID, data []byte, offset int64) (int, error) {
	if offset < 0 {
		return 0, syscall.EINVAL
	}
	if int64(len(data)) > math.MaxInt64-offset {
		return 0, syscall.EFBIG
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	total := 0
	for len(data) != 0 {
		if err := b.wait(ctx, id); err != nil {
			return total, err
		}
		r := b.pending[id]
		if r != nil && offset != r.offset+int64(len(r.data)) {
			if err := b.flush(ctx, id); err != nil {
				return total, err
			}
			r = nil
		}
		if b.bytes == fileWriteBufferLimit {
			// Prefer this inode. Otherwise reclaim just one available window.
			// If all bytes are in flight, wait for capacity, never flush all.
			victim := id
			if r == nil {
				for candidate := range b.pending {
					victim = candidate
					if b.busy[candidate] == nil {
						break
					}
				}
			}
			if b.busy[victim] != nil {
				if err := b.wait(ctx, victim); err != nil {
					return total, err
				}
			} else if err := b.flush(ctx, victim); err != nil {
				return total, err
			}
			continue
		}
		n := min(len(data), fileWriteBufferLimit-b.bytes)
		if r == nil {
			r = &fileBufferedRange{offset: offset}
			b.pending[id] = r
		}
		r.data = append(r.data, data[:n]...)
		r.mtime = uint64(time.Now().UnixNano())
		b.bytes += n
		total += n
		offset += int64(n)
		data = data[n:]
	}
	return total, nil
}

func (b *FileWriteBuffer) Flush(ctx context.Context, id ObjectID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.flush(ctx, id)
}

func (b *FileWriteBuffer) FlushAll(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.flushAll(ctx)
}

// Pending returns only locally written range metadata. Overlay its end over a
// fresh remote size with max; remote bytes outside the range are never cached.
func (b *FileWriteBuffer) Pending(id ObjectID) (end uint64, mtimeNS uint64, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if r := b.pending[id]; r != nil {
		return uint64(r.offset) + uint64(len(r.data)), r.mtime, true
	}
	return 0, 0, false
}
