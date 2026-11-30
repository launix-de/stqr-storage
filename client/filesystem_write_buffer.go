// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"io"
	"math"
	"sync"
	"syscall"
	"time"
)

const fileWriteBufferLimit = 1 << 20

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
	mu      sync.Mutex
	write   func(context.Context, ObjectID, []byte, int64) (int, error)
	pending map[ObjectID]*fileBufferedRange
	bytes   int
}

func NewFileWriteBuffer(write func(context.Context, ObjectID, []byte, int64) (int, error)) *FileWriteBuffer {
	return &FileWriteBuffer{write: write, pending: make(map[ObjectID]*fileBufferedRange)}
}

func (b *FileWriteBuffer) flush(ctx context.Context, id ObjectID) error {
	r := b.pending[id]
	if r == nil {
		return nil
	}
	n, err := b.write(ctx, id, r.data, r.offset)
	if err != nil {
		return err
	}
	if n != len(r.data) {
		return io.ErrShortWrite
	}
	b.bytes -= len(r.data)
	delete(b.pending, id)
	return nil
}

func (b *FileWriteBuffer) flushAll(ctx context.Context) error {
	for id := range b.pending {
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
		r := b.pending[id]
		if r != nil && offset != r.offset+int64(len(r.data)) {
			if err := b.flush(ctx, id); err != nil {
				return total, err
			}
			r = nil
		}
		if b.bytes == fileWriteBufferLimit {
			if err := b.flushAll(ctx); err != nil {
				return total, err
			}
			r = nil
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
