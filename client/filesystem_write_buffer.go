// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"errors"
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
const fileReleaseBufferLimit = 1024

type fileBufferedRange struct {
	offset int64
	data   []byte
	mtime  uint64
}

// FileWriteBuffer coalesces adjacent writes without caching any unwritten bytes.
// Adapters must keep an inode reference while data is pending, publish before
// append/truncate/metadata mutations, and call FlushAll before
// shutdown. Flush only waits for WriteAt's acceptance; explicit Sync remains the
// adapter's responsibility. Failed publication retains its exact bytes for retry.
// All methods are concurrency safe; adapters serialize Flush plus a dependent
// operation to prevent a concurrent Write from slipping between them.
type FileWriteBuffer struct {
	// Detect publication across a path lookup, whose inode is initially unknown.
	published        atomic.Uint64
	mu               sync.Mutex
	write            func(context.Context, ObjectID, []byte, int64) (int, error)
	pending          map[ObjectID]*fileBufferedRange
	queued           map[ObjectID][]*fileBufferedRange
	inflight         map[ObjectID]*fileBufferedRange
	background       context.Context
	timer            *time.Timer
	timerDue         time.Time
	timerGeneration  uint64
	workers          int
	scheduled        map[ObjectID]bool
	retry            map[ObjectID]time.Time
	backgroundErrors map[ObjectID]error
	overflowError    error
	releases         map[ObjectID]map[RequestID]func(context.Context) error
	busy             map[ObjectID]chan struct{}
	bytes            int
	releaseSlots     chan struct{}
	changed          chan struct{}
}

func NewFileWriteBuffer(write func(context.Context, ObjectID, []byte, int64) (int, error)) *FileWriteBuffer {
	return &FileWriteBuffer{
		write:            write,
		pending:          make(map[ObjectID]*fileBufferedRange),
		queued:           make(map[ObjectID][]*fileBufferedRange),
		inflight:         make(map[ObjectID]*fileBufferedRange),
		busy:             make(map[ObjectID]chan struct{}),
		scheduled:        make(map[ObjectID]bool),
		retry:            make(map[ObjectID]time.Time),
		backgroundErrors: make(map[ObjectID]error),
		releaseSlots:     make(chan struct{}, fileReleaseBufferLimit),
		changed:          make(chan struct{}),
	}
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
	if b.pending[id] == nil && b.inflight[id] == nil && len(b.queued[id]) == 0 && len(b.releases[id]) == 0 {
		delete(b.retry, id)
		return nil
	}
	done := make(chan struct{})
	b.busy[id] = done
	defer func() { delete(b.busy, id); close(done) }()

	// Detach each immutable publication snapshot. Writers may stage another
	// range while its ACK is outstanding, with both ranges charged to the bound.
	for b.inflight[id] != nil || b.pending[id] != nil || len(b.queued[id]) != 0 {
		r := b.inflight[id]
		if r == nil {
			if q := b.queued[id]; len(q) != 0 {
				r = q[0]
				q[0] = nil
				if len(q) == 1 {
					delete(b.queued, id)
				} else {
					b.queued[id] = q[1:]
				}
			} else {
				r = b.pending[id]
				delete(b.pending, id)
			}
			b.inflight[id] = r
		}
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
		delete(b.inflight, id)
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
			<-b.releaseSlots
			b.signalChangedLocked()
			break
		}
	}
	delete(b.releases, id)
	delete(b.retry, id)
	return nil
}

// DeferRelease takes ownership of a final-handle release. Native close
// callbacks are one-shot; retaining only the callback's handle would lose the
// ability to unpin after publication recovers. Callbacks must not reenter b.
// Their inode reference remains held until its bytes have published and the
// callback succeeds, including when no payload remains after an UNPIN error.
func (b *FileWriteBuffer) DeferRelease(id ObjectID, token RequestID, release func(context.Context) error) {
	// Native close can apply backpressure only when its bounded reference
	// backlog is full. A slot remains charged through failed publication/UNPIN.
	b.mu.Lock()
	if b.releases[id][token] != nil {
		b.mu.Unlock()
		return
	}
	b.mu.Unlock()
	b.reserveReleaseSlot()
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.releases[id][token] != nil {
		<-b.releaseSlots
		b.signalChangedLocked()
		return
	}
	if b.releases == nil {
		b.releases = make(map[ObjectID]map[RequestID]func(context.Context) error)
	}
	if b.releases[id] == nil {
		b.releases[id] = make(map[RequestID]func(context.Context) error)
	}
	b.releases[id][token] = release
	b.signalChangedLocked()
	b.scheduleLocked(0)
}

func (b *FileWriteBuffer) reserveReleaseSlot() {
	for {
		select {
		case b.releaseSlots <- struct{}{}:
			return
		default:
		}
		// Shutdown may already have canceled every background RPC while unmount
		// waits for this close callback. Under reference pressure this callback
		// itself drains with a fresh context, before waiting for unmount completion.
		b.mu.Lock()
		var victim ObjectID
		found := false
		for candidate := range b.releases {
			victim = candidate
			found = true
			break
		}
		changed := b.changed
		var err error
		if found {
			live, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			err = b.flush(live, victim)
			cancel()
			if err != nil {
				b.rememberErrorLocked(victim, err)
			}
		}
		b.mu.Unlock()
		if !found {
			<-changed
		} else if err != nil {
			time.Sleep(100 * time.Millisecond)
		}
	}
}

func (b *FileWriteBuffer) flushAll(ctx context.Context) error {
	ids := make(map[ObjectID]struct{}, len(b.pending)+len(b.inflight)+len(b.releases))
	for id := range b.pending {
		ids[id] = struct{}{}
	}
	for id := range b.queued {
		ids[id] = struct{}{}
	}
	for id := range b.inflight {
		ids[id] = struct{}{}
	}
	for id := range b.releases {
		ids[id] = struct{}{}
	}
	var result error
	for id := range ids {
		result = errors.Join(result, b.flush(ctx, id))
		if ctx.Err() != nil {
			break
		}
	}
	return result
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
			b.queued[id] = append(b.queued[id], r)
			delete(b.pending, id)
			r = nil
		}
		if b.bytes == fileWriteBufferLimit {
			// Prefer this inode. Otherwise reclaim just one available window.
			// If all bytes are in flight, wait for capacity, never flush all.
			victim := b.pressureVictimLocked(id)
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
	b.scheduleLocked(10 * time.Millisecond)
	return total, nil
}

func (b *FileWriteBuffer) pressureVictimLocked(preferred ObjectID) ObjectID {
	if b.busy[preferred] == nil && (b.pending[preferred] != nil || b.inflight[preferred] != nil || len(b.queued[preferred]) != 0) {
		return preferred
	}
	for id := range b.pending {
		if b.busy[id] == nil {
			return id
		}
	}
	for id := range b.queued {
		if b.busy[id] == nil {
			return id
		}
	}
	for id := range b.inflight {
		if b.busy[id] == nil {
			return id
		}
	}
	// All charged data is in flight. One completion makes capacity available.
	for id := range b.busy {
		return id
	}
	return preferred
}

func (b *FileWriteBuffer) Flush(ctx context.Context, id ObjectID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	prior := errors.Join(b.backgroundErrors[id], b.overflowError)
	b.overflowError = nil
	delete(b.backgroundErrors, id)
	err := b.flush(ctx, id)
	prior = errors.Join(prior, b.backgroundErrors[id])
	delete(b.backgroundErrors, id)
	return errors.Join(prior, err)
}

func (b *FileWriteBuffer) FlushAll(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	prior := b.overflowError
	b.overflowError = nil
	for id, err := range b.backgroundErrors {
		prior = errors.Join(prior, err)
		delete(b.backgroundErrors, id)
	}
	err := b.flushAll(ctx)
	prior = errors.Join(prior, b.overflowError)
	b.overflowError = nil
	for id, e := range b.backgroundErrors {
		prior = errors.Join(prior, e)
		delete(b.backgroundErrors, id)
	}
	return errors.Join(prior, err)
}

// Pending returns only locally written range metadata. Overlay its end over a
// fresh remote size with max; remote bytes outside the range are never cached.
func (b *FileWriteBuffer) Pending(id ObjectID) (end uint64, mtimeNS uint64, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ranges := append([]*fileBufferedRange{b.inflight[id]}, b.queued[id]...)
	ranges = append(ranges, b.pending[id])
	for _, r := range ranges {
		if r != nil {
			end = max(end, uint64(r.offset)+uint64(len(r.data)))
			mtimeNS = max(mtimeNS, r.mtime)
			ok = true
		}
	}
	return
}

// StartBackground enables bounded asynchronous publication. The context owns
// background RPCs; after cancellation, FlushAll with a live context can drain
// the retained data and deferred inode references during shutdown.
func (b *FileWriteBuffer) StartBackground(ctx context.Context) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.background = ctx
	b.scheduleLocked(10 * time.Millisecond)
}

// StopBackground prevents new background RPCs. Already running operations use
// the context supplied to StartBackground and remain owned by the buffer.
func (b *FileWriteBuffer) StopBackground() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.background = nil
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
	b.timerGeneration++
}

// TakeError reports a background failure once without forcing publication.
// A successful retry never clears a failure before a caller observes it.
func (b *FileWriteBuffer) TakeError(id ObjectID) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	err := errors.Join(b.backgroundErrors[id], b.overflowError)
	b.overflowError = nil
	delete(b.backgroundErrors, id)
	return err
}

func (b *FileWriteBuffer) scheduleLocked(delay time.Duration) {
	if b.background == nil || b.background.Err() != nil {
		return
	}
	due := time.Now().Add(delay)
	if b.timer != nil {
		if !due.Before(b.timerDue) {
			return
		}
		b.timer.Stop()
	}
	b.timerGeneration++
	generation := b.timerGeneration
	b.timerDue = due
	b.timer = time.AfterFunc(delay, func() { b.dispatch(generation) })
}

func (b *FileWriteBuffer) dispatch(generation uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if generation != b.timerGeneration {
		return
	}
	b.timer = nil
	if b.background == nil || b.background.Err() != nil {
		return
	}
	ids := make(map[ObjectID]struct{}, len(b.pending)+len(b.inflight)+len(b.releases))
	for id := range b.pending {
		ids[id] = struct{}{}
	}
	for id := range b.queued {
		ids[id] = struct{}{}
	}
	for id := range b.inflight {
		ids[id] = struct{}{}
	}
	for id := range b.releases {
		ids[id] = struct{}{}
	}
	var retryDelay time.Duration
	for id := range ids {
		if b.workers == 4 {
			break
		}
		if b.busy[id] != nil || b.scheduled[id] {
			continue
		}
		if delay := time.Until(b.retry[id]); delay > 0 {
			if retryDelay == 0 || delay < retryDelay {
				retryDelay = delay
			}
			continue
		}
		// Reserve before unlocking so no second dispatcher queues this inode.
		b.workers++
		b.scheduled[id] = true
		ctx := b.background
		go func(id ObjectID) {
			b.mu.Lock()
			err := b.flush(ctx, id)
			if err != nil && !(ctx.Err() != nil && errors.Is(err, ctx.Err())) {
				b.rememberErrorLocked(id, err)
				b.retry[id] = time.Now().Add(100 * time.Millisecond)
			} else {
				delete(b.retry, id)
			}
			delete(b.scheduled, id)
			b.workers--
			b.scheduleLocked(0)
			b.mu.Unlock()
		}(id)

	}
	if retryDelay > 0 {
		b.scheduleLocked(retryDelay)
	}
}

// ReadLocal copies a read only when every requested byte was locally written.
// It never invents remote bytes, holes, or EOF when an owner is unavailable.
// Newer queued writes overlay older in-flight snapshots.
func (b *FileWriteBuffer) ReadLocal(id ObjectID, dst []byte, offset int64) bool {
	if offset < 0 || int64(len(dst)) > math.MaxInt64-offset {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.inflight[id] == nil && b.pending[id] == nil && len(b.queued[id]) == 0 {
		return len(dst) == 0
	}
	covered := make([]bool, len(dst))
	ranges := append([]*fileBufferedRange{b.inflight[id]}, b.queued[id]...)
	ranges = append(ranges, b.pending[id])
	for _, r := range ranges {
		if r == nil {
			continue
		}
		start := max(offset, r.offset)
		end := min(offset+int64(len(dst)), r.offset+int64(len(r.data)))
		if start >= end {
			continue
		}
		copy(dst[start-offset:end-offset], r.data[start-r.offset:end-r.offset])
		for i := start - offset; i < end-offset; i++ {
			covered[i] = true
		}
	}
	for _, ok := range covered {
		if !ok {
			return false
		}
	}
	return true
}

// PublicationGeneration changes after successful byte publication. Path lookups
// can use it to detect that buffered EOF metadata disappeared during a remote
// lookup, then resample the known inode with Pending taken before Stat.
func (b *FileWriteBuffer) PublicationGeneration() uint64 { return b.published.Load() }

func (b *FileWriteBuffer) signalChangedLocked() {
	close(b.changed)
	b.changed = make(chan struct{})
}

func (b *FileWriteBuffer) rememberErrorLocked(id ObjectID, err error) {
	if b.backgroundErrors[id] != nil {
		return
	}
	// Closed files may survive solely through an unobserved error. Bound that
	// metadata too; excess failures remain reportable through a shared error.
	if len(b.backgroundErrors) < fileReleaseBufferLimit {
		b.backgroundErrors[id] = err
	} else if b.overflowError == nil {
		b.overflowError = err
	}
}
