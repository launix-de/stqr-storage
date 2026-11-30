// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

const (
	peerTransferOpen uint16 = 0x10b1 + iota
	peerTransferInventory
	peerTransferCopy
	peerTransferSync
	peerTransferClose
)

// A worker owns one ordinary Go SDK connection. Its placement map routes directly
// to target owners. The coordinator never proxies payload or Sync traffic. The
// joined lease is not owned by this connection and Close never releases it.
type transferWorker struct {
	mu     sync.RWMutex
	target *client.Client
	source volume.ID
	job    client.ID
	token  client.ID
	closed bool
	cancel context.CancelFunc
	ctx    context.Context
	stop   func() bool
}

func (w *transferWorker) close() error {
	if w.cancel != nil {
		w.cancel()
	} // Cancel outstanding peer work before waiting for its read pins.
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	if w.cancel != nil {
		w.cancel()
	}
	if w.stop != nil {
		w.stop()
	}
	c := w.target
	w.target = nil
	w.token = client.ID{}
	if c != nil {
		return c.Close()
	}
	return nil
}
func (s *Server) transferWorker(id client.ID) (*transferWorker, error) {
	s.transfers.mu.Lock()
	w := s.transfers.workers[id]
	s.transfers.mu.Unlock()
	if w == nil {
		return nil, fail(404, "transfer worker is not running")
	}
	return w, nil
}
func (s *Server) transferPeer(ctx context.Context, m client.Message) ([]byte, error) {
	d := client.Decoder{B: m.Body}
	if m.Opcode == peerTransferOpen {
		if d.U16() != 1 {
			return nil, client.ErrProtocol
		}
		id := d.ID()
		source := volume.ID(d.ID())
		sourceToken := d.ID()
		endpoint, user, password := d.Text(), d.Text(), d.Text()
		target := d.ID()
		format := d.Text()
		targetToken := d.ID()
		if d.Done() != nil || id == (client.ID{}) || source == (volume.ID{}) || source == systemBucket || sourceToken == (client.ID{}) || targetToken == (client.ID{}) {
			return nil, client.ErrProtocol
		}
		b, err := s.Bucket(source)
		if err != nil {
			return nil, err
		}
		if l := s.leaseRecord(b); l != nil && (l.Released || l.Token != sourceToken) {
			return nil, fail(409, "source lease changed")
		}
		openCtx, cancel := context.WithCancel(s.ctx)
		// A local coordinator invokes OPEN directly: cancellation must abort its
		// in-progress destination handshake before deferred worker/lease cleanup
		// can run. After OPEN returns, the joined worker retains server lifetime.
		stopOpen := context.AfterFunc(ctx, cancel)
		defer stopOpen()
		w := &transferWorker{source: source, job: id, token: sourceToken, cancel: cancel, ctx: openCtx}
		s.transfers.mu.Lock()
		if s.transfers.workers == nil {
			s.transfers.workers = map[client.ID]*transferWorker{}
		}
		closed, readErr := s.transferWorkerClosed(id)
		if readErr != nil {
			s.transfers.mu.Unlock()
			cancel()
			return nil, readErr
		}
		if closed {
			s.transfers.mu.Unlock()
			cancel()
			return nil, fail(409, "transfer worker was closed")
		}
		if s.transfers.workers[id] != nil {
			s.transfers.mu.Unlock()
			cancel()
			return nil, fail(409, "transfer worker ID already exists or was closed")
		}
		s.transfers.workers[id] = w
		s.transfers.mu.Unlock()
		c, err := client.DialObjectLease(openCtx, endpoint, user, password, target, format, targetToken)
		if err != nil {
			s.retireTransferWorker(id, w)
			return nil, err
		}
		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			c.Close()
			return nil, context.Canceled
		}
		w.target = c
		w.stop = context.AfterFunc(s.ctx, func() { _ = w.close() })
		w.mu.Unlock()
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			w.close()
			return nil, fail(503, "server is stopping")
		}
		s.workers.Add(1)
		s.mu.Unlock()
		go s.watchTransferWorker(w)
		return nil, nil
	}
	id := d.ID()
	if m.Opcode == peerTransferClose {
		if d.Done() != nil || id == (client.ID{}) {
			return nil, client.ErrProtocol
		}
		s.transfers.mu.Lock()
		if s.transfers.workers == nil {
			s.transfers.workers = map[client.ID]*transferWorker{}
		}
		w := s.transfers.workers[id]
		// A delayed OPEN must not resurrect a job after CLOSE overtook it.
		if w == nil {
			w = &transferWorker{closed: true}
			s.transfers.workers[id] = w
		}
		s.transfers.mu.Unlock()
		return nil, s.retireTransferWorker(id, w)
	}
	w, err := s.transferWorker(id)
	if err != nil {
		return nil, err
	}

	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.ctx != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		stop := context.AfterFunc(w.ctx, cancel)
		defer stop()
		defer cancel()
	}
	if w.closed || w.target == nil {
		return nil, fail(503, "transfer worker is closed or opening")
	}
	if m.Opcode == peerTransferSync {
		if d.Done() != nil {
			return nil, client.ErrProtocol
		}
		return nil, w.target.Sync(ctx)
	}
	if m.Opcode == peerTransferInventory {
		var after *volume.ObjectID
		if d.Bool() {
			var a volume.ObjectID
			copy(a[:], d.Take(32))
			after = &a
		}
		limit := d.U32()
		if d.Done() != nil || limit < 1 || limit > 256 {
			return nil, client.ErrProtocol
		}
		ids, more, err := s.transferLocalInventory(ctx, w.source, after, int(limit))
		if err != nil {
			return nil, err
		}
		e := client.Encoder{}
		e.Bool(more)
		e.V(uint64(len(ids)))
		for _, id := range ids {
			e.B = append(e.B, id[:]...)
		}
		return e.B, nil
	}
	if m.Opcode != peerTransferCopy {
		return nil, client.ErrProtocol
	}
	var object volume.ObjectID
	copy(object[:], d.Take(32))
	if d.Done() != nil || object == volume.ObjectID(client.ObjectReferenceRootID()) {
		return nil, client.ErrProtocol
	}
	snapshot, err := s.cowLogicalSnapshot(ctx, w.source, object, false)
	if err != nil {
		return nil, err
	}
	defer snapshot.close()
	if snapshot == nil || snapshot.Info.Deleted {
		return nil, fail(409, "source object disappeared during transfer")
	}
	if !s.cowLocal(snapshot.node) {
		return nil, fail(503, "source object owner changed during transfer")
	}
	n := snapshot.Info.Length
	// Common format objects fit in one 1 MiB buffer and one PUT. Native storage
	// still has no size ceiling: use the existing SDK upload path for exceptions,
	// rather than introduce a new streaming transfer protocol or an arbitrary cap.
	// A lost peer reply must not turn a repeated COPY into another logical
	// mutation. The destination request ID binds this job and native object ID.
	requestDigest := sha256.Sum256(append(append([]byte("STQR transfer PUT v1"), id[:]...), object[:]...))
	var requestID client.ID
	copy(requestID[:], requestDigest[:16])
	opt := client.PutOptions{RequestID: requestID, Accepted: true, Absent: true}
	if n <= 1<<20 {
		data := make([]byte, int(n))
		if n > 0 {
			_, err = io.ReadFull(io.NewSectionReader(snapshot.Data, 0, int64(n)), data)
		}
		if err == nil {
			_, err = w.target.Put(ctx, client.ObjectID(object), data, opt)
		}
	} else if n > math.MaxInt64 {
		return nil, volume.ErrRange
	} else {
		_, err = w.target.PutFrom(ctx, client.ObjectID(object), io.NewSectionReader(snapshot.Data, 0, int64(n)), n, opt)
	}
	if err != nil {
		var status *client.StatusError
		if !errors.As(err, &status) || status.Status != 412 {
			return nil, err
		}
		// Plain PUT receipts need not be retained indefinitely. Under this
		// exclusive empty-target lease, a repeated create-only COPY can be
		// confirmed by exact content, never by existence/length alone.
		expected, actual := sha256.New(), sha256.New()
		if _, e := io.Copy(expected, io.NewSectionReader(snapshot.Data, 0, int64(n))); e != nil {
			return nil, e
		}
		info, e := w.target.GetTo(ctx, client.ObjectID(object), actual)
		if e != nil {
			return nil, e
		}
		if info.Length != n || !bytes.Equal(expected.Sum(nil), actual.Sum(nil)) {
			return nil, err
		}
	}
	e := client.Encoder{}
	e.U64(n)
	return e.B, nil
}

// Per-page memory is O(volumes * COW buckets * page), independent of object
// count. A byte-aligned B-tree seek starts every page at the supplied OID. Empty
// objects and tombstones are candidates too: logical resolution decides whether
// a candidate is inherited, shadowed or deleted. Never scan raw payload here.
func (s *Server) transferLocalInventory(ctx context.Context, bucket volume.ID, after *volume.ObjectID, limit int) ([]volume.ObjectID, bool, error) {
	topology, err := s.cowTopology()
	if err != nil {
		return nil, false, err
	}
	type source struct {
		bucket volume.ID
		volume *volume.Volume
	}
	var sources []source
	for _, id := range topology.graph.component(bucket) {
		b, e := s.Bucket(id)
		if e != nil {
			return nil, false, e
		}
		for _, v := range b.localVolumes() {
			sources = append(sources, source{id, v})
		}
	}
	type result struct {
		ids  []volume.ObjectID
		more bool
		err  error
	}
	results := make(chan result, len(sources))
	var wg sync.WaitGroup
	for _, src := range sources {
		wg.Add(1)
		go func(src source) {
			defer wg.Done()
			if err := ctx.Err(); err != nil {
				results <- result{err: err}
				return
			}
			h, err := src.volume.Open(false)
			if err != nil {
				results <- result{err: err}
				return
			}
			records, err := h.ScanBucketObjects(src.bucket, after, limit+1)
			closeErr := h.Close()
			if err != nil || closeErr != nil {
				results <- result{err: errors.Join(err, closeErr)}
				return
			}
			more := len(records) > limit
			if more {
				records = records[:limit]
			}
			ids := make([]volume.ObjectID, 0, len(records))
			for _, r := range records {
				ids = append(ids, r.Key.Object)
			}
			results <- result{ids, more, nil}
		}(src)
	}
	wg.Wait()
	close(results)
	seen := map[volume.ObjectID]bool{}
	more := false
	var scanErr error
	for r := range results {
		scanErr = errors.Join(scanErr, r.err)
		more = more || r.more
		for _, id := range r.ids {
			seen[id] = true
		}
	}
	if scanErr != nil {
		return nil, false, scanErr
	}
	ids := make([]volume.ObjectID, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return string(ids[i][:]) < string(ids[j][:]) })
	if len(ids) > limit {
		ids = ids[:limit]
		more = true
	}
	return ids, more, nil
}

// A coordinator crash closes its owner session. Existing lease recovery then
// revokes joined sessions. Probe only the cached authorization with PING so
// orphan workers release credentials even when no more COPY messages arrive.
// Failure aborts this administrative job; it never declares a node/data lost.
func (s *Server) watchTransferWorker(w *transferWorker) {
	defer s.workers.Done()
	// OPEN may finish concurrently with request cancellation. Every watcher
	// exit must release its connection and retain the late-OPEN fence, even
	// when cancellation wins before the first periodic authorization probe.
	defer func() { _ = s.retireTransferWorker(w.job, w) }()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-ticker.C:
		}
		ctx, cancel := context.WithTimeout(w.ctx, 3*time.Second)
		w.mu.RLock()
		c := w.target
		var err error
		if c == nil {
			err = client.ErrClosed
		} else {
			err = c.CheckObjectLease(ctx)
		}
		w.mu.RUnlock()
		cancel()
		if err != nil {
			return
		}
	}
}
