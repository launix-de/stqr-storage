// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"github.com/launix-de/stqr-storage/volume"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// Cooperative priorities at safe I/O boundaries. A running volume transaction
// finishes atomically; lower-priority work must not wait while holding its locks.
type ioPriorities struct {
	users, rebuilds atomic.Int64
	loadMu          sync.Mutex
	queues          map[loadSource]*loadWindow
	transfers       transferLimits
}

func (s *Server) waitForUserIO(ctx context.Context) error {
	// Wait for a quiet foreground interval at each bounded action, but cap
	// the grace period so a continuous workload cannot starve handoff forever.
	// Urgent range dependencies bypass grace; no lock is held while waiting.
	runtime.Gosched()
	e, _ := ctx.Value(rangeExecutionKey{}).(*rangeExecution)
	if s.ioPriority.users.Load() == 0 || e != nil && e.urgent.Load() != 0 {
		return ctx.Err()
	}
	deadline := time.NewTimer(25 * time.Millisecond)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for s.ioPriority.users.Load() > 0 && (e == nil || e.urgent.Load() == 0) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return ctx.Err()
		case <-tick.C:
		}
	}
	return ctx.Err()
}
func (s *Server) cleanupIdle() bool {
	return s.ioPriority.users.Load() == 0 && s.ioPriority.rebuilds.Load() == 0
}

// Count an actual local storage phase. A caller must release this before
// waiting for a peer, so an unavailable PG cannot suppress unrelated cleanup.
func (s *Server) beginRebuildIO(ctx context.Context) (func(), error) {
	if err := s.waitForUserIO(ctx); err != nil {
		return nil, err
	}
	s.ioPriority.rebuilds.Add(1)
	return func() { s.ioPriority.rebuilds.Add(-1) }, nil
}

// Queued foreground metadata work retains priority without holding node
// admission or routing guards while the native lock is unavailable.
func (s *Server) waitUserMetadata(ctx context.Context, v *volume.Volume, bucket volume.ID) (*volume.Handle, error) {
	s.ioPriority.users.Add(1)
	defer s.ioPriority.users.Add(-1)
	start := time.Now()
	h, err := openUsageReadContext(ctx, v)
	s.ioPriority.recordDelay(bucket, loadStorage, time.Since(start))
	return h, err
}

const (
	loadStorage uint8 = 1 << iota
	loadNetwork
)

type loadSource struct {
	bucket volume.ID
	kind   uint8
}

// Only queues with actual contention own a frame. Idle buckets cost no sampling.
func (p *ioPriorities) recordDelay(bucket volume.ID, kind uint8, delay time.Duration) {
	p.loadMu.Lock()
	defer p.loadMu.Unlock()
	if p.queues == nil {
		p.queues = make(map[loadSource]*loadWindow)
	}
	k := loadSource{bucket, kind}
	if p.queues[k] == nil {
		p.queues[k] = &loadWindow{}
	}
	p.queues[k].delay += delay
}
func (s *Server) sampleLoad(now time.Time) {
	p := &s.ioPriority
	p.loadMu.Lock()
	var events []loadSource
	for k, w := range p.queues {
		if w.delay == 0 {
			delete(p.queues, k)
			continue
		}
		delay := w.delay
		w.delay = 0
		// A single socket cannot spend more than a frame writing. Count it
		// as saturated at 90% occupancy with additional replies queued.
		if k.kind == loadNetwork {
			delay += delay / 9
		}
		if w.observeQueueDelay(now, delay) {
			events = append(events, k)
		}
	}
	p.loadMu.Unlock()
	for _, k := range events {
		if b, err := s.Bucket(k.bucket); err == nil {
			s.scopes.requestLoad(b.storageDescription().Policy.PlacementGroup, k.kind)
		}
	}
}
