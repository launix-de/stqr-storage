// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"container/list"
	"context"
	"sync"
	"time"

	"github.com/launix-de/stqr-storage/volume"
)

// Limit local snapshot work, never peer requests. Unrelated volumes progress
// independently. Entries only live while a transfer is active or queued.
type transferLimits struct {
	mu      sync.Mutex
	volumes map[*volume.Volume]*transferQueue
}

type transferQueue struct {
	active  int
	waiting list.List
}

// One lane always remains for recovery. Reduce parallelism as foreground
// requests accumulate or unreserved physical headroom falls below 20% / 10%.
// A busy volume is reason to be conservative, never evidence of free space.
func transferLanes(users int64, stats volume.Stats, err error) int {
	if err != nil || stats.CapacityPhysical == 0 || stats.AdmissionFreePhysical <= stats.CapacityPhysical/10 || users >= 4 {
		return 1
	}
	if users > 0 || stats.AdmissionFreePhysical <= stats.CapacityPhysical/5 {
		return 2
	}
	return 4
}

func (q *transferQueue) wakeHead() {
	if head := q.waiting.Front(); head != nil {
		select {
		case head.Value.(chan struct{}) <- struct{}{}:
		default:
		}
	}
}

// Admit in FIFO order. Only an explicit foreground dependency can bypass
// the queue. Never revoke a running operation when demand changes.
func (s *Server) beginTransferIO(ctx context.Context, v *volume.Volume) (func(), error) {
	// Yield at each bounded source read, including the first lane. A
	// reservation on a different disk must never delay this one.
	hdd := v.Identity().Class == volume.HDD
	if hdd && v.HasPendingPayload() {
		if err := waitWhileBusy(ctx, v.HasPendingPayload); err != nil {
			return nil, err
		}
	}
	limits := &s.ioPriority.transfers
	execution, _ := ctx.Value(rangeExecutionKey{}).(*rangeExecution)
	var waiter *list.Element
	var wake chan struct{}
	var tick *time.Ticker
	// The uncontended first lane never needs a capacity sample. Read volume
	// counters outside the queue lock only when deciding on extra lanes.
	lanes := 1
	sampled := false
	for {
		if hdd && v.HasPendingPayload() {
			lanes = 1
		} else if sampled {
			stats, _, err := v.TryCapacityStats()
			lanes = transferLanes(s.ioPriority.users.Load(), stats, err)
		}
		limits.mu.Lock()
		q := limits.volumes[v]
		if q == nil {
			if limits.volumes == nil {
				limits.volumes = make(map[*volume.Volume]*transferQueue)
			}
			q = &transferQueue{}
			limits.volumes[v] = q
		}
		if err := ctx.Err(); err != nil {
			if waiter != nil {
				q.waiting.Remove(waiter)
			}
			limits.unlockAndNotify(v, q)
			return nil, err
		}
		urgent := execution != nil && execution.urgent.Load() != 0
		if (q.waiting.Front() == waiter && q.active < lanes) || urgent {
			if waiter != nil {
				q.waiting.Remove(waiter)
			}
			s.ioPriority.rebuilds.Add(1)
			if urgent {
				// Dependencies do not consume the last background lane.
				limits.unlockAndNotify(v, q)
				return func() { s.ioPriority.rebuilds.Add(-1) }, nil
			}
			q.active++
			limits.unlockAndNotify(v, q)
			return func() {
				limits.mu.Lock()
				q.active--
				s.ioPriority.rebuilds.Add(-1)
				limits.unlockAndNotify(v, q)
			}, nil
		}
		if waiter == nil {
			wake = make(chan struct{}, 1)
			waiter = q.waiting.PushBack(wake)
			// Detect newly lent priority and load relief even during a long I/O.
			tick = time.NewTicker(5 * time.Millisecond)
			defer tick.Stop()
		}
		limits.mu.Unlock()
		if !sampled {
			sampled = true
			continue
		}
		select {
		case <-ctx.Done():
		case <-wake:
		case <-tick.C:
		}
	}
}

// Called with mu held. Signal only the next waiter, avoiding a herd.
func (l *transferLimits) unlockAndNotify(v *volume.Volume, q *transferQueue) {
	if q.active == 0 && q.waiting.Len() == 0 {
		delete(l.volumes, v)
	} else {
		q.wakeHead()
	}
	l.mu.Unlock()
}
