// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"sync/atomic"
)

// A worker and a foreground helper share the same execution. Helpers raise
// its priority while waiting; they never start a second snapshot transfer.
// Entries live only while callers hold a reference, including gate waiters.
type rangeExecution struct {
	gate   chan struct{}
	done   chan struct{}
	urgent atomic.Int64
	refs   int // protected by executionsMu
}
type rangeExecutionKey struct{}

func (r *rangeManager) executeMove(ctx context.Context, p rangePlan, foreground bool) error {
	id := p.id()
	runtime := &r.pgRuntime
	runtime.executionsMu.Lock()
	if runtime.executions == nil {
		runtime.executions = make(map[[32]byte]*rangeExecution)
	}
	e := runtime.executions[id]
	if e == nil {
		e = &rangeExecution{gate: make(chan struct{}, 1), done: make(chan struct{})}
		runtime.executions[id] = e
	}
	e.refs++
	if foreground {
		e.urgent.Add(1)
	}
	runtime.executionsMu.Unlock()
	defer func() {
		runtime.executionsMu.Lock()
		if foreground {
			e.urgent.Add(-1)
		}
		e.refs--
		if e.refs == 0 {
			delete(runtime.executions, id)
			close(e.done)
		}
		runtime.executionsMu.Unlock()
	}()
	select {
	case e.gate <- struct{}{}:
		defer func() { <-e.gate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// The previous holder may have completed or cancelled the durable handoff.
	// Inspect it after acquiring the gate, not before waiting for the worker.
	r.mu.Lock()
	t := r.txns[id]
	finished := t != nil && t.sourceDone.RecordSequence != 0
	aborted := t != nil && t.aborted
	retired := t != nil && t.forceRetired
	r.mu.Unlock()
	if retired {
		return errControlConflict
	}
	if aborted {
		// The range stays aborted. Retry only its durable PG cancellation handshake:
		// a lost completion reply must not leave the generation blocking shutdown.
		if err := r.abortPG(ctx, p); err != nil {
			return err
		}
		return errControlConflict
	}
	if finished {
		return r.finishPG(ctx, p)
	}
	return r.moveSerial(context.WithValue(ctx, rangeExecutionKey{}, e), p)
}
