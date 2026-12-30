// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"runtime"
	"sync"
)

// A decode lease owns uncached descriptor arrays until their consumer finishes.
// Decoder preflight alone is insufficient: a returned descriptor may still be
// live after its temporary input buffer is gone. Cache retention is separately
// bounded by its prepaid envelope; PinRead charges its detached retained copy.
type metadataLease struct {
	pool    *memorybudget.Pool
	credits []*memorybudget.Credit
}

func (v *Volume) newMetadataLease() *metadataLease {
	return &metadataLease{pool: v.memoryBudget.Load()}
}
func (s *metadataLease) reserve(n uint64) error {
	if s == nil || s.pool == nil {
		return nil
	}
	c, ok := s.pool.TryReserve(nil, n)
	if !ok {
		return ErrWritebackPressure
	}
	s.credits = append(s.credits, c)
	return nil
}
func (s *metadataLease) close() {
	if s == nil {
		return
	}
	for _, c := range s.credits {
		c.Release()
	}
	s.credits = nil
}

// Literal resolver views intentionally copy no Volume mutex or mutable builder.
// The caller owns the published-root reference (or enclosing metadata phase).
func metadataResolver(base *Volume, scope *metadataLease) *Volume {
	return initResolver(new(Volume), base, scope)
}
func initResolver(view, base *Volume, scope *metadataLease) *Volume {
	*view = Volume{checkedIndex: base.checkedIndex, dev: base.dev, sb: base.sb, limit: base.limit, cache: base.cache, nodes: base.nodes, state: base.state, closed: base.closed, closing: base.closing, failed: base.failed, mappingMaintenance: base.mappingMaintenance, pinnedLayers: base.pinnedLayers, immutableMetadata: base.immutableMetadata, canonicalMetadataGeneration: base.canonicalMetadataGeneration, metadataLease: scope, overlay: base.overlay, deferred: base.deferred, stageStore: base.stageStore, fence: base.fence, checkpointing: base.checkpointing}
	view.memoryBudget.Store(base.memoryBudget.Load())
	view.keyMembership.Store(base.keyMembership.Load())
	return view
}

// Caller owns v.mu exclusively. Suspended fences detach this field before
// unlocking, so another writer can own an independent decode lease.
func (v *Volume) scopedMetadata() func() {
	if v.metadataLease != nil {
		return func() {}
	}
	scope := v.newMetadataLease()
	v.metadataLease = scope
	return func() { v.metadataLease = nil; scope.close() }
}

// Each view has exactly one owner: a synchronous callback or a read pin.
// Erase all references before reuse, including previous roots and guards.
var readResolvers = sync.Pool{New: func() any { return new(Volume) }}

func releaseResolver(view *Volume) {
	*view = Volume{}
	readResolvers.Put(view)
}

func withReadResolver[T any](h *Handle, run func(*Volume) (T, error)) (T, error) {
	var zero T
	defer runtime.KeepAlive(h)
	if h == nil || h.lease == nil {
		return zero, ErrClosed
	}
	lease := h.lease
	lease.mu.Lock()
	defer lease.mu.Unlock()
	if lease.closed {
		return zero, ErrClosed
	}
	v := lease.v
	state, err := v.acquirePublishedRead()
	if err != nil {
		return zero, err
	}
	defer state.release()
	scope := v.newMetadataLease()
	defer scope.close()
	view := initResolver(readResolvers.Get().(*Volume), &state.view, scope)
	defer releaseResolver(view)
	// A newer membership filter may omit keys that still exist in this
	// root. Only use a warmed hint if the root is still current.
	hint := v.keyMembership.Load()
	if v.publishedRead.Load() == state {
		view.keyMembership.Store(hint)
	}
	if err = view.check(false); err != nil {
		return zero, err
	}
	if view.mappingMaintenance != 0 || view.sb.Moving {
		return zero, ErrBusy
	}
	return run(view)
}
