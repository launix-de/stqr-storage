// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"fmt"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"sync"
	"sync/atomic"
	"unsafe"
)

// A reader epoch protects canonical metadata only while resolving a descriptor.
// Once the exact payload pin is registered, its independently retained immutable
// roots protect the much longer payload-consumer lifetime.
type readFailure struct{ err error }
type publishedRead struct {
	refs   atomic.Int64
	done   chan struct{}
	owner  *readEpochs
	epoch  uint64
	view   Volume
	credit *memorybudget.Credit
}
type readEpochs struct {
	mu   sync.Mutex
	next uint64
	live map[uint64]*publishedRead
}

func (p *publishedRead) tryAcquire() bool {
	for n := p.refs.Load(); n > 0; n = p.refs.Load() {
		if p.refs.CompareAndSwap(n, n+1) {
			return true
		}
	}
	return false
}
func (p *publishedRead) release() {
	if p == nil || p.refs.Add(-1) != 0 {
		return
	}
	for _, root := range p.view.pinnedLayers {
		pageRelease(root)
	}
	p.view.pinnedLayers = nil
	if p.owner != nil {
		p.owner.mu.Lock()
		delete(p.owner.live, p.epoch)
		p.owner.mu.Unlock()
	}
	if p.credit != nil {
		p.credit.Release()
		p.credit = nil
	}
	close(p.done)
}
func (v *Volume) newPublishedRead() (*publishedRead, error) {
	credit, err := v.reserveControl(uint64(unsafe.Sizeof(publishedRead{})) + 256)
	if err != nil {
		return nil, err
	}
	p := &publishedRead{done: make(chan struct{}), credit: credit}
	p.refs.Store(1)
	return p, nil
}

// Caller owns v.mu. All allocation/budget checks precede mutation publication.
func (v *Volume) publishRead(p *publishedRead) {
	if v.closing || v.closed {
		v.readFailure.Store(&readFailure{ErrClosed})
	} else if v.failed != nil {
		v.readFailure.Store(&readFailure{fmt.Errorf("%w: %w", ErrRecovery, v.failed)})
	}
	if p == nil {
		panic("volume: missing preflight read publication")
	}
	p.view.closed = v.closed
	p.view.closing = v.closing
	p.view.failed = v.failed
	p.view.state = v.state
	p.view.mappingMaintenance = v.mappingMaintenance
	p.view.dev = v.dev
	p.view.sb = v.sb
	p.view.limit = v.limit
	p.view.cache = v.cache
	p.view.nodes = v.nodes
	p.view.immutableMetadata = true
	p.view.checkedIndex = v.checkedIndex
	p.view.canonicalMetadataGeneration = v.durableGeneration
	p.view.memoryBudget.Store(v.memoryBudget.Load())
	p.view.keyMembership.Store(v.keyMembership.Load())
	if v.stageStore != nil {
		p.view.pinnedLayers = append(p.view.pinnedLayers, pageRetain(v.stageStore.root))
	}
	if v.deferred != nil {
		p.view.pinnedLayers = append(p.view.pinnedLayers, pageRetain(v.deferred.store.root))
	}
	if v.fence != nil {
		p.view.pinnedLayers = append(p.view.pinnedLayers, pageRetain(v.fence.root))
	}
	epochs := &v.lookupEpochs
	epochs.mu.Lock()
	epochs.next++
	p.epoch = epochs.next
	p.owner = epochs
	if epochs.live == nil {
		epochs.live = make(map[uint64]*publishedRead)
	}
	epochs.live[p.epoch] = p
	epochs.mu.Unlock()
	old := v.publishedRead.Swap(p)
	old.release()
}
func (v *Volume) acquirePublishedRead() (*publishedRead, error) {
	for {
		if failure := v.readFailure.Load(); failure != nil {
			return nil, failure.err
		}
		p := v.publishedRead.Load()
		if p == nil {
			if failure := v.readFailure.Load(); failure != nil {
				return nil, failure.err
			}
			return nil, ErrBusy
		}
		if p.tryAcquire() {
			return p, nil
		}
	}
}
func (v *Volume) retirePublishedRead() { p := v.publishedRead.Swap(nil); p.release() }
func (e *readEpochs) before(cut uint64) []<-chan struct{} {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []<-chan struct{}
	for epoch, state := range e.live {
		if epoch < cut {
			out = append(out, state.done)
		}
	}
	return out
}
func (v *Volume) waitLookupEpochsLocked() {
	done := v.lookupEpochs.before(^uint64(0))
	v.mu.Unlock()
	for _, ch := range done {
		<-ch
	}
	v.mu.Lock()
}

func (p *readPins) setRanges(token uint64, ranges []allocation) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.active[token] = ranges
}
