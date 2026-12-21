// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"time"
)

type rangePressure struct {
	bucket    volume.ID
	object    volume.ObjectID
	needed    uint64
	failed    volume.ID
	requested time.Time
	checked   time.Time
}

// Volatile scheduling hints are bounded; neither an admission promise nor an
// ownership decision is made here. A retry recreates a dropped hint. All actual
// movement still uses the normal durable source/target handoff barriers.
func (r *rangeManager) requestSpace(bucket volume.ID, object volume.ObjectID, needed uint64, failed ...volume.ID) bool {
	b, err := r.server.Bucket(bucket)
	if err != nil {
		return false
	}
	d := b.Describe()
	if d.Policy.StorageStrategy == "ram" {
		return false
	}
	hint := rangePressure{bucket: bucket, object: object, needed: needed, requested: time.Now()}
	if len(failed) > 0 {
		hint.failed = failed[0]
	}
	r.mu.Lock()
	// A foreground retry must not repeatedly scan the bucket while the same
	// durable handoff is already progressing. This is only a wait hint; it
	// neither grants capacity nor acknowledges the original mutation.
	for _, tx := range r.txns {
		if tx.plan.Source == r.node && tx.plan.Before.Bucket == client.ID(bucket) && r.active(tx) && tx.plan.contains(object) {
			r.mu.Unlock()
			return true
		}
	}
	for _, prior := range r.pressures {
		if prior.bucket == bucket && prior.object == object {
			if hint.failed == prior.failed && needed <= prior.needed && time.Since(prior.checked) < 750*time.Millisecond {
				r.mu.Unlock()
				return true
			}
			hint.requested = prior.requested
			hint.needed = max(needed, prior.needed)
			break
		}
	}
	r.mu.Unlock()
	hint.checked = time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, prior := range r.pressures {
		if prior.bucket == bucket && prior.object == object {
			r.pressures[i] = hint
			r.requestRebuild()
			return true
		}
	}
	if len(r.pressures) >= 128 {
		r.pressures = r.pressures[1:]
	}
	r.pressures = append(r.pressures, hint)
	r.requestRebuild()
	return true
}

// Set the latch before signalling. A reason arriving during a round belongs
// to the next round, even when several notifications coalesce.
func (r *rangeManager) requestRebuild() {
	if r == nil {
		return
	}
	r.needRebuild.Store(true)
	r.signalRebuild()
}

func (r *rangeManager) signalRebuild() {
	select {
	case r.rebuildWake <- struct{}{}:
	default:
	}
}
