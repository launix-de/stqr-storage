// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"context"
	"errors"
)

const accountingWarmPage = 256

var errAccountingWarmPage = errors.New("accounting bootstrap page complete")

type accountingWarmProgress struct {
	epoch           uint64
	sb              Superblock
	scan            *Volume
	all, owned      map[ID]bucketAllocation
	ranges          *accountingRangeIndex
	proofs          map[ID]bucketOwnershipProof
	cursor          indexKey
	hasCursor, done bool
}

// One-time recovery is bounded and resumable. A cancelled call keeps only its
// cursor, O(bucket/range) counters and bounded private caches. Each page releases
// the metadata lock; no partially counted state is made available to admission.
// A changed native header/predicate epoch invalidates the partial proof.
func (v *Volume) warmAccountingPages(ctx context.Context) error {
	if ctx == nil {
		return ErrRange
	}
	v.accountWarm.Lock()
	defer v.accountWarm.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	v.mu.Lock()
	if err := v.check(false); err != nil {
		v.mu.Unlock()
		return err
	}
	if !v.accountManaged.Load() || v.accountReady.Load() {
		v.accountProgress = nil
		v.mu.Unlock()
		return nil
	}
	p := v.accountProgress
	if p == nil || p.epoch != v.accountEpoch || p.sb != v.sb {
		ranges, err := newAccountingRangeBootstrap(v.ownerStamp)
		if err != nil {
			v.mu.Unlock()
			return err
		}
		p = &accountingWarmProgress{epoch: v.accountEpoch, sb: v.sb, all: make(map[ID]bucketAllocation), owned: make(map[ID]bucketAllocation), ranges: ranges, proofs: make(map[ID]bucketOwnershipProof)}
		p.scan = &Volume{sb: v.sb, limit: v.limit, cache: newCache(256, 2<<20), nodes: newNodeCache(256, 2<<20), state: v.state}
		v.accountProgress = p
	}
	v.mu.Unlock()
	for !p.done {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := func() error {
			v.mu.RLock()
			defer v.mu.RUnlock()
			if err := v.check(false); err != nil {
				return err
			}
			if p.epoch != v.accountEpoch || p.sb != v.sb {
				return ErrBusy
			}
			// A physical checkpoint may replace a retained view between pages without
			// changing visible content. Rebind under its lifetime lock and discard only
			// the bounded page/object caches that might reference the old mapping.
			scan := p.scan
			if scan.deferred != v.deferred || scan.fence != v.fence {
				scan.cache = newCache(256, 2<<20)
				scan.nodes = newNodeCache(256, 2<<20)
			}
			scan.dev = &meteredIO{VolumeIO: &accountingContextIO{VolumeIO: v.dev, ctx: ctx}}
			scan.deferred, scan.staging, scan.fence, scan.checkpointing = v.deferred, v.staging, v.fence, v.checkpointing
			totals, aggregate := v.ownerStamp.(OwnershipBucketTotals)
			count := 0
			lower := p.cursor
			err := scan.walkIndexBounds(lower, indexKey{0xff}, func(x indexEntry) error {
				if p.hasCursor && !lessKey(p.cursor, x.Key) {
					return nil
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				record, err := scan.accountRecordAt(x)
				if err != nil {
					return err
				}
				addAllocation(p.all, record.key.Bucket, record.allocation)
				if p.ranges != nil {
					if err = p.ranges.addRecord(record); err != nil {
						return err
					}
				}
				proof, found := p.proofs[record.key.Bucket]
				if !found {
					if aggregate {
						proof.include, proof.known = totals.OwnershipForEntireBucket(record.key.Bucket)
					}
					p.proofs[record.key.Bucket] = proof
				}
				own := proof.include
				if !proof.known {
					own = v.ownerFilter == nil || v.ownerFilter(record.key, record.imported)
				}
				if own {
					addAllocation(p.owned, record.key.Bucket, record.allocation)
				}
				p.cursor, p.hasCursor = x.Key, true
				count++
				if count == accountingWarmPage {
					return errAccountingWarmPage
				}
				return nil
			})
			if errors.Is(err, errAccountingWarmPage) {
				return nil
			}
			if err == nil {
				p.done = true
			}
			return err
		}()
		if err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	v.mu.Lock()
	if err := ctx.Err(); err != nil {
		v.mu.Unlock()
		return err
	}
	if err := v.check(false); err != nil {
		v.mu.Unlock()
		return err
	}
	if p.epoch != v.accountEpoch || p.sb != v.sb {
		v.mu.Unlock()
		return ErrBusy
	}
	// A cold/admin census may introduce many newly known aggregate rows.
	// Reserve their optional witness before publishing readiness, just like a
	// foreground transaction; failed bootstrap must not doom accepted data.
	if err := v.reserveWritebackAccountingBytes(v.writebackAccountingSnapshotBytes(p.all, p.owned, p.ranges)); err != nil {
		v.mu.Unlock()
		return err
	}
	v.accounting, v.owned, v.rangeAccounting = p.all, p.owned, p.ranges
	v.accountReady.Store(true)
	v.accountProgress = nil
	if v.observer != nil {
		v.observer(v.storageSnapshot(v.accounting, v.owned, v.sb))
	}
	v.mu.Unlock()
	// Advisory metadata publication has no physical persistence fence.
	_ = v.SaveAccountingCache()
	return nil
}
