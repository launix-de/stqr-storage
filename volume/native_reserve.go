// SPDX-License-Identifier: GPL-3.0-only
package volume

import "sync"

// Native address ownership and quota ownership are separate: addresses prevent
// overlap; this small pending book prevents two unpublished uploads spending
// the same common or bucket-guaranteed capacity. It never waits on storage.
type nativeReserveBook struct {
	mu         sync.Mutex
	common     uint64
	guaranteed map[ID]uint64
}
type nativeReserveLease struct {
	book               *nativeReserveBook
	bucket             ID
	common, guaranteed uint64
	once               sync.Once
}

func (b *nativeReserveBook) claim(bucket ID, n, commonAvailable, ownAvailable uint64) (*nativeReserveLease, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	commonAvailable -= min(commonAvailable, b.common)
	ownAvailable -= min(ownAvailable, b.guaranteed[bucket])
	common := min(n, commonAvailable)
	private := n - common
	if private > ownAvailable {
		return nil, ErrFull
	}
	b.common += common
	if b.guaranteed == nil {
		b.guaranteed = make(map[ID]uint64)
	}
	b.guaranteed[bucket] += private
	return &nativeReserveLease{book: b, bucket: bucket, common: common, guaranteed: private}, nil
}
func (l *nativeReserveLease) release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		b := l.book
		b.mu.Lock()
		defer b.mu.Unlock()
		b.common -= l.common
		b.guaranteed[l.bucket] -= l.guaranteed
		if b.guaranteed[l.bucket] == 0 {
			delete(b.guaranteed, l.bucket)
		}
	})
}
func (v *Volume) claimPayloadCapacity(k Key, n uint64, opts Options) (*nativeReserveLease, error) {
	common := v.admissionFreePhysicalLocked()
	// Allowances are trusted server-side grants, capped by the volume's native
	// aggregate; they never borrow another bucket's guarantee by default.
	allowance := opts.GuaranteedAllowance
	if opts.PayloadAllowance != nil {
		if v.accounting == nil {
			return nil, ErrAccountingNotReady
		}
		allowance = opts.PayloadAllowance(v.usage(v.accounting, v.sb))
	}
	own := min(allowance, v.guaranteed)
	if opts.UseGuaranteed {
		own = v.guaranteed
	}
	flight := min(opts.InFlightAllowance, v.inFlightReserved)
	if flight > ^uint64(0)-common {
		return nil, ErrFull
	}
	common += flight
	return v.nativeReserve.claim(k.Bucket, n, common, own)
}
