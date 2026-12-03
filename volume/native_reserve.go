// SPDX-License-Identifier: GPL-3.0-only
package volume

import "sync"

// Native address ownership and quota ownership are separate: addresses prevent
// overlap; this small pending book prevents two unpublished uploads spending
// the same common or bucket-guaranteed capacity. It never waits on storage.
type nativeReserveBook struct {
	mu                                sync.Mutex
	common, inFlight, guaranteedTotal uint64
	guaranteed                        map[ID]uint64
}
type nativeReserveLease struct {
	book                         *nativeReserveBook
	bucket                       ID
	common, inFlight, guaranteed uint64
	once                         sync.Once
}

// A snapshot is one coherent RAM observation. Protected claims may outlive a
// reduction of their public reserve (e.g. abort closes its body after releasing
// the range reserve). That uncovered part stays privately reserved until its
// lease is released; it must not disappear or be counted twice.
type nativeReserveSnapshot struct{ common, inFlight, guaranteed uint64 }

func (b *nativeReserveBook) snapshot() nativeReserveSnapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return nativeReserveSnapshot{b.common, b.inFlight, b.guaranteedTotal}
}
func (p nativeReserveSnapshot) uncovered(guarantee, flight uint64) uint64 {
	return p.common + (p.inFlight - min(p.inFlight, flight)) + (p.guaranteed - min(p.guaranteed, guarantee))
}
func (b *nativeReserveBook) claim(bucket ID, n, commonAvailable, ownAvailable, totalGuarantee, flightAvailable, totalFlight uint64) (*nativeReserveLease, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	pending := nativeReserveSnapshot{b.common, b.inFlight, b.guaranteedTotal}
	commonAvailable -= min(commonAvailable, pending.uncovered(totalGuarantee, totalFlight))
	ownAvailable -= min(ownAvailable, b.guaranteed[bucket])
	ownAvailable = min(ownAvailable, totalGuarantee-min(totalGuarantee, b.guaranteedTotal))
	flightAvailable -= min(flightAvailable, b.inFlight)
	common := min(n, commonAvailable)
	flight := min(n-common, flightAvailable)
	private := n - common - flight
	if private > ownAvailable {
		return nil, ErrFull
	}
	b.common += common
	b.inFlight += flight
	b.guaranteedTotal += private
	if b.guaranteed == nil {
		b.guaranteed = make(map[ID]uint64)
	}
	b.guaranteed[bucket] += private
	return &nativeReserveLease{book: b, bucket: bucket, common: common, inFlight: flight, guaranteed: private}, nil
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
		b.inFlight -= l.inFlight
		b.guaranteedTotal -= l.guaranteed
		b.guaranteed[l.bucket] -= l.guaranteed
		if b.guaranteed[l.bucket] == 0 {
			delete(b.guaranteed, l.bucket)
		}
	})
}
func (v *Volume) claimPayloadCapacity(k Key, n uint64, opts Options) (*nativeReserveLease, error) {
	common := v.unclaimedAdmissionFreePhysicalLocked()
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
	return v.nativeReserve.claim(k.Bucket, n, common, own, v.guaranteed, flight, v.inFlightReserved)
}
