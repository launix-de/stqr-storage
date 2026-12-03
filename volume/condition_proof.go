// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"sync/atomic"
)

// A proof is private to one guarded mutation attempt. Its runtime invalidation
// token is not persisted and is never an object version. No payload pin is
// retained once comparison has finished; only successful publication invalidates
// the token, which is checked again inside the metadata publication phase.
type conditionProof struct {
	valid *atomic.Bool
	cas   bool
}

func (v *Volume) proveConditions(k Key, op uint8, offset uint64, expected []byte, opts Options, guard *stripelock.Guard) (*PinnedRead, *conditionProof, error) {
	if opts.Compare == nil && (op != opCAS || opts.WholeObject && opts.CreateOnly) {
		return nil, nil, nil
	}
	pin, err := v.PinReadChecked(k, 0, 0, opts, guard)
	if errors.Is(err, ErrNotFound) {
		if opts.Compare != nil || opts.WholeObject {
			return nil, nil, ErrPrecondition
		}
		for _, b := range expected {
			if b != 0 {
				return nil, nil, ErrPrecondition
			}
		}
		return nil, nil, nil // missing-key zero CAS requires no payload access
	}
	if err != nil {
		return nil, nil, err
	}
	proof := &conditionProof{valid: pin.valid}
	if op == opCAS && !(opts.WholeObject && opts.CreateOnly) {
		var equal bool
		if opts.WholeObject {
			if pin.info.Length == uint64(len(expected)) {
				equal, err = pin.shadow.compareObject(pin.object, 0, expected)
			}
		} else {
			equal, err = pin.shadow.compareObjectZeroExtended(pin.object, offset, expected)
		}
		if err == nil && !equal {
			err = ErrPrecondition
		}
		if err != nil {
			pin.Close()
			return nil, nil, err
		}
		proof.cas = true
	}
	pin.registry.setRanges(pin.token, nil)
	return pin, proof, nil
}
