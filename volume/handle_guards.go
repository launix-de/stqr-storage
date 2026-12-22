// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"runtime"
)

func (h *Handle) keyGuard(k Key, write bool, request ID) (*stripelock.Guard, bool, error) {
	if h == nil || h.lease == nil {
		return nil, false, ErrClosed
	}
	l := h.lease
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil, false, ErrClosed
	}
	inherited := l.guard
	l.mu.Unlock()
	var set stripelock.Set
	index := stripelock.Object(k.Bucket, k.Object)
	set.Add(index, write)
	if request != (ID{}) {
		set.Add(stripelock.Identity(request[:]), write)
	}
	if inherited != nil {
		if !inherited.Covers(index, write) {
			return nil, false, ErrPrecondition
		}
		if !inherited.TryExtend(set) {
			writes := []stripelock.Index{index}
			if request != (ID{}) {
				writes = append(writes, stripelock.Identity(request[:]))
			}
			return nil, false, &StripeRequirementsError{Writes: writes}
		}
		return inherited, false, nil
	}
	return stripelock.Acquire(set), true, nil
}
func withKeyHandle[T any](h *Handle, k Key, write bool, request ID, f func(*Volume) (T, error)) (T, error) {
	return withKeyHandleMode(h, k, write, false, request, f)
}
func withKeyHandleMode[T any](h *Handle, k Key, write, buffered bool, request ID, f func(*Volume) (T, error)) (T, error) {
	var zero T
	guard, owned, err := h.keyGuard(k, write, request)
	if err != nil {
		return zero, err
	}
	if owned {
		defer func() { guard.Close() }()
	}
	var mask stripelock.Set
	mask.Add(stripelock.Object(k.Bucket, k.Object), write)
	if request != (ID{}) {
		mask.Add(stripelock.Identity(request[:]), write)
	}
	for {
		result, err := withHandleGuardMode(h, write, buffered, guard, f)
		var required *StripeRequirementsError
		var published *PublicationError
		if !owned || !errors.As(err, &required) || errors.As(err, &published) {
			return result, err
		}
		guard.Close()
		for _, index := range required.Writes {
			mask.Add(index, true)
		}
		guard = stripelock.Acquire(mask)
	}
}

func withPinnedHandle(h *Handle, k Key, offset, length uint64, opts Options, fn func(*PinnedRead) error) error {
	defer runtime.KeepAlive(h)
	guard, owned, err := h.keyGuard(k, false, ID{})
	if err != nil {
		return err
	}
	if owned {
		defer guard.Close()
	}
	l := h.lease
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	pin, err := l.v.PinReadChecked(k, offset, length, opts, guard)
	if err != nil {
		return err
	}
	defer pin.Close()
	return fn(pin)
}
func (h *Handle) PinRead(k Key, offset, length uint64) (*PinnedRead, error) {
	defer runtime.KeepAlive(h)
	guard, owned, err := h.keyGuard(k, false, ID{})
	if err != nil {
		return nil, err
	}
	if owned {
		defer guard.Close()
	}
	l := h.lease
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, ErrClosed
	}
	return l.v.PinRead(k, offset, length, guard)
}

func (h *Handle) operationVolume(write bool) (*Volume, error) {
	if h == nil || h.lease == nil {
		return nil, ErrClosed
	}
	l := h.lease
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, ErrClosed
	}
	if write && !l.write {
		return nil, ErrReadOnly
	}
	return l.v, nil
}

func withPublishedObjectHandle[T any](h *Handle, k Key, fn func(*Volume, *object) (T, error)) (T, error) {
	var zero T
	guard, owned, err := h.keyGuard(k, false, ID{})
	if err != nil {
		return zero, err
	}
	if owned {
		defer guard.Close()
	}
	lease := h.lease
	lease.mu.Lock()
	defer lease.mu.Unlock()
	if lease.closed {
		return zero, ErrClosed
	}
	state, err := lease.v.acquirePublishedRead()
	if err != nil {
		return zero, err
	}
	defer state.release()
	scope := lease.v.newMetadataLease()
	defer scope.close()
	view := metadataResolver(&state.view, scope)
	view.keyMembership.Store(lease.v.keyMembership.Load())
	if err = view.check(false); err != nil {
		return zero, err
	}
	if view.mappingMaintenance != 0 || view.sb.Moving {
		return zero, ErrBusy
	}
	value, err := view.loadObject(k)
	if err != nil {
		return zero, err
	}
	return fn(view, value)
}

// borrowedGuard is valid only during the caller-owned native invocation. It is
// deliberately never retained by an upload/import reservation across messages.
func (h *Handle) borrowedGuard() *stripelock.Guard {
	if h == nil || h.lease == nil {
		return nil
	}
	h.lease.mu.Lock()
	defer h.lease.mu.Unlock()
	return h.lease.guard
}

// before prepares private payload images off v.mu. after drops their transient
// guards on every attempt, including inherited-mask unwind and precondition errors.
func withPreparedKeyHandle[T any](h *Handle, k Key, buffered bool, request ID, before func(*stripelock.Guard) error, after func(), run func(*Volume) (T, error)) (T, error) {
	var zero T
	guard, owned, err := h.keyGuard(k, true, request)
	if err != nil {
		return zero, err
	}
	if owned {
		defer func() { guard.Close() }()
	}
	var mask stripelock.Set
	mask.Add(stripelock.Object(k.Bucket, k.Object), true)
	if request != (ID{}) {
		mask.Add(stripelock.Identity(request[:]), true)
	}
	for {
		var result T
		attemptErr := before(guard)
		if attemptErr == nil {
			result, attemptErr = withHandleGuardMode(h, true, buffered, guard, run)
		}
		after()
		var required *StripeRequirementsError
		var published *PublicationError
		if !owned || !errors.As(attemptErr, &required) || errors.As(attemptErr, &published) {
			return result, attemptErr
		}
		guard.Close()
		for _, index := range required.Writes {
			mask.Add(index, true)
		}
		guard = stripelock.Acquire(mask)
	}
}

// withIdentitySetHandle obtains ONE combined mask before metadata admission.
// Batched maintenance and retry-record operations use the same pool as ordinary
// object operations; neither path introduces a second lock namespace.
func withIdentitySetHandle[T any](h *Handle, keys []Key, requests []ID, buffered bool, run func(*Volume) (T, error)) (T, error) {
	var zero T
	if h == nil || h.lease == nil {
		return zero, ErrClosed
	}
	l := h.lease
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return zero, ErrClosed
	}
	guard := l.guard
	l.mu.Unlock()
	var mask stripelock.Set
	var requirements []stripelock.Index
	for _, key := range keys {
		index := stripelock.Object(key.Bucket, key.Object)
		mask.Add(index, true)
		requirements = append(requirements, index)
		if guard != nil && !guard.Covers(index, true) {
			return zero, ErrPrecondition
		}
	}
	for _, id := range requests {
		index := stripelock.Identity(id[:])
		mask.Add(index, true)
		requirements = append(requirements, index)
	}
	owned := guard == nil
	if owned {
		guard = stripelock.Acquire(mask)
		defer func() { guard.Close() }()
	} else if !guard.TryExtend(mask) {
		return zero, &StripeRequirementsError{Writes: requirements}
	}
	for {
		result, err := withHandleGuardMode(h, true, buffered, guard, run)
		var required *StripeRequirementsError
		var published *PublicationError
		if !owned || !errors.As(err, &required) || errors.As(err, &published) {
			return result, err
		}
		guard.Close()
		for _, index := range required.Writes {
			mask.Add(index, true)
		}
		guard = stripelock.Acquire(mask)
	}
}

// Discover the immutable request/key binding, then acquire both identities in
// one mask. Revalidate after acquisition; discovery itself is never authority.
func withReplicaMutation[T any](h *Handle, id ID, buffered bool, run func(*Volume) (T, error)) (T, error) {
	return withReplicaPreparation(h, id, buffered, func(ReplicaRecord, *stripelock.Guard) error { return nil }, func() {}, run)
}
func withReplicaPreparation[T any](h *Handle, id ID, buffered bool, before func(ReplicaRecord, *stripelock.Guard) error, after func(), run func(*Volume) (T, error)) (T, error) {
	var zero T
	record, found, err := h.ReplicaStatus(id)
	if err != nil {
		return zero, err
	}
	if !found {
		return zero, ErrNotFound
	}
	key := record.Request.Key
	return withPreparedKeyHandle(h, key, buffered, id, func(g *stripelock.Guard) error { return before(record, g) }, after, func(v *Volume) (T, error) {
		current, found, err := v.loadReplica(id)
		if err != nil {
			return zero, err
		}
		if !found {
			return zero, ErrNotFound
		}
		if current.Request.Key != key {
			return zero, ErrBusy
		}
		if buffered {
			var result T
			err := v.acceptedBuild(func() error {
				var e error
				result, e = run(v)
				return e
			})
			return result, err
		}
		return run(v)
	})
}

// runGuardedAction prepares storage outside v.mu while still participating in
// the shared object mask. An owned mask can be rebuilt after a late page-stripe
// collision; an inherited mask reports requirements to its outer authority.
func runGuardedAction[T any](h *Handle, k Key, request ID, run func(*stripelock.Guard) (T, error)) (T, error) {
	var zero T
	guard, owned, err := h.keyGuard(k, true, request)
	if err != nil {
		return zero, err
	}
	if owned {
		defer func() { guard.Close() }()
	}
	var mask stripelock.Set
	mask.Add(stripelock.Object(k.Bucket, k.Object), true)
	if request != (ID{}) {
		mask.Add(stripelock.Identity(request[:]), true)
	}
	for {
		result, err := run(guard)
		var required *StripeRequirementsError
		var published *PublicationError
		if !owned || !errors.As(err, &required) || errors.As(err, &published) {
			return result, err
		}
		guard.Close()
		for _, index := range required.Writes {
			mask.Add(index, true)
		}
		guard = stripelock.Acquire(mask)
	}
}
