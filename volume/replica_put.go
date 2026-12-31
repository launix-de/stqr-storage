// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"io"

	"github.com/launix-de/stqr-storage/internal/stripelock"
)

type replicaPut struct {
	record    RequestRecord
	operation uint8
}

// PinReplicaRead pins the primary's immutable prepared result, not its visible
// preimage. The caller must own both object and original-request guards.
func (v *Volume) PinReplicaRead(key Key, request ID, guard *stripelock.Guard) (*PinnedRead, error) {
	if request == (ID{}) || guard == nil {
		return nil, ErrPrecondition
	}
	return v.PinReadChecked(key, 0, ^uint64(0), Options{replicaRead: &request}, guard)
}

func (v *Volume) PinReadForDelivery(key Key, id ID) (*PinnedRead, error) {
	var mask stripelock.Set
	mask.Add(stripelock.Object(key.Bucket, key.Object), false)
	mask.Add(stripelock.Identity(id[:]), false)
	g := stripelock.Acquire(mask)
	defer g.Close()
	return v.PinReplicaRead(key, id, g)
}

// PrepareReplicaPut installs the authenticated primary's complete result as a
// replacement, without evaluating CAS or APPEND against this copy. The receipt
// retains the original operation fingerprint and result (including APPEND's
// offset); the ordinary durable pending-key/decision protocol orders publication.
// This is a trusted replication API, not an application mutation entry point.
func (h *Handle) PrepareReplicaPut(record RequestRecord, operation uint8, source ExtentSource, opts Options, binding ReplicaBinding) (Result, error) {
	if record.ID == (ID{}) || (operation != opAppend && operation != opCAS && operation != opPutRange && operation != opTrunc) || record.Result.Info.Deleted || binding.Epoch == 0 || binding.Sequence == 0 || binding.SetHash == ([32]byte{}) {
		return Result{}, ErrRange
	}
	opts.RequestID = record.ID
	opts.ExpectedLength, opts.Compare = nil, nil
	opts.CompareOffset, opts.CreateOnly, opts.WholeObject = 0, false, false
	opts.prepare = &binding
	opts.replicaPut = &replicaPut{record, operation}
	err := h.restoreWithImport(record.Key, record.Result.Info, source, opts)
	return record.Result, err
}

// PrepareReplicaReplacement accepts one complete PUT from the authenticated
// owner. Reuse its request fingerprint as for a resolved range. The follower
// still checks preconditions, admission, binding and the resulting metadata.
func (h *Handle) PrepareReplicaReplacement(record RequestRecord, operation uint8, src io.Reader, opts Options, binding ReplicaBinding) (Result, error) {
	if record.ID == (ID{}) || record.Result.Info.Deleted || record.Result.Offset != 0 || operation != opPut && operation != opCAS && operation != opAppend {
		return Result{}, ErrRange
	}
	opts.RequestID = record.ID
	opts.replicaPut = &replicaPut{record, operation}
	return h.PrepareMutation(opPut, record.Key, 0, record.Result.Info.Length, src, nil, opts, binding)
}

// PrepareReplicaRange applies the owner's bytes at the owner's offset.
// Keep the original operation and receipt for replay and recovery, without
// executing an append or comparing the client's predicate on the follower.
func (h *Handle) PrepareReplicaRange(record RequestRecord, operation uint8, length uint64, src io.Reader, opts Options, binding ReplicaBinding) (Result, error) {
	if record.ID == (ID{}) || (operation != opAppend && operation != opCAS && operation != opPutRange) || record.Result.Info.Deleted || record.Result.Offset > record.Result.Info.Length || length > record.Result.Info.Length-record.Result.Offset {
		return Result{}, ErrRange
	}
	opts.RequestID = record.ID
	opts.replicaPut = &replicaPut{record, operation}
	return h.PrepareMutation(opPutRange, record.Key, record.Result.Offset, length, src, nil, opts, binding)
}

// ExtentCount bounds the detached sparse map's allocation before Extents is
// called. The immutable descriptor remains owned by this pin until Close.
func (p *PinnedRead) ExtentCount() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return 0
	}
	return uint64(len(p.object.Spans))*2 + 1
}
