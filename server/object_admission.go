// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"

	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

// objectAdmissionRestart means an explicit administrative preparation changed
// the initial selection; no payload has been consumed by that attempt.
type objectAdmissionRestart struct{}

func (*objectAdmissionRestart) Error() string { return "object admission facts changed; retry" }

type objectAdmissionRetryKey struct{}

// Discovered physical writes enter the NEXT complete acquisition, never an
// in-place read-to-write upgrade. This request-local mask is fixed-pool sized.
type objectAdmissionRetry struct{ writes stripelock.Set }

func (r *objectAdmissionRetry) include(err error) bool {
	var publication interface{ MayHavePublished() bool }
	if errors.Is(err, volume.ErrRecovery) || errors.As(err, &publication) && publication.MayHavePublished() {
		return false
	}
	var required *volume.StripeRequirementsError
	if !errors.As(err, &required) {
		return false
	}
	for _, index := range required.Writes {
		r.writes.Add(index, true)
	}
	return len(required.Writes) != 0
}

type objectAdmission struct {
	key     volume.Key
	request volume.ID
	guard   *stripelock.Guard
	server  *Server
}

func (a *objectAdmission) Close() {
	if a != nil && a.guard != nil {
		a.guard.Close()
		a.guard = nil
		a.server.ioPriority.users.Add(-1)
	}
}

// acquireObjectAdmission acquires exactly one complete, numerically ordered
// process-global mask. No native handle or range/manager mutex may be held by
// its caller. Acquire is intentionally not advertised as interruptible; context
// cancellation is checked before and immediately after the bounded lock wait.
// Identity and inventory writers publish under the matching exclusive stripes.
func acquireObjectAdmission(ctx context.Context, b *Bucket, p principal, object volume.ObjectID, request volume.ID, write bool, retry *objectAdmissionRetry) (*objectAdmission, error) {
	if b == nil || b.server == nil {
		return nil, fail(503, "bucket not attached")
	}
	s := b.server
	for {
		s.mu.RLock()
		closed := s.closed
		s.mu.RUnlock()
		if closed {
			return nil, fail(503, "server is stopping")
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		d := b.storageDescription()
		actor, _ := bucketID(p.User.ID)
		mask := systemIdentityReadMask(actor, b.ID(), volume.ID(p.frontendIssuer))
		addIdentity := func(id volume.ID) {
			if id != (volume.ID{}) {
				mask.Add(stripelock.Identity(id[:]), false)
			}
		}
		if d.PrefixOwnerID != "" {
			id, e := bucketID(d.PrefixOwnerID)
			if e != nil {
				return nil, e
			}
			addIdentity(id)
		}
		if prune, _ := ctx.Value(referencePruneKey{}).(*referencePruneGuard); prune != nil {
			for id := range prune.absent {
				addIdentity(id)
			}
		}
		if restore, ok := ctx.Value(cowRestoreKey{}).(cowRestore); ok {
			addIdentity(restore.source)
		}
		var topology *cowTopologySnapshot
		var topologyProof [32]byte
		if len(d.ClonePeers) > 0 && !bucketLocalReferenceRoot(object) {
			var err error
			topology, err = s.cowTopology()
			if err != nil {
				return nil, err
			}
			topologyProof, err = topology.proof(b.ID())
			if err != nil {
				return nil, err
			}
			lifetime := topology.identityMasks[b.ID()]
			if lifetime == nil {
				return nil, fail(503, "clone lifetime admission image unavailable")
			}
			// One cached component representative protects topology lifetime;
			// locking every member would saturate the shared pool for overlays.
			mask.Merge(*lifetime)
		}
		mask.Add(s.inventoryStripe(), false)
		mask.Add(stripelock.Object(b.ID(), object), write)
		if request != (volume.ID{}) {
			mask.Add(stripelock.Identity(request[:]), true)
		}
		if retry != nil {
			mask.Merge(retry.writes)
		}
		guard := stripelock.Acquire(mask)
		if err := ctx.Err(); err != nil {
			guard.Close()
			return nil, err
		}
		if !p.cowInternal && p.connection == nil && p.User.ID != "" {
			if _, err := s.revalidateAuthenticationGuarded(p, guard); err != nil {
				guard.Close()
				return nil, err
			}
		}
		s.mu.RLock()
		closed = s.closed
		s.mu.RUnlock()
		if closed {
			guard.Close()
			return nil, fail(503, "server is stopping")
		}
		current := b.storageDescription()
		if current.Revision != d.Revision || current.PrefixOwnerID != d.PrefixOwnerID {
			guard.Close()
			continue
		}
		if topology != nil {
			now, e := s.cowTopology()
			if e != nil {
				guard.Close()
				return nil, e
			}
			proof, e := now.proof(b.ID())
			if e != nil {
				guard.Close()
				return nil, e
			}
			if proof != topologyProof {
				guard.Close()
				continue
			}
		}
		s.ioPriority.users.Add(1)
		return &objectAdmission{key: volume.Key{Bucket: b.ID(), Object: object}, request: request, guard: guard, server: s}, nil
	}
}

// Metadata contention is surfaced as a wait token. The attempt owner closes
// its complete mask before waiting/rebuilding all authorization and cohort facts.
func tryObjectHandle(v *volume.Volume, write, buffered bool, guard *stripelock.Guard) (*volume.Handle, error) {
	var h *volume.Handle
	var acquired bool
	var err error
	if buffered {
		h, acquired, err = v.TryOpenBufferedGuarded(guard)
	} else {
		h, acquired, err = v.TryOpenGuarded(write, guard)
	}
	if err == nil && !acquired {
		return nil, &metadataAdmissionWait{volume: v}
	}
	return h, err
}
