// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

// Read permits are explicit at audited external entrypoints only. Internal
// administrative/COW/lease-held reads must retain the full-probe path and must
// not recursively acquire routing guards.
type membershipReadPermit struct{}

func withMembershipRead(ctx context.Context) context.Context {
	return context.WithValue(ctx, membershipReadPermit{}, true)
}
func withoutMembershipRead(ctx context.Context) context.Context {
	return context.WithValue(ctx, membershipReadPermit{}, false)
}

// A proof is request-local, never an object-owner directory. The caller holds
// object-key -> request-ID (when nonzero) -> node admission until selection and
// acquisition of the selected Volume handle. Imports/map/attach changes need
// exclusive admission. Unrelated Bloom additions may create false positives,
// but cannot invalidate a guarded negative decision for these relevant keys.
// Never pass a proof to an unguarded caller or retain it after releasing guards.
type cohortMembershipProof struct {
	key          volume.Key
	request      volume.ID
	admission    *objectAdmission
	guard        *stripelock.Guard
	description  BucketDescription
	class        volume.Class
	volumes      []*volume.Volume
	absent       map[*volume.Volume]bool
	possible     []*volume.Volume
	negativeRead func(*volume.Volume, uint64)
}

// Bind only a live certificate produced by complete object admission. Merely
// supplying a stripe pointer (or an old opMu convention) cannot certify a cached
// negative; pool-index collisions also cannot bind it to a different object.
func (p *cohortMembershipProof) bind(a *objectAdmission) {
	p.admission = a
	if a != nil {
		p.guard = a.guard
	}
}

// A successful mutation can depend on an already-absent root. Preserve that
// native cut even when the guarded membership hint avoids a B-tree probe.
// Ordinary absent GETs impose no obligation to flush unrelated accepted data.
func negativeReadTracker(ctx context.Context) func(*volume.Volume, uint64) {
	if work := connectionWorkFrom(ctx); work != nil && (work.opcode == client.ObjectAccepted || work.opcode >= 0x0102 && work.opcode <= 0x0108) {
		return func(store *volume.Volume, generation uint64) { touchConnectionVolume(ctx, store, generation) }
	}
	return nil
}

func (p *cohortMembershipProof) protected(b *Bucket, key volume.Key, request volume.ID) bool {
	a := p.admission
	return a != nil && a.server == b.server && a.key == key && a.request == request && p.key == key && p.request == request && a.guard != nil && a.guard == p.guard && a.guard.Covers(stripelock.Object(key.Bucket, key.Object), false) && p.description.Revision == b.storageDescription().Revision
}

func (b *Bucket) probeCohort(d BucketDescription, key volume.Key) (BucketDescription, volume.Class, []*volume.Volume) {
	s := b.server
	if p := s.keyOwner(key.Bucket, key.Object); p != nil && p.Target == s.scopes.node {
		if d.DesiredPolicy != nil && p.destinationEntry().PolicyVersion == d.DesiredPolicy.Version {
			d.Policy = *d.DesiredPolicy
		}
		s.mu.RLock()
		target := s.volumes[p.Volume.String()]
		s.mu.RUnlock()
		if target != nil {
			return d, target.store.Identity().Class, []*volume.Volume{target.store}
		}
		return d, bucketClass(d.Policy), nil
	}
	if s.controller != nil && d.DesiredPolicy != nil {
		if entry, ok := s.placement.Load().lookup(client.ID(key.Bucket), client.ObjectID(key.Object)); ok && entry.PolicyVersion == d.DesiredPolicy.Version {
			d.Policy = *d.DesiredPolicy
		}
	}
	class := bucketClass(d.Policy)
	if s.controller != nil {
		if entry, ok := s.placement.Load().lookup(client.ID(key.Bucket), client.ObjectID(key.Object)); ok {
			class = s.rangeClass(d.Policy, entry)
		}
	}
	var out []*volume.Volume
	for _, v := range b.volumesFor(d) {
		if !class.Allows(v.Identity().Class) {
			continue
		}
		if s.controller != nil {
			if patch, ok := s.objectPatch(key.Bucket, key.Object); ok && !s.volumeAllowedForEntry(client.ID(b.ID()), patch.Entries[0], v.Identity().VolumeID, s.currentSystem.Load()) {
				continue
			}
		}
		out = append(out, v)
	}
	return d, class, out
}
func (b *Bucket) membershipProof(d BucketDescription, key volume.Key, request volume.ID) *cohortMembershipProof {
	d, class, cohort := b.probeCohort(d, key)
	proof := &cohortMembershipProof{key: key, request: request, description: d, class: class, volumes: cohort, absent: make(map[*volume.Volume]bool)}
	for _, v := range cohort {
		maybe := v.MayContainObject(key) || v.MayContainPending(key)
		if request != (volume.ID{}) {
			maybe = maybe || v.MayContainRequest(request) || v.MayContainReplica(request)
		}
		if maybe {
			proof.possible = append(proof.possible, v)
		} else {
			proof.absent[v] = true
		}
	}
	return proof
}

// A read takes routing guards only through selection + acquiring the physical
// read handle. The returned handle pins bytes; no key/admission lock survives
// into payload copy/network output. Missing-local/COW recursion happens only
// after this function unwinds every guard.
func (b *Bucket) openSelectedRead(ctx context.Context, p principal, id volume.ObjectID) (*volume.Volume, *volume.Handle, BucketDescription, volume.Info, error) {
	return b.openSelectedReadPermission(ctx, p, id, BucketRead)
}

// Metadata-only callers may admit APPEND without granting any payload access.
// Every retry rechecks the same concrete permission after all guards unwind.
func (b *Bucket) openSelectedReadPermission(ctx context.Context, p principal, id volume.ObjectID, permission BucketPermissions) (*volume.Volume, *volume.Handle, BucketDescription, volume.Info, error) {
	for {
		image := b.server.placement.Load()
		v, h, d, prior, err := b.openSelectedReadAttempt(ctx, p, id, permission)
		var rangeWait *rangeSnapshotWait
		if errors.As(err, &rangeWait) {
			if waitErr := rangeWait.wait(ctx); waitErr != nil {
				return nil, nil, d, prior, waitErr
			}
			continue
		}
		var wait *metadataAdmissionWait
		if !errors.As(err, &wait) {
			if check := b.verifyReadCopy(ctx, id, image); check != nil {
				if h != nil {
					h.Close()
				}
				return nil, nil, d, volume.Info{}, check
			}
			return v, h, d, prior, err
		}
		// Attempt defers have released routing/key/admission guards. Wait only
		// on this physical metadata lock, then rebuild every authority proof.
		ready, waitErr := b.server.waitUserMetadata(ctx, wait.volume, b.ID())
		if waitErr != nil {
			return nil, nil, d, prior, waitErr
		}
		ready.Close()
	}
}
func (b *Bucket) openSelectedReadAttempt(ctx context.Context, p principal, id volume.ObjectID, permission BucketPermissions) (*volume.Volume, *volume.Handle, BucketDescription, volume.Info, error) {
	s := b.server
	if s == nil {
		return nil, nil, BucketDescription{}, volume.Info{}, fail(503, "bucket not attached")
	}
	key := volume.Key{Bucket: b.ID(), Object: id}
	if err := ctx.Err(); err != nil {
		return nil, nil, BucketDescription{}, volume.Info{}, err
	}
	admission, err := acquireObjectAdmission(ctx, b, p, id, volume.ID{}, false, nil)
	if err != nil {
		return nil, nil, BucketDescription{}, volume.Info{}, err
	}
	defer admission.Close()
	d, err := b.authorize(p, permission)
	if err != nil {
		return nil, nil, d, volume.Info{}, err
	}
	if err = s.checkObjectOwner(b.ID(), id, true); err != nil {
		return nil, nil, d, volume.Info{}, err
	}
	proof := b.membershipProof(d, key, volume.ID{})
	proof.bind(admission)
	proof.negativeRead = negativeReadTracker(ctx)
	v, prior, _, err := b.selectVolumeProofTry(d, key, volume.ID{}, false, proof)
	if err != nil {
		if bindingErr := s.checkObjectBinding(ctx, b.ID(), id, true); bindingErr != nil {
			err = bindingErr
		}
		return nil, nil, d, prior, err
	}
	h, err := tryUsageRead(v)
	if err != nil {
		return nil, nil, d, prior, err
	}
	if err = s.checkObjectBinding(ctx, b.ID(), id, true); err != nil {
		h.Close()
		return nil, nil, d, prior, err
	}
	return v, h, d, prior, nil
}
