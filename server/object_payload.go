// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// beginMutationPayload reserves the selected native allocation before consuming
// an untrusted source. Claims are private, bounded by real storage and RAM, and
// are adopted by the ordinary authorized/quota-checked mutation at publication.
func (b *Bucket) beginMutationPayload(ctx context.Context, d BucketDescription, key volume.Key, operation volume.PayloadOperation, offset, length uint64, opts volume.Options, expected []byte) (*volume.PayloadReservation, volume.Options, error) {
	store, _, _, err := b.selectVolume(d, key, opts.RequestID, true)
	if err != nil {
		return nil, opts, b.payloadCapacityError(ctx, key, length, store, err)
	}
	codec := bucketCodec(d.Policy)
	if opts.RequestID != (volume.ID{}) {
		h, err := store.Open(false)
		if err != nil {
			return nil, opts, err
		}
		prior, known, err := h.OperationStatus(opts.RequestID)
		h.Close()
		if err != nil {
			return nil, opts, err
		}
		// Replays retain the originally committed codec even after a policy change.
		// The final native fingerprint still validates key, operation and all bytes.
		if known {
			codec = prior.Info.Compression
		}
	}
	opts.Compression = &codec
	// A logical COW preimage can live elsewhere until cowPrepareWrite runs.
	// BEGIN owns only destination bytes; the normal mutation checks the full
	// original predicates against the materialized/latest object at publication.
	opts.DeferPayloadPreconditions = true
	opts = b.payloadQuotaOptions(store, key, opts)
	reservation, err := store.BeginPayload(key, operation, offset, length, opts, expected, nil)
	return reservation, opts, b.payloadCapacityError(ctx, key, length, store, err)
}

// Every server mutation may enter the native reservation path, including small
// inline bytes.Reader writes. Authorize this bucket's own unused guarantee for
// those paths too; a stream-only allowance would reject legitimate inline PUTs.
func (b *Bucket) payloadQuotaOptions(store *volume.Volume, key volume.Key, opts volume.Options) volume.Options {
	device := client.ID(store.Identity().VolumeID)
	opts.UseGuaranteed = false
	opts.GuaranteedAllowance = 0
	opts.PayloadAllowance = func(current []volume.BucketStorage) uint64 {
		return subtractCapacity(b.server.bucketVolumeGuarantee(client.ID(key.Bucket), device, current), b.server.importReserved(client.ID(key.Bucket), device))
	}
	return opts
}

// Claims happen before the ordinary publication path, so physical pressure must
// enter the same placement/extension mechanism here too. This consumes no body
// and holds no metadata, object, quota or server-admission guard. A caller may
// retry this pre-body failure; it must never replay an already consumed source.
func (b *Bucket) payloadCapacityError(ctx context.Context, key volume.Key, length uint64, store *volume.Volume, err error) error {
	if errors.Is(err, volume.ErrBusy) {
		return fail(503, "payload reservation is busy; retry")
	}
	if !errors.Is(err, volume.ErrFull) || errors.Is(err, volume.ErrRecovery) || b.server == nil || b.server.scopes == nil {
		return err
	}
	failed := volume.ID{}
	if store != nil {
		failed = store.Identity().VolumeID
	}
	scopes := b.server.scopes
	if helped, helpErr := scopes.stealSpace(ctx, b.ID(), failed); helped {
		if helpErr != nil {
			return helpErr
		}
		return fail(503, "retry payload admission after range capacity handoff")
	}
	if scopes.requestSpace(b.ID(), key.Object, addCapacity(length, 64<<10), failed) {
		return fail(503, "retry payload admission after range capacity handoff")
	}
	return err
}
