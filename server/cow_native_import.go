// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"io"
	"math"

	"github.com/launix-de/stqr-storage/volume"
)

// Fetch the remote immutable preimage into final private native extents before
// acquiring graph/account/object admission. The ordinary publication path then
// adopts them, and followers replay only this local immutable reservation.
func (b *Bucket) stageCOWImport(ctx context.Context, key volume.Key, snapshot *cowSnapshot, opts volume.Options) (*volume.ImportReservation, volume.Options, error) {
	description := b.storageDescription()
	description, _, _ = b.probeCohort(description, key)
	store, _, _, err := b.selectVolume(description, key, opts.RequestID, true)
	if err != nil {
		return nil, opts, b.payloadCapacityError(ctx, key, 0, store, err)
	}
	codec := bucketCodec(description.Policy)
	if opts.RequestID != (volume.ID{}) {
		h, e := store.Open(false)
		if e != nil {
			return nil, opts, e
		}
		prior, known, e := h.OperationStatus(opts.RequestID)
		h.Close()
		if e != nil {
			return nil, opts, e
		}
		if known {
			codec = prior.Info.Compression
		}
	}
	opts.Compression = &codec
	opts.DeferPayloadPreconditions = true
	opts = b.payloadQuotaOptions(store, key, opts)
	info := snapshot.Info
	info.Compression = codec
	reservation, err := store.BeginImport(key, info, opts, nil)
	if err != nil {
		return nil, opts, b.payloadCapacityError(ctx, key, 0, store, err)
	}
	failed := true
	defer func() {
		if failed {
			reservation.Abort()
		}
	}()
	credit, ok := b.server.reserveOperationMemory(ctx, 64<<10)
	if !ok {
		return nil, opts, fail(503, "clone import memory budget busy; retry")
	}
	defer credit.Release()
	buffer := make([]byte, 64<<10)
	for _, extent := range snapshot.Extents {
		if extent.Zero {
			continue
		}
		if extent.Offset > math.MaxInt64 || extent.Length > math.MaxInt64 {
			return nil, opts, volume.ErrRange
		}
		child, e := reservation.BeginExtent(extent.Offset, extent.Length)
		if e != nil {
			return nil, opts, b.payloadCapacityError(ctx, key, extent.Length, store, e)
		}
		source := io.NewSectionReader(snapshot.Data, int64(extent.Offset), int64(extent.Length))
		written, e := io.CopyBuffer(io.NewOffsetWriter(child, 0), bucketContextReader{ctx: ctx, r: source}, buffer)
		if e != nil {
			return nil, opts, e
		}
		if uint64(written) != extent.Length {
			return nil, opts, io.ErrUnexpectedEOF
		}
	}
	if err = reservation.Seal(); err != nil {
		return nil, opts, err
	}
	failed = false
	return reservation, opts.WithImportReservation(reservation), nil
}
