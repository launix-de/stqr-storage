// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"io"
	"os"
	"sync/atomic"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Logical frontend traffic, not physical device work. Replica copies, sparse
// TRUNC sizes and DELETE lengths must not inflate user payload throughput.
// Successful retried RPCs count their delivered payload again, as traffic.
// Counters last for this node incarnation; snapshots bind the BootID.
type bucketIO struct{ read, write atomic.Uint64 }

func (b *Bucket) ioSnapshot() client.IOStats {
	return client.IOStats{LogicalReadBytes: b.io.read.Load(), LogicalWriteBytes: b.io.write.Load()}
}
func (b *Bucket) GetRange(ctx context.Context, p principal, id volume.ObjectID, offset, length uint64) ([]byte, volume.Info, error) {
	data, info, err := b.getRange(ctx, p, id, offset, length)
	b.recordTraffic(p, uint64(len(data)), 0)
	b.recordRangeTraffic(p, id, uint64(len(data)), 0)
	return data, info, err
}
func (b *Bucket) copyToChecked(ctx context.Context, p principal, id volume.ObjectID, offset, length uint64, dst io.Writer, condition *volume.Options) (volume.Info, uint64, error) {
	info, n, err := b.copyToCheckedUnmetered(ctx, p, id, offset, length, dst, condition)
	b.recordTraffic(p, n, 0)
	b.recordRangeTraffic(p, id, n, 0)
	return info, n, err
}
func (b *Bucket) mutate(ctx context.Context, p principal, id volume.ObjectID, opcode uint16, offset, length uint64, src io.Reader, expected []byte, opt volume.Options) (volume.Result, error) {
	// A metadata preview only borrows data volumes. Reject before staging
	// payloads, authorizing a deleting bucket or recalling live SHARE grants.
	if b.server != nil && b.server.metadataPreview {
		return volume.Result{}, fail(503, "metadata preview cannot mutate user objects")
	}
	if src != nil && !localMutationSource(src) && (opcode == 0x0102 || opcode == 0x0103 || opcode == 0x0104 || opcode == 0x0108) {
		permission := BucketWrite
		if opcode == 0x0104 {
			permission = BucketAppend
		}
		description, err := b.authorize(p, permission)
		if err != nil {
			return volume.Result{}, err
		}
		if opcode == 0x0108 || opt.Compare != nil {
			if _, err := b.authorize(p, BucketRead); err != nil {
				return volume.Result{}, err
			}
		}
		operation := volume.PayloadPut
		switch opcode {
		case 0x0103:
			operation = volume.PayloadPutRange
		case 0x0104:
			operation = volume.PayloadAppend
		case 0x0108:
			operation = volume.PayloadCAS
		}
		var payload *volume.PayloadReservation
		payload, opt, err = b.beginMutationPayload(ctx, description, volume.Key{Bucket: b.ID(), Object: id}, operation, offset, length, opt, expected)
		if err != nil {
			return volume.Result{}, err
		}
		defer payload.Abort()
		if _, err := io.CopyN(io.NewOffsetWriter(payload, 0), bucketContextReader{ctx: ctx, r: src}, int64(length)); err != nil {
			return volume.Result{}, err
		}
		if err := payload.Seal(); err != nil {
			return volume.Result{}, err
		}
		opt = opt.WithPayloadReservation(payload)
		src = &reservedObjectSource{io.NewSectionReader(payload, 0, int64(length))}
	}
	// Materializing an inherited preimage leaves its logical value unchanged.
	// Recalling a sibling here could deadlock two concurrent handbacks.
	if b.server != nil && !(p.cowInternal && opcode == cowRestoreOpcode) && ctx.Value(shareWritebackKey{}) != (volume.Key{Bucket: b.ID(), Object: id}) {
		if !p.cowInternal {
			permission := BucketWrite
			if opcode == 0x104 {
				permission = BucketAppend
			}
			if opcode == 0x106 {
				permission = BucketDelete
			}
			if _, err := b.authorize(p, permission); err != nil {
				return volume.Result{}, err
			}
			if mutationComparesContent(opcode, opt) {
				if _, err := b.authorize(p, BucketRead); err != nil {
					return volume.Result{}, err
				}
			}
		}
		key := volume.Key{Bucket: b.ID(), Object: id}
		if err := b.server.objectSubscriptions.recallShares(ctx, key, true, true); err != nil {
			return volume.Result{}, err
		}
		defer b.server.objectSubscriptions.endMutation(key)
	}
	result, err := b.mutateUnmetered(ctx, p, id, opcode, offset, length, src, expected, opt)
	if err == nil && (opcode == 0x0102 || opcode == 0x0103 || opcode == 0x0104 || opcode == 0x0108) {
		b.recordTraffic(p, 0, length)
		b.recordRangeTraffic(p, id, 0, length)
	}
	return result, err
}

// Native reservations and local sources are replayable without a network wait.
// Unknown readers are written into final native allocations before admission;
// no arbitrary Reader callback runs under a volume metadata or object guard.
func localMutationSource(src io.Reader) bool {
	switch r := src.(type) {
	case *bytes.Reader, *bytes.Buffer, *replicaSpool, *reservedObjectSource:
		return true
	case *os.File:
		info, err := r.Stat()
		return err == nil && info.Mode().IsRegular()
	default:
		return false
	}
}

func (b *Bucket) recordTraffic(p principal, read, write uint64) {
	// Reference-control requests transfer tokens, not the root internally read
	// and rewritten to maintain them. Backend volume counters remain intact.
	if p.internalCoordination {
		return
	}
	b.io.read.Add(read)
	b.io.write.Add(write)
	if b.server == nil || p.ClusterPeer || read == 0 && write == 0 {
		return
	}
	id := p.User.ID

	if id == "" {
		return
	}
	value, exists := b.server.userIO.Load(id)
	if !exists {
		value, _ = b.server.userIO.LoadOrStore(id, &bucketIO{})
	}
	counters := value.(*bucketIO)
	counters.read.Add(read)
	counters.write.Add(write)
}
func (s *Server) userTraffic(id string) (uint64, uint64) {
	if value, ok := s.userIO.Load(id); ok {
		c := value.(*bucketIO)
		return c.read.Load(), c.write.Load()
	}
	return 0, 0
}
