// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Clone publishes object-wise COW connections. Clear is an explicit
// administrative scan followed by ordinary object deletes. Its caller must
// coordinate application writers; the server does not hold a bucket lock
// across the scan and the deletes.
func (s *Server) executeBucketCopy(ctx context.Context, m client.Message, p principal) (out []byte, err error) {
	s.opMu.Lock()
	_, err = s.requireBucketAdminOperation(m, p)
	s.opMu.Unlock()
	if err != nil {
		return nil, err
	}
	d := client.Decoder{B: m.Body}
	srcID := volume.ID(d.ID())
	dstID := srcID
	if m.Opcode == client.BucketClone {
		dstID = volume.ID(d.ID())
	}
	if d.Done() != nil || srcID == systemBucket || dstID == systemBucket || m.Opcode == client.BucketClone && srcID == dstID {
		return nil, fail(400, "invalid clear/clone buckets")
	}
	if m.Opcode == client.BucketClone {
		return s.cloneCow(ctx, m, p)
	}
	if s.controller != nil {
		return s.clusterBucketCopy(ctx, m, p)
	}

	s.opMu.Lock()
	receipt, previous, err := s.bucketReceipt(p, m)
	if err != nil {
		s.opMu.Unlock()
		return nil, err
	}
	encode := func(n uint64) []byte { e := client.Encoder{}; e.U64(n); return e.B }
	if previous != nil {
		s.opMu.Unlock()
		if receipt.Running || receipt.Status != 200 {
			return nil, fail(409, "previous clear was interrupted; inspect the bucket before retry")
		}
		return encode(receipt.Objects), nil
	}
	b, err := s.Bucket(srcID)
	if err != nil {
		s.opMu.Unlock()
		return nil, err
	}
	desc := b.Describe()
	if desc.State != BucketActive {
		s.opMu.Unlock()
		return nil, fail(409, "bucket must be active")
	}
	receipt.Running = true
	desc.Receipts = append(desc.Receipts, receipt)
	if _, err = s.buckets.Save(desc, desc.Revision); err != nil {
		s.opMu.Unlock()
		return nil, err
	}
	s.opMu.Unlock()

	count := uint64(0)
	defer func() {
		s.opMu.Lock()
		defer s.opMu.Unlock()
		desc := b.Describe()
		for i := range desc.Receipts {
			if desc.Receipts[i].ID == receipt.ID {
				desc.Receipts[i].Running = false
				desc.Receipts[i].Objects = count
				if err != nil {
					desc.Receipts[i].Status = 500
				}
			}
		}
		_, saveErr := s.buckets.Save(desc, desc.Revision)
		err = errors.Join(err, saveErr)
	}()
	var after *volume.ObjectID
	for {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		var records []volume.ObjectRecord
		var next volume.ObjectID
		var more bool
		if len(b.storageDescription().ClonePeers) > 0 {
			records, next, more, err = s.cowLogicalPage(ctx, b.ID(), after, 100, false)
		} else {
			records, next, more, err = b.scan(ctx, b.Describe(), after, 100)
		}
		if err != nil {
			return nil, err
		}
		for _, record := range records {
			err = b.Delete(ctx, p, record.Key.Object, volume.Options{RequestID: volume.ID(client.NewRequestID())})
			if err != nil {
				return nil, err
			}
			count++
		}
		if !more {
			break
		}
		cursor := next
		after = &cursor
	}
	return encode(count), nil
}
