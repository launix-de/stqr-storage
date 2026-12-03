// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"crypto/sha256"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// A follower receives ordinary mutation bytes into the destination volume's
// final private allocation. READY adopts these same spans; no payload file or
// second full-body copy is needed. Sparse snapshot framing has its own import
// path and cannot be mistaken for an ordinary contiguous PUT.
func (s *Server) newReplicaPayload(store *volume.Volume, header replicaHeader) (*replicaSpool, error) {
	cost := uint64(2048 + len(header.Expected) + len(header.Options.Compare))
	pool := s.memoryBudgetPool()
	_, limit := pool.Usage()
	credit, ok := pool.TryReserveFloor(nil, cost, min(limit/8, 1<<20))
	if !ok {
		return nil, fail(503, "replica metadata memory budget busy; retry")
	}
	spool := &replicaSpool{length: header.Length, credit: credit}

	if header.Opcode == 4 || header.Opcode == 5 {
		return spool, nil
	}
	opts := header.Options
	opts.DeferPayloadPreconditions = true
	opts.UseGuaranteed = false
	opts.GuaranteedAllowance = 0
	key, device := header.Request.Key, client.ID(store.Identity().VolumeID)
	opts.PayloadAllowance = func(current []volume.BucketStorage) uint64 {
		return subtractCapacity(s.bucketVolumeGuarantee(client.ID(key.Bucket), device, current), s.importReserved(client.ID(key.Bucket), device))
	}
	if header.Opcode == 7 || header.OwnerOperation != 0 {
		if header.Snapshot == nil {
			spool.Close()
			return nil, client.ErrProtocol
		}
		reservation, err := store.BeginImport(key, *header.Snapshot, opts, nil)
		if err != nil {
			spool.Close()
			return nil, err
		}
		spool.snapshot = &replicaSnapshotPayload{reservation: reservation}
		if header.OwnerOperation != 0 {
			spool.digest = sha256.New()
		}
		return spool, nil
	}
	var err error
	spool.payload, err = store.BeginPayload(key, volume.PayloadOperation(header.Opcode), header.Offset, header.Length, opts, header.Expected, nil)
	if err != nil {
		spool.Close()
		return nil, err
	}
	return spool, nil
}
