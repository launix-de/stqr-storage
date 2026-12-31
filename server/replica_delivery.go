// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// The pending-key index owns the bytes and orders later writes. Only the
// completion signal and local cut live in RAM. Re-open finds the same work.
type replicaDelivery struct {
	store      *volume.Volume
	generation uint64
	done       chan struct{}
}

type deliveryContextKey struct{}
type deliveryMark struct {
	store         *volume.Volume
	local, remote uint64
}

func deliveryHeader(record volume.ReplicaRecord) replicaHeader {
	op := record.Operation()
	if op == 1 {
		op = 0
	}
	return replicaHeader{Deferred: true, Opcode: 1, OwnerOperation: op, Request: record.Request, Binding: record.Binding, Length: record.Request.Result.Info.Length,
		Options: volume.Options{Accepted: true, RequestID: record.Request.ID, Generation: record.Request.Result.Info.Generation}}
}

func (r *replicaManager) startDelivery(v *volume.Volume, record volume.ReplicaRecord, entry client.RangeEntry, g uint64, header replicaHeader) {
	s := r.server
	request := record.Request
	d := &s.durability
	d.mu.Lock()
	b := d.bucket(request.Key.Bucket)
	if b.deliveries == nil {
		b.deliveries = make(map[volume.ID]*replicaDelivery)
	}
	if b.deliveries[request.ID] != nil {
		d.mu.Unlock()
		return
	}
	job := &replicaDelivery{v, g, make(chan struct{})}
	b.deliveries[request.ID] = job
	d.mu.Unlock()
	base := context.WithValue(s.ctx, deliveryContextKey{}, job)
	s.workers.Add(1)
	go func() {
		defer s.workers.Done()
		for attempt := 0; s.ctx.Err() == nil; attempt++ {
			if attempt > 0 {
				select {
				case <-s.ctx.Done():
					return
				case <-time.After(min(time.Second, time.Millisecond<<min(attempt, 10))):
				}
			}
			if s.forceFrozen() {
				continue
			}
			ctx, cancel := context.WithTimeout(base, 10*time.Second)
			err := r.deliver(ctx, entry, record, v, header, attempt == 0 && !record.NeedsDelivery)
			cancel()
			if err != nil {
				continue
			}
			r.rememberBase(request.Key, record.Binding.Epoch, client.ID{})
			d.mu.Lock()
			delete(b.deliveries, request.ID)
			close(job.done)
			d.mu.Unlock()
			if !record.IsAppend() {
				r.resolveLater(v, request.ID)
			}
			return
		}
	}()
}

func (r *replicaManager) deliver(ctx context.Context, entry client.RangeEntry, record volume.ReplicaRecord, v *volume.Volume, header replicaHeader, reserved bool) error {
	key := record.Request.Key
	row, ok := r.server.replicaEntry(key, &record.Binding)
	if !ok || row.OwnerEpoch != record.Binding.Epoch || replicaSetHash(key.Bucket, row) != record.Binding.SetHash || row.Locations[0].Node != r.server.control.ledger.node {
		return errControlConflict
	}
	pin, err := v.PinRead(key, 0, record.Request.Result.Info.Length, nil)
	if err != nil {
		return err
	}
	if pin.Info() != record.Request.Result.Info {
		pin.Close()
		return volume.ErrPrecondition
	}
	if record.NeedsDelivery && header.OwnerOperation != 0 {
		err = errReplicaBase
	} else {
		err = r.sendPrepare(ctx, entry, header, io.NewSectionReader(pin, int64(header.Offset), int64(header.Length)), reserved)
	}
	if errors.Is(err, errReplicaBase) {
		header.Deferred = false
		err = r.prepareImage(ctx, entry, &header, pin)
		if err == nil {
			err = r.commitPeers(ctx, entry, header)
		}
	}
	pin.Close()
	if err != nil {
		return err
	}
	h, err := v.Open(true)
	if err != nil {
		return err
	}
	defer h.Close()
	return h.FinishDelivery(record.Request.ID, record.Binding)
}

// Wait only for transfers inside this cut. Their remote generation marks
// become available after publication, so include them before flushing.
func (s *Server) awaitDeliveries(ctx context.Context, bucket volume.ID, local map[*volume.Volume]uint64, peers map[replicaDisk]uint64) error {
	d := &s.durability
	d.mu.Lock()
	b := d.buckets[bucket]
	if b == nil || b.deliveries == nil {
		d.mu.Unlock()
		return nil
	}
	var waits []chan struct{}
	for _, job := range b.deliveries {
		if g, ok := local[job.store]; ok && g >= job.generation {
			waits = append(waits, job.done)
		}
	}
	d.mu.Unlock()
	for _, done := range waits {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		case <-s.ctx.Done():
			return context.Canceled
		}
	}
	d.mu.Lock()
	for ref, marks := range b.delivered {
		for _, mark := range marks {
			if local[mark.store] >= mark.local {
				peers[ref] = max(peers[ref], mark.remote)
			}
		}
	}
	d.mu.Unlock()
	return nil
}
