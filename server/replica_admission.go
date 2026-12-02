// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Only local native transitions belong here. Callers perform all peer waits
// before/after this phase; durable pending evidence owns the intervening order.
func (r *replicaManager) withLocalAdmission(ctx context.Context, store *volume.Volume, record volume.ReplicaRecord, apply func(*volume.Handle) error) error {
	s := r.server
	b, err := s.Bucket(record.Request.Key.Bucket)
	if err != nil {
		return err
	}
	var retry objectAdmissionRetry
	for {
		admission, err := acquireObjectAdmission(ctx, b, principal{cowInternal: true}, record.Request.Key.Object, record.Request.ID, true, &retry)
		if err != nil {
			return err
		}
		err = func() error {
			if s.forceFrozen() {
				return fail(503, "replica transition is frozen for explicit exclusion")
			}
			entry, known := s.placement.Load().lookup(client.ID(record.Request.Key.Bucket), client.ObjectID(record.Request.Key.Object))
			if !known || entry.OwnerEpoch != record.Binding.Epoch || replicaSetHash(record.Request.Key.Bucket, entry) != record.Binding.SetHash {
				return fail(503, "replica authority changed; retry")
			}
			if err := s.checkObjectAuthorityReady(record.Request.Key); err != nil {
				return err
			}
			h, acquired, err := store.TryOpenGuarded(true, admission.guard)
			if err != nil {
				return err
			}
			if !acquired {
				return &metadataAdmissionWait{volume: store}
			}
			defer h.Close()
			return apply(h)
		}()
		admission.Close()
		if retry.include(err) {
			continue
		}
		var metadata *metadataAdmissionWait
		if errors.As(err, &metadata) {
			wait, e := s.waitUserMetadata(ctx, metadata.volume)
			if e != nil {
				return e
			}
			wait.Close()
			continue
		}
		return err
	}
}

func (r *replicaManager) finishDecidedLocally(ctx context.Context, store *volume.Volume, record volume.ReplicaRecord) error {
	s := r.server
	return r.withLocalAdmission(ctx, store, record, func(h *volume.Handle) (err error) {
		current, known, err := h.ReplicaStatus(record.Request.ID)
		if err != nil {
			return err
		}
		if !known || current.Binding != record.Binding || current.Request != record.Request {
			return volume.ErrPrecondition
		}
		if current.State == volume.ReplicaAborted {
			if err = h.FinishReplicaAbort(record.Request.ID, record.Binding); err == nil {
				s.finishPendingMutationQuota(record.Request.ID, record.Request.Key, volume.Info{}, volume.ErrPrecondition)
			}
			return err
		}
		if current.State == volume.ReplicaPublished {
			s.finishPendingMutationQuota(record.Request.ID, record.Request.Key, current.Request.Result.Info, nil)
			return nil
		}
		if current.State != volume.ReplicaDecided {
			return volume.ErrPrecondition
		}
		ticket, err := s.reservePhysicalQuotaTicket(store.Identity().VolumeID)
		if err != nil {
			return err
		}
		defer func() { s.finishPhysicalQuotaTicket(ticket, err) }()
		s.noteBucketUsagePublication(record.Request.Key.Bucket)
		result, err := h.PublishReplicaWithOptions(record.Request.ID, record.Binding, volume.Options{AdmissionTag: ticket.tag})
		if err != nil {
			return err
		}
		if !current.IsSnapshot() {
			s.objectSubscriptions.publish(record.Request.Key, result.Info, h, store)
		}
		if !s.finishPendingMutationQuota(record.Request.ID, record.Request.Key, result.Info, nil) {
			if b, e := s.Bucket(record.Request.Key.Bucket); e == nil && !s.applyUserQuotaReplicaPublication(b, current, result.Info) {
				b.usage.mu.Lock()
				b.usage.invalidate()
				b.usage.mu.Unlock()
			}
		}
		return nil
	})
}
