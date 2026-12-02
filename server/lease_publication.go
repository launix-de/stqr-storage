// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"encoding/json"
	"errors"

	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

// Lease fan-out happens outside this local identity cut. A newly exclusive
// lease first drains all local payload publications and then checks their
// retained replica evidence. The mirror and cached lease are published under
// that SAME mask, so no old permission slips between persistence and RAM.
func (s *Server) publishLeaseRecord(b *Bucket, lease bucketLease, publish func()) error {
	raw, err := json.Marshal(lease)
	if err != nil {
		return err
	}
	key := systemKey(leaseName(lease.Bucket))
	var mask stripelock.Set
	mask.Add(stripelock.Identity(lease.Bucket[:]), true)
	mask.Add(stripelock.Object(key.Bucket, key.Object), true)
	if lease.User != "" {
		actor, err := bucketID(lease.User)
		if err != nil {
			return err
		}
		mask.Add(stripelock.Identity(actor[:]), false)
	}
	for {
		guard := stripelock.Acquire(mask)
		prior := s.leaseRecord(b)
		if !lease.Released && (prior == nil || prior.Released || prior.Token != lease.Token) {
			err = s.checkPendingReplicas(func(key volume.Key) bool { return key.Bucket == lease.Bucket })
		}
		if err == nil {
			err = s.metadataWriteAndPublishGuarded(guard, func(h *volume.Handle) error {
				_, e := h.Put(key, raw, volume.Options{})
				return e
			}, publish)
		}
		var published *volume.PublicationError
		if errors.As(err, &published) || errors.Is(err, volume.ErrRecovery) {
			// The lease mirror may already be visible/durable. Preserve its
			// exclusion promise even though this request cannot be confirmed.
			// An uncertain release instead retains the prior conservative fence.
			if !lease.Released {
				publish()
			}
			guard.Close()
			return err
		}
		guard.Close()
		var required *volume.StripeRequirementsError
		if errors.As(err, &required) {
			for _, index := range required.Writes {
				mask.Add(index, true)
			}
			err = nil
			continue
		}
		var mirror *systemMirrorWait
		if errors.As(err, &mirror) {
			mirror.wait()
			err = nil
			continue
		}
		var wait *authorityWait
		if errors.As(err, &wait) {
			if err = wait.wait(s.ctx); err != nil {
				return err
			}
			continue
		}
		var grow *metadataGrowthRequired
		if errors.As(err, &grow) {
			if err = s.growMetadataStore(grow.store); err != nil {
				return err
			}
			continue
		}
		return err
	}
}
