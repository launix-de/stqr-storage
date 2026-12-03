// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"errors"
	"math"

	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

// Description bytes are immutable and prepared before this local publication
// cut. The catalog CAS and its RAM callback share a complete mask; revoking an
// ACL cannot expose a new description while an old cached capability starts.
func (c *BucketCatalog) publishCandidate(candidate BucketDescription, previous *BucketDescription, descriptions []BucketDescription, before, list []byte) error {
	key := BucketCatalogKey()
	var mask stripelock.Set
	mask.Add(stripelock.Object(key.Bucket, key.Object), true)
	id, err := bucketID(candidate.ID)
	if err != nil {
		return err
	}
	mask.Add(stripelock.Identity(id[:]), true)
	for _, grant := range candidate.Grants {
		actor, err := bucketID(grant.UserID)
		if err != nil {
			return err
		}
		mask.Add(stripelock.Identity(actor[:]), false)
	}
	if candidate.PrefixOwnerID != "" {
		owner, err := bucketID(candidate.PrefixOwnerID)
		if err != nil {
			return err
		}
		mask.Add(stripelock.Identity(owner[:]), false)
	}
	if previous == nil || !sameCOWTopology(*previous, candidate) {
		after := append([]BucketDescription(nil), descriptions...)
		found := false
		for i := range after {
			if after[i].ID == candidate.ID {
				after[i], found = candidate, true
				break
			}
		}
		if !found {
			after = append(after, candidate)
		}
		if err := addCOWPublicationIdentities(&mask, descriptions, after); err != nil {
			return err
		}
	}
	for {
		guard := stripelock.Acquire(mask)
		h, acquired, err := c.admin.TryOpenGuarded(true, guard)
		if err == nil && acquired {
			_, err = h.CAS(key, 0, before, list, volume.Options{WholeObject: true})
			h.Close()
			if err == nil && c.onSave != nil {
				c.onSave(cloneBucketDescription(candidate))
			}
		}
		guard.Close()
		if err == nil && acquired {
			return nil
		}
		var published *volume.PublicationError
		if errors.As(err, &published) || errors.Is(err, volume.ErrRecovery) {
			return err
		}
		var required *volume.StripeRequirementsError
		if errors.As(err, &required) {
			for _, index := range required.Writes {
				mask.Add(index, true)
			}
			continue
		}
		if errors.Is(err, volume.ErrFull) {
			size := c.admin.Size()
			if size > math.MaxInt64/2 {
				return err
			}
			if growErr := c.admin.Grow(int64(size * 2)); growErr != nil {
				return errors.Join(err, growErr)
			}
			continue
		}
		if err != nil && !errors.Is(err, volume.ErrBusy) {
			return err
		}
		// Native maintenance/metadata contention is waited outside every stripe.
		wait, waitErr := c.admin.Open(true)
		if waitErr != nil {
			return waitErr
		}
		wait.Close()
	}
}
