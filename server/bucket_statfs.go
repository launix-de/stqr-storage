// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func (s *Server) executeBucketStatFS(ctx context.Context, m client.Message, p principal) ([]byte, error) {
	d := client.Decoder{B: m.Body}
	id := volume.ID(d.ID())
	if d.Done() != nil {
		return nil, fail(400, "invalid bucket space request")
	}
	b, err := s.Bucket(id)
	if err != nil {
		return nil, err
	}
	desc, err := b.authorize(p, BucketRead|BucketWrite|BucketAppend|BucketDelete)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.bucketAwaitingRecovery(client.ID(id)) {
		return nil, fail(503, "bucket has unavailable recovery ranges")
	}
	accounts := s.accounts.Load()
	ownerQuota := int64(-1)
	if desc.PrefixOwnerID != "" {
		owner, err := s.findAccountID(desc.PrefixOwnerID)
		if err != nil {
			return nil, fail(503, "user quota owner unavailable")
		}
		ownerQuota = owner.PrefixQuota
	}
	// An unlimited COW view may inherit millions of objects without owning
	// their records. Without a finite account quota, POSIX filesystem space can
	// report its physical storage pool directly. Finite quota headroom requires
	// known logical usage and must never use the physical pool count.
	physicalPool := ownerQuota < 0 && desc.Policy.Limits.Unlimited && len(desc.ClonePeers) > 0
	if ownerQuota < 0 && desc.Policy.Limits.Unlimited && !physicalPool {
		// Preserve known logical occupancy; a cold unlimited probe can use its
		// physical pool immediately without scheduling a namespace census.
		_, usageErr := b.observedLogicalUsageMode(false)
		physicalPool = usageErr != nil
	}
	// Account quotas charge logical bytes, so the displayed bucket usage must
	// also be logical even if this bucket's own policy charges physical bytes.
	policy := desc.Policy
	if ownerQuota >= 0 {
		policy.Limits.Accounting = "logical"
	}
	c, err := s.quotaCapacitySnapshotMode(ctx, id, uint8(bucketClass(desc.Policy)), principal{}, true, physicalPool, policy)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Policy changes during a probe must not return a snapshot with a stale limit.
	if b.Describe().Revision != desc.Revision || s.accounts.Load() != accounts {
		return nil, fail(503, "bucket configuration changed during capacity measurement")
	}
	free := c.Available
	quota := desc.Policy.Limits.Absolute
	limited := !desc.Policy.Limits.Unlimited
	if !desc.Policy.Limits.Unlimited {
		free = min(free, subtractCapacity(quota, c.Used))
	}
	if ownerQuota >= 0 {
		used, err := s.userQuotaCommittedAndPending(desc.PrefixOwnerID)
		if err != nil {
			return nil, err
		}
		if s.accounts.Load() != accounts {
			return nil, fail(503, "user quota changed during capacity measurement")
		}
		remaining := subtractCapacity(uint64(ownerQuota), used)
		free = min(free, remaining)
		if limited {
			quota = min(quota, addCapacity(c.Used, remaining))
		} else {
			quota = addCapacity(c.Used, remaining)
		}
		limited = true
	}
	// Saturate the aggregate while preserving Total = Used + Free.
	total := addCapacity(c.Used, free)
	free = total - c.Used
	e := client.Encoder{}
	e.U64(c.Used)
	e.U64(total)
	e.U64(free)
	e.U64(free)
	e.U64(quota)
	e.Bool(limited)
	return e.B, nil
}
