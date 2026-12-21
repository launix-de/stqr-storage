// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// handoffLogicalUsage is used only by a final, source-fenced ownership handoff.
// Native snapshot lengths count own records, not the visible inherited COW view.
// Enumerate only the moving prefix's metadata; never materialize inherited data.
// The same source fence also rejects COW preservation into this prefix, so an
// ancestor cannot change its inherited contents while this cut is measured.
func (r *rangeManager) handoffLogicalUsage(ctx context.Context, p rangePlan, physical uint64) (uint64, error) {
	if p.ReplicaAdd || p.ReplicaRemove || p.ReplicaRelocate || p.PolicyOnly || p.Source == p.Target {
		return physical, nil
	}
	b, err := r.server.Bucket(volume.ID(p.Before.Bucket))
	if err != nil {
		return 0, err
	}
	d := b.storageDescription()
	if len(d.ClonePeers) == 0 || !r.server.requiresUserQuotaLogicalHandoff(d) {
		return physical, nil
	}
	return r.server.cowLogicalPrefixUsage(ctx, b.ID(), p.Moving.Start, p.Moving.PrefixBits)
}

// Finite account quotas are activated by ALL with UserQuotaSet capability on
// every member. Without that committed domain retain the legacy READY meaning;
// an unlimited prefix alone must not change mixed-version handoff semantics.
func (s *Server) requiresUserQuotaLogicalHandoff(d BucketDescription) bool {
	if d.PrefixOwnerID == "" || d.State == BucketDeleting || d.DeletionComplete {
		return false
	}
	a := findQuota(s.currentSystem.Load(), userQuotaDomain(d.PrefixOwnerID))
	return a != nil && a.Accounting == userQuotaAccounting
}

func (s *Server) cowLogicalPrefixUsage(ctx context.Context, bucket volume.ID, start client.ObjectID, bits uint16) (uint64, error) {
	end, _, err := client.RangeEnd(start, bits)
	if err != nil {
		return 0, err
	}
	// Inventory cursors are exclusive. Seek directly to the predecessor instead
	// of walking unrelated lower ranges; nil includes the all-zero object ID.
	var after *volume.ObjectID
	if start != (client.ObjectID{}) {
		prev := volume.ObjectID(start)
		for i := len(prev) - 1; i >= 0; i-- {
			prev[i]--
			if prev[i] != 255 {
				break
			}
		}
		after = &prev
	}
	return s.cowUsage(ctx, bucket, after, volume.ObjectID(end), false, nil)
}
