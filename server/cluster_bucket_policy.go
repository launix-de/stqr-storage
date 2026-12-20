// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func samePlacementPolicy(before, after BucketPolicy) bool {
	after.Version = before.Version
	after.Limits = before.Limits
	return before == after
}
func (c *clusterController) finishBucketPolicies(ctx context.Context) {
	s := c.server
	l := c.coordinator.ledger
	l.mu.Lock()
	members := membershipIDs(l.current.Membership)
	busy := l.slot != nil || l.request != nil
	l.mu.Unlock()
	if busy || len(members) == 0 || members[0] != l.node {
		return
	}
	for _, description := range s.bucketSnapshots() {
		if description.DesiredPolicy == nil || description.State == BucketDeleting || len(description.ClonePeers) > 0 {
			continue
		}
		id, _ := bucketID(description.ID)
		status := s.bucketReplicationStatus(client.ID(id))
		if status == nil || status.Ranges == 0 || status.MinimumCopies == 0 {
			continue
		}
		if description.Policy.PlacementGroup != "" {
			if !s.policyRangesReady(id, description.DesiredPolicy.Version) {
				continue
			}
		} else if !samePlacementPolicy(description.Policy, *description.DesiredPolicy) && !s.replicaPolicyInPlace(description) {
			if err := s.scopes.syncGlobalArchives(ctx); err != nil {
				return
			}
			id, err := bucketID(description.ID)
			if err != nil {
				return
			}
			if !s.policyRangesReady(id, description.DesiredPolicy.Version) {
				continue
			}
		}
		bucket, err := bucketID(description.ID)
		if err != nil {
			return
		}
		_, _, _ = c.changeScoped(ctx, nil, func() (*adminDraft, error) {
			b, err := s.Bucket(bucket)
			if err != nil {
				return nil, err
			}
			expected := b.Describe()
			if expected.DesiredPolicy == nil {
				return nil, errControlConflict
			}
			request := c.coordinator.requestSnapshot()
			if request == nil {
				return nil, errControlConflict
			}
			if expected.Policy.PlacementGroup != "" && !s.policyRangesReady(bucket, expected.DesiredPolicy.Version) {
				return nil, errControlConflict
			}

			s.opMu.Lock()
			preview, err := s.newAdminPreview()
			s.opMu.Unlock()
			if err != nil {
				return nil, err
			}
			draft := &adminDraft{server: preview, status: 200}
			complete := false
			defer func() {
				if !complete {
					draft.close()
				}
			}()
			local, err := preview.Bucket(bucket)
			if err != nil {
				return nil, err
			}
			next := local.Describe()
			if next.Revision != expected.Revision || next.DesiredPolicy == nil {
				return nil, errControlConflict
			}
			next.Policy = *next.DesiredPolicy
			next.DesiredPolicy = nil
			for i := range next.Receipts {
				if next.Receipts[i].Running {
					next.Receipts[i].Running = false
					next.Receipts[i].Status = 200
				}
			}
			if _, err := preview.buckets.Save(next, next.Revision); err != nil {
				return nil, err
			}
			complete = true
			return draft, nil
		}, nil, nil, []client.ID{client.ID(bucket)})
		return
	}
}

func (s *Server) policyRangesReady(bucket volume.ID, version uint64) bool {
	image := s.placement.Load()
	if image == nil {
		return false
	}
	counters, ok := image.counters[client.ID(bucket)]
	return ok && len(counters.versions) == 1 && counters.versions[version] > 0
}
