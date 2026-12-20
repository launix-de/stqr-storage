// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"slices"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func cloneTopologyChanged(before, after []BucketDescription) bool {
	peers := make(map[string][]BucketClonePeer, len(before))
	for _, d := range before {
		peers[d.ID] = d.ClonePeers
	}
	for _, d := range after {
		if !slices.Equal(peers[d.ID], d.ClonePeers) {
			return true
		}
		delete(peers, d.ID)
	}
	for _, edges := range peers {
		if len(edges) > 0 {
			return true
		}
	}
	return false
}
func (b *Bucket) plannedCowUsage(view *systemView) (uint64, error) {
	graph, err := cowGraphDescriptions(view.descriptions)
	if err != nil {
		return 0, err
	}
	var total uint64
	var after *volume.ObjectID
	for {
		records, next, more, err := b.server.cowGraphPage(b.server.ctx, b.ID(), after, 128, true, graph, view.placement, view.descriptions)
		if err != nil {
			return 0, err
		}
		for _, record := range records {
			if record.Info.Length > ^uint64(0)-total {
				return 0, volume.ErrRange
			}
			total += record.Info.Length
		}
		if !more {
			return total, nil
		}
		after = &next
	}
}

func cloneQuotaCheckpointNeeded(before, after []BucketDescription) bool {
	if !cloneTopologyChanged(before, after) {
		return false
	}
	for _, d := range after {
		if !d.DeletionComplete && !quotaPolicy(d).Limits.Unlimited {
			return true
		}
	}
	return false
}

// cloneUsageSource recognizes only the first edge of an empty destination.
// cloneCow verified its physical emptiness after both endpoints were covered
// by this ALL round. Local logical counts transfer only across equal primary
// partitions, including when the source itself inherits from another bucket.
func (b *Bucket) cloneUsageSource(view *systemView, d BucketDescription) *Bucket {
	s := b.server
	if s.controller == nil || len(b.storageDescription().ClonePeers) != 0 || len(d.ClonePeers) != 1 {
		return nil
	}
	edge := d.ClonePeers[0]
	if edge.Direction != "parent" || !slices.ContainsFunc(d.Receipts, func(r BucketReceipt) bool {
		return r.ID == edge.Link && r.Opcode == client.BucketClone && r.Status == 200 && !r.Running
	}) {
		return nil
	}
	id, err := bucketID(edge.Bucket)
	if err != nil {
		return nil
	}
	l := s.control.ledger
	l.mu.Lock()
	slot := l.slot
	ok := slot != nil && slot.Claim.Exclusion == nil && hasControlNode(slot.Claim.FrozenBuckets, client.ID(id)) && hasControlNode(slot.Claim.FrozenBuckets, client.ID(b.ID()))
	l.mu.Unlock()
	if !ok {
		return nil
	}
	source, err := s.Bucket(id)
	if err != nil {
		return nil
	}
	before := s.placement.Load().bucketEntries(client.ID(id))
	after := view.placement.bucketEntries(client.ID(b.ID()))
	if !sameClonePrimaries(before, after) {
		return nil
	}
	return source
}

func sameClonePrimaries(a, b []client.RangeEntry) bool {
	return stablePrimaryCoverage(a, client.ID{}) && stablePrimaryCoverage(b, client.ID{}) &&
		slices.EqualFunc(a, b, func(x, y client.RangeEntry) bool {
			return x.Start == y.Start && x.PrefixBits == y.PrefixBits && x.Locations[0].Node == y.Locations[0].Node
		})
}
