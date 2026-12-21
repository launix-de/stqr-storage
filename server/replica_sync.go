// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"maps"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

const peerReplicaSync uint16 = 0x10a5

type replicaDisk struct{ node, boot, disk client.ID }

func (s *Server) replicaMark(bucket volume.ID, v *volume.Volume, h *volume.Handle, accepted bool) ([]byte, error) {
	if !accepted {
		return nil, nil
	}
	g, err := h.Generation()
	if err != nil {
		return nil, err
	}
	// This node may be asked to retire a COW dependency independently
	// of the primary's client Sync. Include this copy in the local cut.
	s.recordAccepted(bucket, v, g)
	return (client.CommitMark{Boot: s.boot, Sequence: g}).MarshalBinary(), nil
}

// Keep one dirty generation per participating volume, independent of the
// number of writes. A later owner or restarted peer cannot attest this cut.
func (s *Server) noteReplica(bucket volume.ID, loc client.Location, raw []byte) error {
	mark, err := client.DecodeCommitMark(raw)
	if err != nil {
		return err
	}
	ref := replicaDisk{loc.Node, mark.Boot, loc.Volume}
	g := mark.Sequence
	s.durability.mu.Lock()
	defer s.durability.mu.Unlock()
	b := s.durability.bucket(bucket)
	if b.peers == nil {
		b.peers = map[replicaDisk]uint64{}
	}
	b.peers[ref] = max(g, b.peers[ref])
	return nil
}
func (s *Server) syncReplicas(ctx context.Context, bucket volume.ID) error {
	s.durability.mu.Lock()
	b := s.durability.buckets[bucket]
	if b == nil || len(b.peers) == 0 {
		s.durability.mu.Unlock()
		return nil
	}
	pending := maps.Clone(b.peers)
	s.durability.mu.Unlock()
	for ref, g := range pending {
		e := client.Encoder{}
		e.ID(ref.boot)
		e.ID(ref.disk)
		e.U64(g)
		if _, err := s.replicas.call(ctx, ref.node, peerReplicaSync, e.B); err != nil {
			return err
		}
		s.durability.mu.Lock()
		if b.peers[ref] == g {
			delete(b.peers, ref)
		}
		s.durability.mu.Unlock()
	}
	return nil
}
func (s *Server) checkpointReplica(body []byte, actor client.ID) error {
	d := client.Decoder{B: body}
	boot, id, g := d.ID(), d.ID(), d.U64()
	if d.Done() != nil || g == 0 {
		return client.ErrProtocol
	}
	view := s.currentSystem.Load()
	if view == nil || !hasControlNode(membershipIDs(view.manifest.Membership), actor) {
		return ErrBucketForbidden
	}
	if boot != s.boot {
		return fail(410, "replica restarted before sync")
	}
	s.mu.RLock()
	v := s.volumes[id.String()]
	s.mu.RUnlock()
	if v == nil || g > v.store.Header().Generation {
		return fail(503, "replica checkpoint unavailable")
	}
	return v.store.CheckpointThrough(g)
}
