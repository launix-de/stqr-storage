// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"sync/atomic"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

const peerReadCopy uint16 = 0x10a6
const readCopy uint32 = 1 << 31

// The last location may cache an immutable snapshot. It is never a
// durability witness, a failover candidate or a source for another copy.
func hasReadCopy(l []client.Location) bool {
	return len(l) > 1 && l[len(l)-1].Flags&readCopy != 0
}
func requiredLocations(l []client.Location) []client.Location {
	if hasReadCopy(l) {
		return l[:len(l)-1]
	}
	return l
}

// A bounded dirty bitmap lives only at the primary. Collisions cause an
// extra redirect. Missing proof (including restart) always redirects.
// Invalidation precedes local publication and needs no peer acknowledgement.
type readCopyProof struct {
	epoch uint64
	dirty [64]atomic.Uint64
}

func (p *readCopyProof) bit(id volume.ObjectID) (*atomic.Uint64, uint64) {
	return &p.dirty[id[30]&63], 1 << (id[31] & 63)
}
func proofScope(bucket client.ID, row client.RangeEntry) rangeMetricKey {
	return rangeMetricKey{bucket, row.Start, row.PrefixBits}
}
func (s *Server) dirtyReadCopy(key volume.Key, row client.RangeEntry) {
	if p, ok := s.scopes.readCopies.Load(proofScope(client.ID(key.Bucket), row)); ok {
		word, mask := p.(*readCopyProof).bit(key.Object)
		word.Or(mask)
	}
}
func (s *Server) validateReadCopy(raw []byte, actor client.ID) ([]byte, error) {
	d := client.Decoder{B: raw}
	id := d.ID()
	var object volume.ObjectID
	copy(object[:], d.Take(len(object)))
	epoch := d.U64()
	if d.Done() != nil {
		return nil, client.ErrProtocol
	}
	row, ok := s.placement.Load().lookup(id, client.ObjectID(object))
	if !ok || !hasReadCopy(row.Locations) || row.Locations[0].Node != s.scopes.node || row.Locations[len(row.Locations)-1].Node != actor || row.OwnerEpoch != epoch {
		return nil, errControlConflict
	}
	v, ok := s.scopes.readCopies.Load(proofScope(id, row))
	if !ok {
		return nil, errControlConflict
	}
	proof := v.(*readCopyProof)
	word, mask := proof.bit(object)
	if proof.epoch != epoch || word.Load()&mask != 0 {
		return nil, errControlConflict
	}
	return []byte{1}, nil
}

// Ask only about the snapshot epoch, after dropping local admission. Never
// expose an unverified value, precondition failure or negative lookup.
func (b *Bucket) verifyReadCopy(ctx context.Context, id volume.ObjectID, image *placementImage) error {
	s := b.server
	if s == nil || s.scopes == nil {
		return nil
	}
	current := s.placement.Load()
	if image != current && current != nil && current.hasReadCopies {
		return fail(503, "read placement changed")
	}
	if image == nil || !image.hasReadCopies {
		return nil
	}
	row, ok := image.lookup(client.ID(b.ID()), client.ObjectID(id))
	if !ok || !hasReadCopy(row.Locations) || row.Locations[len(row.Locations)-1].Node != s.scopes.node {
		return nil
	}
	e := client.Encoder{}
	e.ID(client.ID(b.ID()))
	e.B = append(e.B, id[:]...)
	e.U64(row.OwnerEpoch)
	data, err := s.replicas.call(ctx, row.Locations[0].Node, peerReadCopy, e.B)
	if err == nil && len(data) == 1 && data[0] == 1 && image == s.placement.Load() {
		return nil
	}
	patch, ok := s.routingPatch(b.ID(), id)
	if !ok {
		return errControlConflict
	}
	patch.Entries[0].Locations = requiredLocations(patch.Entries[0].Locations)
	return &objectRedirect{patch: patch, temporary: true}
}
