// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"hash/maphash"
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
	if len(raw) == 16+32+8+16 {
		boot := d.ID()
		if d.Done() != nil {
			return nil, client.ErrProtocol
		}
		row, ok := s.placement.Load().lookup(id, client.ObjectID(object))
		if !ok || row.OwnerEpoch != epoch || len(row.Locations) == 0 || row.Locations[0].Node != s.scopes.node || s.storageWarming.Load() {
			return nil, errControlConflict
		}
		for _, loc := range requiredLocations(row.Locations) {
			if loc.Node != actor || loc.Role != 1 {
				continue
			}
			s.durability.mu.Lock()
			defer s.durability.mu.Unlock()
			if !s.replicas.validBase(volume.Key{Bucket: volume.ID(id), Object: object}, epoch, client.ID{}) || s.replicas.reserving.Load() != 0 {
				return nil, errControlConflict
			}
			if b := s.durability.buckets[volume.ID(id)]; b != nil {
				if len(b.deliveries) != 0 {
					return nil, errControlConflict
				}
				for ref := range b.peers {
					if ref.disk == loc.Volume && ref.node == actor && ref.boot != boot {
						return nil, errControlConflict
					}
				}
			}
			return []byte{1}, nil
		}
		return nil, errControlConflict
	}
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

type replicaBoot struct {
	id      client.ID
	changed bool
}

// A running follower can be ahead of an owner that lost buffered writes.
// Invalidate only that owner's proofs on a process change, not on reconnect.
func (s *Server) notePeerBoot(node, boot client.ID) {
	r := s.replicas
	if r == nil || boot == (client.ID{}) {
		return
	}
	v, _ := r.boots.LoadOrStore(node, replicaBoot{id: boot})
	if v.(replicaBoot).id != boot {
		r.boots.Store(node, replicaBoot{id: boot, changed: true})
		r.changedBoot.Store(true)
	}
}

func (r *replicaManager) changedOwner(node client.ID, restored bool) client.ID {
	if r.changedBoot.Load() || restored {
		if v, ok := r.boots.Load(node); ok && (v.(replicaBoot).changed || restored) {
			return v.(replicaBoot).id
		}
	}
	return client.ID{}
}

// A reboot loses volatile invalidations. Ask once per key and
// placement epoch before serving a previously mounted required copy. New
// invalidations on this boot take effect before the owner can acknowledge.
func (b *Bucket) admitRestartedCopy(ctx context.Context, p principal, permission BucketPermissions, key volume.Key) error {
	s := b.server
	r := s.replicas
	restored := s.recheckFollowers[key.Bucket]
	if r == nil || s.scopes == nil || !s.recheckReplicas && !restored && !r.changedBoot.Load() {
		return nil
	}
	image := s.placement.Load()
	if image == nil {
		return nil
	}
	row, ok := image.lookup(client.ID(key.Bucket), client.ObjectID(key.Object))
	if !ok || len(row.Locations) < 2 || row.Locations[0].Node == s.scopes.node {
		return nil
	}
	for _, loc := range requiredLocations(row.Locations) {
		if loc.Node != s.scopes.node || loc.Role != 1 {
			continue
		}
		boot := r.changedOwner(row.Locations[0].Node, restored)
		// A restored local epoch cannot attest to the remote owner.
		// Before its first handshake no boot-bound evidence exists.
		if (!restored || boot != (client.ID{})) && r.validBase(key, row.OwnerEpoch, boot) {
			return nil
		}
		if _, err := b.authorize(p, permission); err != nil {
			return err
		}
		e := client.Encoder{}
		e.ID(client.ID(key.Bucket))
		e.B = append(e.B, key.Object[:]...)
		e.U64(row.OwnerEpoch)
		e.ID(s.boot)
		body, err := r.call(ctx, row.Locations[0].Node, peerReadCopy, e.B)
		if err == nil && len(body) == 1 && body[0] == 1 && image == s.placement.Load() && boot == r.changedOwner(row.Locations[0].Node, restored) {
			r.rememberBase(key, row.OwnerEpoch, boot)
			return nil
		}
		patch, ok := s.routingPatch(key.Bucket, key.Object)
		if !ok {
			return errControlConflict
		}
		return &objectRedirect{patch: patch, temporary: true}
	}
	return nil
}

// Namespace generations can repeat across writes. After a cold start only
// cache positive evidence for the exact key. Eviction just forces a new proof.
type replicaBase struct {
	key   volume.Key
	epoch uint64
	boot  client.ID
}

func (r *replicaManager) validBase(key volume.Key, epoch uint64, boot client.ID) bool {
	if !r.server.recheckReplicas && boot == (client.ID{}) {
		return true
	}
	p := r.cold[maphash.Comparable(r.seed, key)%uint64(len(r.cold))].Load()
	return p != nil && p.key == key && p.epoch == epoch && p.boot == boot
}
func (r *replicaManager) rememberBase(key volume.Key, epoch uint64, boot client.ID) {
	if r.server.recheckReplicas || boot != (client.ID{}) {
		r.cold[maphash.Comparable(r.seed, key)%uint64(len(r.cold))].Store(&replicaBase{key, epoch, boot})
	}
}
