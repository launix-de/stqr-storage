// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type objectRedirect struct {
	patch     client.MapPatch
	temporary bool
}

func (e *objectRedirect) status() int {
	if e.temporary {
		return 302
	}
	return 301
}

func (e *objectRedirect) Error() string { return "object belongs to another committed owner" }

func (s *Server) routingPatch(bucket volume.ID, id volume.ObjectID) (client.MapPatch, bool) {
	view := s.currentSystem.Load()
	if view == nil {
		return client.MapPatch{}, false
	}
	entry, ok := s.placement.Load().lookup(client.ID(bucket), client.ObjectID(id))
	if !ok {
		return client.MapPatch{}, false
	}
	end, toEnd, _ := client.RangeEnd(entry.Start, entry.PrefixBits)
	patch := client.MapPatch{Membership: view.manifest.Membership.Epoch, Generation: view.manifest.Generation, Revision: view.manifest.Revision, Bucket: client.ID(bucket), Begin: entry.Start, End: end, ToEnd: toEnd, Entries: []client.RangeEntry{entry}}
	for _, member := range view.manifest.Membership.Members {
		if len(member.Addresses) > 0 {
			patch.Addresses = append(patch.Addresses, client.NodeAddress{Node: member.ID, Addresses: member.Addresses})
		}
	}
	return patch, true
}

func (s *Server) checkObjectOwner(bucket volume.ID, id volume.ObjectID, replicaRead ...bool) error {
	if s.controller == nil {
		return nil
	}
	if s.storageWarming.Load() && s.scopes != nil {
		// The system head may precede a durable source fence. A warmup read
		// cannot treat the old head's location as independent authority.
		release, err := s.scopes.guardSnapshot(bucket, id)
		if err != nil {
			return err
		}
		release()
	}
	var incoming bool
	if s.scopes != nil {
		var err error
		incoming, err = s.scopes.tryIncoming(bucket, id)
		if err != nil {
			return err
		}
	}
	patch, ok := s.objectPatch(bucket, id)
	if !ok {
		return fail(503, "committed placement is not available")
	}
	node := s.control.ledger.node
	if incoming {
		// During import only the committed primary can serve this range.
		// Never read the staging copy, even on a replica-capable request.
		for _, loc := range patch.Entries[0].Locations {
			if loc.Role == 0 && loc.Node != node && loc.Node != (client.ID{}) && patch.Entries[0].State != 4 {
				return &objectRedirect{patch: patch, temporary: true}
			}
		}
		return fail(503, "incoming range has no committed remote primary")
	}
	for _, loc := range patch.Entries[0].Locations {
		if (loc.Role == 0 || len(replicaRead) > 0 && replicaRead[0] && loc.Role == 1) && loc.Node == node {
			if s.authorityPending(bucket, id) {
				return fail(503, "range authority checkpoint is pending")
			}
			if patch.Entries[0].State == 4 {
				return fail(503, "range is waiting for recovered volumes")
			}
			if loc.Volume != (client.ID{}) {
				s.mu.RLock()
				available := s.volumes[loc.Volume.String()] != nil
				s.mu.RUnlock()
				if !available {
					return fail(503, "authoritative volume is unavailable")
				}
			}
			if loc.Volume == (client.ID{}) {
				view := s.currentSystem.Load()
				for _, origin := range view.manifest.VolumeRecoveries {
					if origin.Complete && origin.Before.Bucket == client.ID(bucket) && sameRangeAuthority(origin.After, patch.Entries[0]) {
						for _, id := range origin.Volumes {
							s.mu.RLock()
							available := s.volumes[id.String()] != nil
							s.mu.RUnlock()
							if !available {
								return fail(503, "recovered volume cohort is incomplete")
							}
						}
					}
				}
			}
			if patch.Entries[0].Runtime != (client.ID{}) {
				available, err := s.scopes.tryRAMAvailable(bucket, id, patch.Entries[0])
				if err != nil {
					return err
				}
				if !available {
					return fail(503, "RAM runtime recovery is not yet committed")
				}
			}
			return nil
		}
	}
	return &objectRedirect{patch: patch, temporary: s.keyOwner(bucket, id) != nil}
}

func (r *objectRedirect) response() []byte {
	wire, err := r.patch.MarshalBinary()
	if err != nil {
		return client.ResponseBody(503, nil, "routing patch is not available")
	}
	h := client.Encoder{}
	h.V(1)
	h.V(2)
	h.Blob(wire)
	e := client.Encoder{}
	e.V(uint64(r.status()))
	e.Blob(h.B)
	return e.B
}

func (s *Server) getObjectMap(m client.Message, p principal) ([]byte, error) {
	d := client.Decoder{B: m.Body}
	bucket := volume.ID(d.ID())
	var object volume.ObjectID
	copy(object[:], d.Take(32))
	if d.Done() != nil {
		return nil, fail(400, "invalid map query")
	}
	if bucket == systemBucket {
		return nil, ErrBucketForbidden
	}
	if p.connection != nil && p.connection.bucketID != bucket && !p.connection.admin {
		return nil, ErrBucketForbidden
	}
	b, err := s.Bucket(bucket)
	if err != nil {
		return nil, err
	}
	if p.connection == nil {
		user, err := s.findAccount(p.User.Name)
		if err != nil || user.ID != p.User.ID {
			return nil, ErrBucketForbidden
		}
		id, _ := bucketID(user.ID)
		info, err := b.Info(id, user.Role == "ADMIN")
		if err != nil || info.Permissions == 0 {
			return nil, ErrBucketForbidden
		}
	}
	patch, ok := s.routingPatch(bucket, object)
	if !ok {
		return nil, fail(503, "placement not yet available")
	}
	if entry := patch.Entries[0]; entry.Runtime != (client.ID{}) {
		for _, loc := range entry.Locations {
			if loc.Role == 0 && loc.Node == s.control.ledger.node {
				available, err := s.scopes.tryRAMAvailable(bucket, object, entry)
				if err != nil {
					return nil, err
				}
				if !available {
					return nil, fail(503, "RAM runtime recovery is not yet committed")
				}
			}
		}
	}
	return patch.MarshalBinary()
}

// The current placement remains authoritative. Advertise the other endpoint
// only to readers of this exact moving interval. A missed hint is harmless.
func (s *Server) nextOwner(body []byte) []byte {
	r := s.scopes
	if r == nil || len(body) != 48 || !r.mu.TryLock() {
		return nil
	}
	defer r.mu.Unlock()
	bucket, object := volume.ID(body[:16]), volume.ObjectID(body[16:])
	for _, t := range r.activeBucketLocked(bucket) {
		p := &t.plan
		if !r.active(t) || t.decision != nil || p.Source == p.Target || p.PolicyOnly || p.ReplicaAdd || p.ReplicaRemove || p.ReplicaPromote || p.ReplicaRelocate || p.ram() || !p.contains(object) {
			continue
		}
		e := client.Encoder{}
		e.ID(p.Target)
		e.B = append(e.B, p.Moving.Start[:]...)
		e.U16(p.Moving.PrefixBits)
		return e.B
	}
	return nil
}
