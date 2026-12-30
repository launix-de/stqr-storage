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
	_, err := s.objectOwnerVolume(bucket, id, replicaRead...)
	return err
}

// Return the store from the same effective placement that passed owner checks.
// An unbound or recovery-only location still requires cohort validation.
func (s *Server) objectOwnerVolume(bucket volume.ID, id volume.ObjectID, replicaRead ...bool) (*volume.Volume, error) {
	if s.controller == nil {
		return nil, nil
	}
	if s.storageWarming.Load() && s.scopes != nil {
		// The system head may precede a durable source fence. A warmup read
		// cannot treat the old head's location as independent authority.
		release, err := s.scopes.guardSnapshot(bucket, id)
		if err != nil {
			return nil, err
		}
		release()
	}
	var incoming bool
	if s.scopes != nil {
		var err error
		incoming, err = s.scopes.tryIncoming(bucket, id)
		if err != nil {
			return nil, err
		}
	}
	patch, ok := s.objectPatch(bucket, id)
	if !ok {
		return nil, fail(503, "committed placement is not available")
	}
	node := s.control.ledger.node
	if incoming {
		// During import only the committed primary can serve this range.
		// Never read the staging copy, even on a replica-capable request.
		for _, loc := range patch.Entries[0].Locations {
			if loc.Role == 0 && loc.Node != node && loc.Node != (client.ID{}) && patch.Entries[0].State != 4 {
				return nil, &objectRedirect{patch: patch, temporary: true}
			}
		}
		return nil, fail(503, "incoming range has no committed remote primary")
	}
	for _, loc := range patch.Entries[0].Locations {
		if (loc.Role == 0 || len(replicaRead) > 0 && replicaRead[0] && loc.Role == 1) && loc.Node == node {
			if loc.Role == 1 && s.replicas != nil {
				if _, blocked := s.replicas.blocked.Load(volume.Key{Bucket: bucket, Object: id}); blocked {
					return nil, &objectRedirect{patch: patch, temporary: true}
				}
			}
			if s.authorityPending(bucket, id) {
				return nil, fail(503, "range authority checkpoint is pending")
			}
			if patch.Entries[0].State == 4 {
				return nil, fail(503, "range is waiting for recovered volumes")
			}
			var store *volume.Volume
			if loc.Volume != (client.ID{}) {
				s.mu.RLock()
				managed := s.volumes[loc.Volume.String()]
				if managed != nil && !managed.config.System && !managed.config.RecoveryOnly {
					store = managed.store
				}
				s.mu.RUnlock()
				if managed == nil {
					return nil, fail(503, "authoritative volume is unavailable")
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
								return nil, fail(503, "recovered volume cohort is incomplete")
							}
						}
					}
				}
			}
			if patch.Entries[0].Runtime != (client.ID{}) {
				available, err := s.scopes.tryRAMAvailable(bucket, id, patch.Entries[0])
				if err != nil {
					return nil, err
				}
				if !available {
					return nil, fail(503, "RAM runtime recovery is not yet committed")
				}
			}
			if store != nil && !volume.Class(loc.Class).Allows(store.Identity().Class) {
				return nil, fail(503, "authoritative volume does not satisfy placement class")
			}
			return store, nil
		}
	}
	_, moving := s.nextPrimary(patch, client.ObjectID(id))
	return nil, &objectRedirect{patch: patch, temporary: moving || s.keyOwner(bucket, id) != nil}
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

func (s *Server) getObjectMap(m client.Message, p principal) ([]byte, []byte, error) {
	d := client.Decoder{B: m.Body}
	bucket := volume.ID(d.ID())
	var object volume.ObjectID
	copy(object[:], d.Take(32))
	if d.Done() != nil {
		return nil, nil, fail(400, "invalid map query")
	}
	if bucket == systemBucket {
		return nil, nil, ErrBucketForbidden
	}
	if p.connection != nil && p.connection.bucketID != bucket && !p.connection.admin {
		return nil, nil, ErrBucketForbidden
	}
	b, err := s.Bucket(bucket)
	if err != nil {
		return nil, nil, err
	}
	if p.connection == nil {
		user, err := s.findAccount(p.User.Name)
		if err != nil || user.ID != p.User.ID {
			return nil, nil, ErrBucketForbidden
		}
		id, _ := bucketID(user.ID)
		info, err := b.Info(id, user.Role == "ADMIN")
		if err != nil || info.Permissions == 0 {
			return nil, nil, ErrBucketForbidden
		}
	}
	patch, ok := s.routingPatch(bucket, object)
	if !ok {
		return nil, nil, fail(503, "placement not yet available")
	}
	if entry := patch.Entries[0]; entry.Runtime != (client.ID{}) {
		for _, loc := range entry.Locations {
			if loc.Role == 0 && loc.Node == s.control.ledger.node {
				available, err := s.scopes.tryRAMAvailable(bucket, object, entry)
				if err != nil {
					return nil, nil, err
				}
				if !available {
					return nil, nil, fail(503, "RAM runtime recovery is not yet committed")
				}
			}
		}
	}
	wire, err := patch.MarshalBinary()
	if err != nil {
		return nil, nil, err
	}
	var hint client.Encoder
	if next, moving := s.nextPrimary(patch, client.ObjectID(object)); moving {
		hint.ID(next.Locations[0].Node)
		hint.B = append(hint.B, next.Start[:]...)
		hint.U16(next.PrefixBits)
	}
	return wire, hint.B, nil
}

// Any member can advertise a published pair, even before either owner has
// reserved a transfer. Replica additions leave the primary unchanged.
func (s *Server) nextPrimary(patch client.MapPatch, object client.ObjectID) (client.RangeEntry, bool) {
	v := s.currentSystem.Load()
	if v == nil || v.manifest.Membership.Epoch != patch.Membership || v.manifest.Generation != patch.Generation || v.manifest.Revision != patch.Revision {
		return client.RangeEntry{}, false
	}
	row, ok := v.next.lookup(patch.Bucket, object)
	cur := patch.Entries[0]
	return row, ok && cur.State == 0 && row.State == 0 && row.PrefixBits >= cur.PrefixBits && row.Runtime == cur.Runtime && len(cur.Locations) > 0 && len(row.Locations) > 0 && cur.Locations[0].Node != row.Locations[0].Node
}
