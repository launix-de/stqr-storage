// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"slices"
	"sort"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func (s *Server) cowMembers() []client.ID {
	if s.control == nil {
		return []client.ID{{}}
	}
	view := s.currentSystem.Load()
	if view == nil {
		return nil
	}
	return membershipIDs(view.manifest.Membership)
}

// Each peer observes the same catalog round. Wait for every reply before
// leaving that round, even if another member has already failed.
func (s *Server) cowBroadcast(ctx context.Context, op uint16, body []byte) ([][]byte, error) {
	nodes := s.cowMembers()
	if len(nodes) == 0 {
		return nil, fail(503, "clone membership unavailable")
	}
	replies := make([][]byte, len(nodes))
	done := make(chan error, len(nodes))
	for i, node := range nodes {
		go func() {
			var err error
			replies[i], err = s.cowCall(ctx, node, op, body)
			done <- err
		}()
	}
	var first error
	for range nodes {
		if err := <-done; first == nil {
			first = err
		}
	}
	return replies, first
}

func (s *Server) cowPhysicalPage(ctx context.Context, bucket volume.ID, after *volume.ObjectID, limit int) ([]volume.ObjectID, bool, error) {
	seen := map[volume.ObjectID]bool{}
	more := false

	e := client.Encoder{}
	e.ID(client.ID(bucket))
	var id volume.ObjectID
	if after != nil {
		id = *after
	}
	e.B = append(e.B, id[:]...)
	e.Bool(after != nil)
	e.U32(uint32(limit))
	replies, err := s.cowBroadcast(ctx, peerCowInventory, e.B)
	if err != nil {
		return nil, false, err
	}
	for _, body := range replies {
		d := client.Decoder{B: body}
		more = d.Bool() || more
		for n := d.Count(1000); n > 0; n-- {
			var id volume.ObjectID
			copy(id[:], d.Take(32))
			seen[id] = true
		}
		if d.Done() != nil {
			return nil, false, client.ErrProtocol
		}
	}
	ids := make([]volume.ObjectID, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sortCowIDs(ids)
	if len(ids) > limit {
		ids = ids[:limit]
		more = true
	}
	return ids, more, nil
}
func sortCowIDs(ids []volume.ObjectID) {
	sort.Slice(ids, func(i, j int) bool { return string(ids[i][:]) < string(ids[j][:]) })
}
func decodeClone(m client.Message) (volume.ID, volume.ID, string, error) {
	d := client.Decoder{B: m.Body}
	source, destination := volume.ID(d.ID()), volume.ID(d.ID())
	var name string
	if len(d.B) > 0 {
		name = d.Text()
		if name == "" {
			return source, destination, "", client.ErrProtocol
		}
	}
	if d.Done() != nil || source == destination || source == systemBucket || destination == systemBucket || destination == (volume.ID{}) {
		return source, destination, "", fail(400, "invalid clone namespaces")
	}
	return source, destination, name, nil
}

func (s *Server) cloneCow(ctx context.Context, m client.Message, p principal) ([]byte, error) {
	s.opMu.Lock()
	_, authErr := s.requireBucketAdminOperation(m, p)
	s.opMu.Unlock()
	if authErr != nil {
		return nil, authErr
	}
	source, destination, name, err := decodeClone(m)
	if err != nil {
		return nil, err
	}
	if s.controller != nil {
		members := s.cowMembers()
		if len(members) == 0 {
			return nil, fail(503, "clone membership unavailable")
		}
		if members[0] != s.control.ledger.node {
			actor, err := parseID(p.User.ID)
			if err != nil {
				return nil, err
			}
			e := client.Encoder{}
			e.ID(client.ID(actor))
			e.Text(p.User.Name)
			e.ID(m.ID)
			e.U16(m.Opcode)
			e.Blob(m.Body)
			// Bind ordinary-user delegation to the exact ingress capability.
			// Loading a fresh account at the receiver must not revive a request
			// whose password, role or other account revision was revoked in flight.
			if !p.isAdmin() {
				revision := frontendAccountRevision(p.User)
				if p.connection != nil {
					revision = p.connection.accountRevision
				}
				e.B = append(e.B, revision[:]...)
			}
			return (peerControlParticipants{runtime: s.control}).call(ctx, members[0], peerBucketCopy, e.B)
		}
	}
	if err := s.requireDirectedCOWCompatibility(ctx); err != nil {
		return nil, err
	}
	result := client.Encoder{}
	result.U64(0) // number of objects physically copied up front
	build := func(target *Server) error {
		receipt, previous, err := target.bucketReceipt(p, m)
		if err != nil {
			return err
		}
		if previous != nil {
			if receipt.Running || receipt.Status != 200 {
				return fail(409, "previous clone did not finish")
			}
			return nil
		}
		src, err := target.Bucket(source)
		if err != nil {
			return err
		}
		a := src.Describe()
		var b BucketDescription
		if name != "" {
			if _, reserved := target.quotaDomainAccount(client.ID(destination)); reserved {
				return ErrBucketConflict
			}
			dst, err := NewBucket(destination, name)
			if err != nil {
				return err
			}
			b = dst.Describe()
			b.Revision = 0
			if p.isAdmin() {
				b.Policy = a.Policy
				b.Policy.Limits = DefaultBucketPolicy().Limits
			} else {
				b.Policy, err = target.policyForGroup(b.Policy, p.User.PrefixGroup, true)
				if err != nil {
					return err
				}
				b.PrefixOwnerID = p.User.ID
				b.Grants = []BucketGrant{{UserID: p.User.ID, Permissions: BucketAllPermissions}}
			}
		} else {
			dst, err := target.Bucket(destination)
			if err != nil {
				return err
			}
			b = dst.Describe()
		}
		if !target.metadataPreview && !b.Policy.Limits.Unlimited && b.Policy.Limits.Accounting == "logical" {
			used, err := src.logicalUsage()
			if err != nil {
				return err
			}
			if used > b.Policy.Limits.Absolute {
				return volume.ErrFull
			}
		}
		if a.State != BucketActive && a.State != BucketLocked || b.State != BucketActive || a.DesiredPolicy != nil || b.DesiredPolicy != nil || len(b.ClonePeers) > 0 {
			return fail(409, "clone needs active source and fresh destination")
		}
		if a.Policy.PlacementGroup != b.Policy.PlacementGroup {
			return fail(409, "clone needs a common placement group and generation scope")
		}
		graph, err := target.cowTopology()
		if err != nil {
			return err
		}
		if len(graph.graph.component(source)) >= 4096 {
			return fail(409, "clone component has reached its traversal limit")
		}
		// COW shares the stored ciphertext. Its destination must use the same
		// client-side key and wrapped grants as the source, regardless of the
		// fresh destination's provisional metadata.
		if a.Encrypted {
			b.Encrypted = true
			if p.isAdmin() {
				b.Grants = append([]BucketGrant(nil), a.Grants...)
			} else {
				for _, grant := range a.Grants {
					if grant.UserID == p.User.ID {
						b.Grants = []BucketGrant{{UserID: grant.UserID, Permissions: BucketAllPermissions, PackedKey: grant.PackedKey}}
					}
				}
			}
			b.Schema = 4
		} else if b.Encrypted {
			return fail(409, "raw source cannot clone into an encrypted destination")
		}
		generation := max(s.logicalGeneration(a), s.logicalGeneration(b))
		if view := s.currentSystem.Load(); view != nil {
			// An already bound handoff cannot acquire another family member.
			if view.next != nil {
				_, movingSource := view.next.bounds[client.ID(source)]
				_, movingTarget := view.next.bounds[client.ID(destination)]
				if movingSource || movingTarget {
					return fail(503, "clone waits for endpoint placement to settle")
				}
			}
			if generation > view.manifest.Sequence {
				return errControlConflict
			}
			generation = view.manifest.Sequence
		}
		generation++
		if generation == 0 {
			return fail(507, "clone generation exhausted")
		}
		a.COWGeneration, b.COWGeneration = generation, generation
		a.ClonePeers = append(a.ClonePeers, BucketClonePeer{Generation: generation, Bucket: b.ID, Link: m.ID.String(), Direction: "child"})
		if b.Format != "" && b.Format != a.Format {
			return fail(409, "clone destination format differs from source")
		}
		b.Format = a.Format
		if b.Format != "" && !b.Encrypted {
			b.Schema = 2
		}
		b.ClonePeers = append(b.ClonePeers, BucketClonePeer{Generation: generation, Bucket: a.ID, Link: m.ID.String(), Direction: "parent"})
		receipt.Running = false
		receipt.Status = 200
		receipt.Objects = 0
		a.Receipts = append(a.Receipts, receipt) // both endpoints retain external-reference sharing evidence
		b.Receipts = append(b.Receipts, receipt)
		return target.buckets.saveBatch([]BucketDescription{a, b})
	}
	if s.controller == nil {
		s.opMu.Lock()
		defer s.opMu.Unlock()
		receipt, previous, err := s.bucketReceipt(p, m)
		if err != nil {
			return nil, err
		}
		if previous != nil {
			if receipt.Status != 200 {
				return nil, fail(409, "previous clone failed")
			}
			return result.B, nil
		}
		if err := s.validateCloneTarget(destination, name); err != nil {
			return nil, err
		}
		parent, e := s.Bucket(source)
		if e != nil {
			return nil, e
		}
		n, usageErr := parent.observedLogicalUsage()
		if err = build(s); err != nil {
			return nil, err
		}
		if child, e := s.Bucket(destination); e == nil && usageErr == nil {
			child.inheritCloneUsage(n)
		}
		return result.B, nil
	}
	c := s.controller
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, err := c.resume(ctx); err != nil {
		return nil, err
	}
	s.opMu.Lock()
	receipt, previous, err := s.bucketReceipt(p, m)
	s.opMu.Unlock()
	if err != nil {
		return nil, err
	}
	if previous != nil {
		if receipt.Status != 200 {
			return nil, fail(409, "previous clone failed")
		}
		return result.B, nil
	}
	_, _, err = c.changeScoped(ctx, nil, func() (*adminDraft, error) {
		if err := s.validateCloneTarget(destination, name); err != nil {
			return nil, err
		}
		s.opMu.Lock()
		preview, err := s.newAdminPreview()
		s.opMu.Unlock()
		if err != nil {
			return nil, err
		}
		draft := &adminDraft{server: preview, status: 200, result: result.B}
		if err = build(preview); err != nil {
			draft.close()
			return nil, err
		}
		return draft, nil
	}, nil, nil, []client.ID{client.ID(source), client.ID(destination)})
	if err != nil {
		var native *client.StatusError
		if errors.As(err, &native) {
			return nil, fail(native.Status, err.Error())
		}
		return nil, err
	}
	return result.B, nil
}

func (s *Server) validateCloneTarget(id volume.ID, name string) error {
	if name != "" {
		if _, err := s.Bucket(id); !errors.Is(err, ErrBucketNotFound) {
			if err != nil {
				return err
			}
			return ErrBucketConflict
		}
		return nil
	}
	for _, v := range s.quotaVolumes() {
		totals, known, err := v.QueryAccountingRange(volume.AccountingRange{Bucket: id})
		if err != nil {
			return err
		}
		if !known {
			return volume.ErrAccountingNotReady
		}
		if totals.Ordinary.Records != 0 || totals.Imported.Records != 0 {
			return fail(409, "clone destination contains records")
		}
	}
	return nil
}

// Capture finite cuts before dropping the lock. A later write must never
// extend the wait of a clone that has already captured its source.
func (s *Server) checkpointCloneSource(id volume.ID) error {
	d := &s.durability
	d.mu.Lock()
	refs := map[*volume.Volume]uint64{}
	if b := d.buckets[id]; b != nil && b.sequence > b.durable {
		for v, g := range b.volumes {
			refs[v] = g
		}
	}
	d.mu.Unlock()
	for v, g := range refs {
		if err := v.CheckpointThrough(g); err != nil {
			return err
		}
	}
	return nil
}

// Both endpoints are still under local publication admission. Only a new
// link shares the parent's current logical size. Replay of a later catalog
// cannot derive that historical value from the live parent.
func (child *Bucket) inheritCloneUsage(n uint64) {
	scope, err := child.currentLogicalUsageScope()
	if err != nil {
		return
	}
	u := &child.usage
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.activeAdmissions != 0 || u.activeTickets != 0 {
		return
	}
	u.placement, u.generation = child.usageStamp()
	u.bytes, u.scope, u.scopeKnown, u.valid = n, scope, true, true
	u.changeSerial++
}

func (s *Server) freshCloneSource(d BucketDescription) *Bucket {
	if d.COWGeneration == 0 || len(d.ClonePeers) != 1 {
		return nil
	}
	edge := d.ClonePeers[0]
	if edge.Direction != "parent" || edge.Generation != d.COWGeneration {
		return nil
	}
	if old, e := s.Bucket(newVolumeID(d.ID)); e == nil && old.storageDescription().COWGeneration >= d.COWGeneration {
		return nil
	}
	src, _ := s.Bucket(newVolumeID(edge.Bucket))
	return src
}

// A new clone inherits its source's counter. During a validated unlink the
// surviving child keeps its own count, including private overwrites/deletes.
func (s *Server) linkUsageSource(d BucketDescription, next *placementImage) *Bucket {
	if d.COWGeneration == 0 || d.State == BucketDeleting {
		return nil
	}
	src := s.freshCloneSource(d)
	if src == nil {
		b, e := s.Bucket(newVolumeID(d.ID))
		if e != nil {
			return nil
		}
		before := b.storageDescription()
		for _, edge := range before.ClonePeers {
			if edge.Direction != "parent" || slices.Contains(d.ClonePeers, edge) {
				continue
			}
			old, e := s.Bucket(newVolumeID(edge.Bucket))
			if e == nil && (old.storageDescription().State == BucketDeleting || old.storageDescription().CloneDetach || before.CloneDetach) {
				src = b
			}
		}
	}
	if src == nil {
		return nil
	}
	was := s.placement.Load().bucketEntries(client.ID(src.ID()))
	now := next.bucketEntries(client.ID(newVolumeID(d.ID)))
	if !alignedPrimaries(was, now) {
		return nil
	}
	return src
}

func alignedPrimaries(a, b []client.RangeEntry) bool {
	return len(a) > 0 && slices.EqualFunc(a, b, func(x, y client.RangeEntry) bool {
		return x.State == 0 && y.State == 0 && x.Start == y.Start && x.PrefixBits == y.PrefixBits && len(x.Locations) > 0 && len(y.Locations) > 0 && x.Locations[0].Node == y.Locations[0].Node && x.Locations[0].Volume == y.Locations[0].Volume
	})
}
