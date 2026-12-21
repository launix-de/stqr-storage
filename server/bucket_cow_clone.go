// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"sort"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func cowSameStorage(a, b BucketPolicy) bool {
	b.Version = a.Version
	b.Limits = a.Limits
	b.ReadAcceleration = a.ReadAcceleration
	return a == b
}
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
func (s *Server) cowSync(ctx context.Context, bucket volume.ID) error {
	var e client.Encoder
	e.ID(client.ID(bucket))
	e.B = append(e.B, make([]byte, 32)...)
	_, err := s.cowBroadcast(ctx, peerCowSync, e.B)
	return err
}

func (s *Server) prepareClone(ctx context.Context, source, destination volume.ID, fresh bool) error {
	if fresh {
		return s.cowSync(ctx, source)
	}
	page, _, err := s.cowPhysicalPage(ctx, destination, nil, 1)
	if err != nil {
		return err
	}
	if len(page) > 0 {
		return fail(409, "clone destination contains physical records; use a fresh bucket")
	}
	return s.cowSync(ctx, source)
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

// A fresh child on the same single owner becomes visible at the very
// identity cut that changes its source generation. In-flight mutations
// recheck the COW proof there. No reservation has to exclude writers.
func (s *Server) localCloneCut(source volume.ID) bool {
	b, err := s.Bucket(source)
	if err != nil {
		return false
	}
	d := b.storageDescription()
	if !d.Policy.Limits.Unlimited || d.DesiredPolicy != nil || s.requiresUserQuotaLogicalHandoff(d) || d.Policy.StorageStrategy == "ram" {
		return false
	}
	entries := s.placement.Load().bucketEntries(client.ID(source))
	if !stablePrimaryCoverage(entries, client.ID{}) {
		return false
	}
	for _, entry := range entries {
		if len(entry.Locations) != 1 || entry.Locations[0].Node != entries[0].Locations[0].Node {
			return false
		}
	}
	return true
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
		// Both links and their generation are published in one catalog image.
		base := max(a.COWGeneration, b.COWGeneration)
		if view := s.currentSystem.Load(); view != nil {
			base = max(base, view.manifest.Sequence)
		}
		generation := base + 1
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
		b.CloneDetach = !cowSameStorage(a.Policy, b.Policy)
		receipt.Running = false
		receipt.Status = 200
		receipt.Objects = 0
		a.Receipts = append(a.Receipts, receipt) // both endpoints retain external-reference sharing evidence
		b.Receipts = append(b.Receipts, receipt)
		if err := target.validateUserQuotaClone([]BucketDescription{a, b}); err != nil {
			return err
		}
		preserved := target.captureKnownUserQuotaViews()
		if err := target.buckets.saveBatch([]BucketDescription{a, b}); err != nil {
			return err
		}
		if !target.metadataPreview {
			target.restampPreservedUserQuotaViews(preserved, destination)
			return target.primeUserQuotaBuckets(destination)
		}
		return nil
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
			if err := s.primeUserQuotaBuckets(destination); err != nil {
				return nil, err
			}
			return result.B, nil
		}
		if err := s.prepareClone(ctx, source, destination, name != ""); err != nil {
			return nil, err
		}
		if err = build(s); err != nil {
			return nil, err
		}
		if b, e := s.Bucket(destination); e == nil && b.storageDescription().CloneDetach {
			s.startBucketCleanup(destination)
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
		if name != "" {
			return result.B, s.cowSync(ctx, source)
		}
		return result.B, nil
	}
	var placement, frozen []client.ID
	if name != "" && (p.isAdmin() || p.User.PrefixQuota < 0) && s.localCloneCut(source) {
		placement = []client.ID{client.ID(source)}
	} else {
		frozen = []client.ID{client.ID(source)}
		if name == "" {
			frozen = append(frozen, client.ID(destination))
		} else if !p.isAdmin() && p.User.PrefixQuota >= 0 {
			frozen = append(frozen, userQuotaDomain(p.User.ID))
		}
	}
	_, _, err = c.changeScoped(ctx, nil, func() (*adminDraft, error) {
		if len(placement) > 0 {
			if !s.localCloneCut(source) {
				return nil, errControlConflict
			}
		} else if err := s.prepareClone(ctx, source, destination, name != ""); err != nil {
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
	}, nil, nil, placement, frozen...)
	if err != nil {
		var native *client.StatusError
		if errors.As(err, &native) {
			return nil, fail(native.Status, err.Error())
		}
		return nil, err
	}
	if len(placement) > 0 {
		return result.B, s.cowSync(ctx, source)
	}
	return result.B, nil
}
