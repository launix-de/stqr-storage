// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"maps"
	"slices"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func unboundPrimary(row client.RangeEntry) bool {
	return row.State == 0 && len(row.Locations) == 1 && row.Locations[0].Volume == (client.ID{})
}

func validCopies(p BucketPolicy, members client.Membership, groups *placementGroupImage, row client.RangeEntry) bool {
	return validTransition(p, requiredReplicas(p, members, groups), groups, row, nil)
}

// Every member validates NEXT. An EVERYWHERE member can be omitted
// only after requesting its own drain. Offline members cannot consent.
func (s *Server) validGoal(p BucketPolicy, m client.Membership, groups *placementGroupImage, row client.RangeEntry) bool {
	if validCopies(p, m, groups, row) {
		return true
	}
	if p.PlacementMode != "everywhere" || p.Redundancy.Mode != "replication" || s.scopes == nil {
		return false
	}
	if groups.allowsNodeVersion(p.PlacementGroup, p.PlacementMaskVersion, s.scopes.node.String()) && !slices.ContainsFunc(requiredLocations(row.Locations), func(loc client.Location) bool { return loc.Node == s.scopes.node }) {
		s.mu.RLock()
		leaving := s.cfg.Node.Draining
		s.mu.RUnlock()
		if !leaving {
			return false
		}
	}
	return validTransition(p, s.scopes.replicaRemovalCount(p, groups), groups, row, nil)
}

// During a replacement, committed rows can mix old and new storage classes
// and masks. Only exact destinations from validated NEXT may cross the mask.
func validTransition(p BucketPolicy, minimum int, groups *placementGroupImage, row client.RangeEntry, next []client.Location) bool {
	if row.State != 0 || len(requiredLocations(row.Locations)) < max(1, minimum) {
		return false
	}
	for i, loc := range row.Locations {
		if loc.Flags&readCopy != 0 && (i == 0 || i != len(row.Locations)-1) {
			return false
		}
		if loc.Volume == (client.ID{}) || loc.Node == (client.ID{}) || loc.Role != uint8(min(i, 1)) {
			return false
		}
		if !bucketClass(p).Allows(volume.Class(loc.Class)) || !groups.allowsVersion(p.PlacementGroup, p.PlacementMaskVersion, loc.Node.String(), loc.Volume.String()) {
			if !slices.ContainsFunc(next, func(dst client.Location) bool {
				return dst.Node == loc.Node && dst.Volume == loc.Volume && dst.Class == loc.Class
			}) {
				return false
			}
		}
		for _, prev := range row.Locations[:i] {
			if prev.Node == loc.Node {
				return false
			}
		}
	}
	return true
}

func (v *systemView) validCurrent(d BucketDescription, row client.RangeEntry, prior *placementImage) bool {
	var next []client.Location
	if d.DesiredPolicy != nil && v.next != nil {
		goal, ok := v.next.lookup(client.ID(newVolumeID(d.ID)), row.Start)
		if ok && goal.Start == row.Start && goal.PrefixBits == row.PrefixBits && goal.PolicyVersion == d.DesiredPolicy.Version {
			next = goal.Locations
		}
	}
	minimum := requiredReplicas(d.Policy, v.manifest.Membership, v.groupImage)
	if d.Policy.PlacementMode == "everywhere" && len(requiredLocations(row.Locations)) < minimum {
		id := client.ID(newVolumeID(d.ID))
		for _, img := range []*placementImage{v.next, prior} {
			if img != nil {
				goal, ok := img.lookup(id, row.Start)
				if ok && goal.Start == row.Start && goal.PrefixBits == row.PrefixBits && slices.Equal(row.Locations, goal.Locations) {
					minimum = len(requiredLocations(goal.Locations))
					break
				}
			}
		}
	}
	// An authorized exclusion installs verified survivors in CUR. Only
	// that committed set may continue below the desired replication factor.
	// Fresh allocations and NEXT still require the complete target.
	if len(requiredLocations(row.Locations)) < minimum && len(v.manifest.Membership.Excluded) > 0 {
		old, ok := prior.lookup(client.ID(newVolumeID(d.ID)), row.Start)
		if ok && old.OwnerEpoch > 1 && old.PolicyVersion == row.PolicyVersion && sameRangeAuthority(old, row) {
			minimum = len(requiredLocations(old.Locations))
		}
	}
	if row.State == 0 && minimum <= 1 && row.PolicyVersion == d.Policy.Version && len(v.recoveredCohort(client.ID(newVolumeID(d.ID)), row)) > 0 {
		// validateRecoveryCohort checks class, mask and authority on every disk.
		return true
	}
	return validTransition(d.Policy, minimum, v.groupImage, row, next)
}

func (s *Server) requireCommittedCopies(d BucketDescription, row client.RangeEntry, known bool) error {
	v := s.currentSystem.Load()
	// LOST has an assigned repair destination. Check its storage policy
	// without treating the absence of an object as an empty value.
	if row.State == 5 && known && v != nil {
		old, ok := v.placement.lookup(client.ID(newVolumeID(d.ID)), row.Start)
		if ok && sameRangeAuthority(old, row) {
			row.State = 0
		}
	}
	if !known || v == nil || !v.validCurrent(d, row, v.placement) {
		return fail(503, "waiting for committed storage and replica guarantees")
	}
	return nil
}

func (b *Bucket) plannedCreateVolume(d BucketDescription, key volume.Key, volumes []*volume.Volume, nonblocking bool) (*volume.Volume, volume.Info, bool, error) {
	s := b.server
	patch, ok := s.objectPatch(key.Bucket, key.Object)
	if !ok {
		return nil, volume.Info{}, false, errControlConflict
	}
	row := patch.Entries[0]
	if d.DesiredPolicy != nil && row.PolicyVersion == d.DesiredPolicy.Version {
		d.Policy = *d.DesiredPolicy
	}
	if err := s.requireCommittedCopies(d, row, ok); err != nil {
		return nil, volume.Info{}, false, err
	}
	pin := row.Locations[0]
	if pin.Node == s.scopes.node {
		if pin.Volume == (client.ID{}) {
			o := s.currentSystem.Load().recoveryOrigin(client.ID(key.Bucket), row)
			if o == nil || o.WriteVolume == nil {
				return nil, volume.Info{}, false, fail(503, "waiting for solver allocation on recovered range")
			}
			pin.Volume = *o.WriteVolume
		}
		for _, v := range volumes {
			if client.ID(v.Identity().VolumeID) != pin.Volume || row.Locations[0].Volume != (client.ID{}) && uint8(v.Identity().Class) != pin.Class {
				continue
			}
			var state volume.State
			if nonblocking {
				_, observed, err := v.TryCapacityStats()
				if err == volume.ErrBusy {
					return nil, volume.Info{}, false, &metadataAdmissionWait{v}
				}
				if err != nil {
					return nil, volume.Info{}, false, err
				}
				state = observed
			} else {
				state = v.State()
			}
			if state == volume.Active {
				return v, volume.Info{}, false, nil
			}
		}
	}
	return nil, volume.Info{}, false, fail(503, "committed primary volume unavailable")
}

// A fresh clone's empty destination contributes no incumbent to the
// component. The generation cut and emptiness are verified on every peer.
func (s *Server) placementIncumbents(cur *placementImage, ds []BucketDescription) *placementImage {
	image := cur
	for _, d := range ds {
		if len(d.ClonePeers) != 1 || d.ClonePeers[0].Direction != "parent" || d.ClonePeers[0].Generation != d.COWGeneration {
			continue
		}
		id := newVolumeID(d.ID)
		if _, ok := cur.bounds[client.ID(id)]; !ok {
			continue
		}
		b, err := s.Bucket(id)
		if err != nil || b.storageDescription().COWGeneration >= d.COWGeneration {
			continue
		}
		if image == cur {
			projection := *cur
			projection.bounds = maps.Clone(cur.bounds)
			image = &projection
		}
		delete(image.bounds, client.ID(id))
	}
	return image
}

// A catalog change can install an initial assignment immediately only for a
// namespace without a previous owner. Existing authority survives until handoff.
func (c *clusterController) plannedPatches(ctx context.Context, m client.Membership, ds []BucketDescription, policies *placementGroupImage, intent *generationIntent) ([]client.MapPatch, error) {
	s := c.server
	cur := s.placement.Load()
	view := s.currentSystem.Load()
	if view == nil && !slices.ContainsFunc(ds, func(d BucketDescription) bool { return d.ID != systemBucket.String() && !d.DeletionComplete }) {
		return nil, nil
	}
	if view == nil || cur == nil {
		return nil, errControlConflict
	}
	completed, promoting := ctx.Value(completedGroupKey{}).(string)
	incumbents := s.placementIncumbents(view.placement, ds)
	groups := map[string][]BucketDescription{}
	rows := map[client.ID][]client.RangeEntry{}
	var order []client.ID
	for _, d := range ds {
		if d.DeletionComplete || d.ID == systemBucket.String() {
			continue
		}
		id := client.ID(newVolumeID(d.ID))
		order = append(order, id)
		rows[id] = incumbents.bucketEntries(id)
		if promoting && len(view.next.bucketEntries(id)) != 0 {
			// A storage transition may change groups. The group that issued
			// NEXT still owns completion until this decision is published.
			b, err := s.Bucket(volume.ID(id))
			if err != nil {
				return nil, err
			}
			if b.storageDescription().Policy.PlacementGroup == completed {
				rows[id] = cur.bucketEntries(id)
				if ctx.Value(refinementKey{}) == true {
					rows[id] = view.next.bucketEntries(id)
				}
			}
		}
		for i := range rows[id] {
			if d.DesiredPolicy == nil {
				rows[id][i].PolicyVersion = d.Policy.Version
			}
		}
		group := d.Policy.PlacementGroup
		groups[group] = append(groups[group], d)
	}
	for group, list := range groups {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		change := slices.ContainsFunc(list, func(d BucketDescription) bool {
			id := newVolumeID(d.ID)

			if d.DesiredPolicy == nil && !d.CloneDetach {
				return false
			}
			live, e := s.Bucket(id)
			if e != nil {
				return false
			}
			prior := live.storageDescription()
			return d.CloneDetach && !prior.CloneDetach || d.DesiredPolicy != nil && prior.DesiredPolicy == nil
		})
		if !change && !slices.ContainsFunc(list, func(d BucketDescription) bool { return len(rows[client.ID(newVolumeID(d.ID))]) == 0 }) {
			continue
		}
		plan, err := s.scopes.catalogTargets(ctx, group, list, policies, change)
		if err != nil {
			return nil, err
		}
		if plan.pending != 0 {
			if slices.ContainsFunc(list, func(d BucketDescription) bool {
				return quotaPolicy(d).Limits.Guaranteed > 0 && len(rows[client.ID(newVolumeID(d.ID))]) == 0
			}) {
				return nil, volume.ErrFull
			}
			return nil, fail(409, "insufficient capacity for placement")
		}
		if change {
			if intent.plan != nil {
				return nil, errControlConflict
			}
			*intent = generationIntent{view, cur, plan}
		}
		for _, t := range plan.targets {
			id := t.shape.bucket
			if _, exists := incumbents.bounds[id]; exists || t.description.Policy.PlacementGroup != group {
				continue
			}
			row := client.RangeEntry{Start: t.shape.start, PrefixBits: t.shape.bits, PolicyVersion: t.description.Policy.Version, OwnerEpoch: 1, Locations: t.locations, Runtime: t.runtime}
			if prior, ok := cur.lookup(id, row.Start); ok {
				row.OwnerEpoch = prior.OwnerEpoch + 1
				if row.OwnerEpoch == 0 {
					return nil, errControlConflict
				}
			}
			if !validCopies(t.description.Policy, m, policies, row) {
				return nil, fail(503, "unsatisfied placement constraints")
			}
			for _, peer := range t.description.ClonePeers {
				other := client.ID(newVolumeID(peer.Bucket))
				old, ok := cur.lookup(other, row.Start)
				if !ok || !slices.Equal(row.Locations, old.Locations) || old.Start != row.Start || old.PrefixBits != row.PrefixBits {
					return nil, fail(503, "clone must wait for common placement")
				}
				row.OwnerEpoch = max(row.OwnerEpoch, old.OwnerEpoch)
			}
			rows[id] = append(rows[id], row)
		}
	}
	// A confirmed loss of the sole RAM copy starts an empty era in the
	// ordered catalog commit. No payload or dedupe state can be migrated.
	if intent.plan != nil {
		for _, t := range intent.plan.targets {
			if t.runtime == (client.ID{}) {
				continue
			}
			id := t.shape.bucket
			if _, known := cur.bounds[id]; !known {
				continue
			}
			i := cur.position(id, t.shape.start) - cur.bounds[id][0]
			if i < 0 || i >= len(rows[id]) {
				return nil, errControlConflict
			}
			old := &rows[id][i]
			if old.Runtime == t.runtime {
				continue
			}
			if old.Start != t.shape.start || old.PrefixBits != t.shape.bits || len(old.Locations) != 1 || old.State != 0 || old.OwnerEpoch == ^uint64(0) || !placementTargetSatisfied(t, *old) {
				return nil, errControlConflict
			}
			old.Runtime = t.runtime
			old.OwnerEpoch++
		}
	}
	if cur != s.placement.Load() || view != s.currentSystem.Load() {
		return nil, errControlConflict
	}
	var addresses []client.NodeAddress
	for _, member := range m.Members {
		addresses = append(addresses, client.NodeAddress{Node: member.ID, Addresses: member.Addresses})
	}
	patches := make([]client.MapPatch, 0, len(order))
	for _, id := range order {
		entries := rows[id]
		if len(entries) == 0 {
			return nil, fail(409, "no feasible placement for new bucket")
		}

		slices.SortFunc(entries, func(a, b client.RangeEntry) int { return bytes.Compare(a.Start[:], b.Start[:]) })
		p := client.MapPatch{Membership: m.Epoch, Generation: view.manifest.Generation, Revision: view.manifest.Revision, Bucket: id, ToEnd: true, Entries: entries, Addresses: addresses}
		patches = append(patches, p)
	}
	return patches, nil
}

func (s *Server) validatePublishedPlacement(view *systemView, proposal controlProposal) error {
	old := s.placement.Load()
	var committed *placementImage
	if current := s.currentSystem.Load(); current != nil && current.manifest.Sequence == proposal.Claim.Base.Sequence {
		committed = current.placement
		want := scopeGenerations(current, view.manifest, view.descriptions)
		if !maps.Equal(view.manifest.ScopeGenerations, want) {
			return errControlConflict
		}
	}
	for _, d := range view.descriptions {
		if d.DeletionComplete || d.ID == systemBucket.String() {
			continue
		}
		id := client.ID(newVolumeID(d.ID))
		for _, row := range view.next.bucketEntries(id) {
			if !s.validGoal(quotaPolicy(d), view.manifest.Membership, view.groupImage, row) {
				// A multi-generation policy change may retain an incumbent or bisect
				// it without changing authority. Never admit a new invalid location.
				prior, ok := view.placement.lookup(id, row.Start)
				if ok && d.DesiredPolicy != nil && row.PolicyVersion == prior.PolicyVersion && (row.PrefixBits == prior.PrefixBits || row.PrefixBits == prior.PrefixBits+1) {
					prior.Start, prior.PrefixBits = row.Start, row.PrefixBits
					if sameRangeAuthority(prior, row) {
						continue
					}
				}
				return errControlConflict
			}
			for _, loc := range row.Locations {
				if !hasControlNode(membershipIDs(view.manifest.Membership), loc.Node) {
					return errControlConflict
				}
			}
		}
		if live, err := s.Bucket(volume.ID(id)); err == nil {
			prior := live.storageDescription()
			if d.COWGeneration > prior.COWGeneration {
				if !s.joinPending() && d.COWGeneration != view.manifest.ScopeGenerations[d.Policy.PlacementGroup] {
					return errControlConflict
				}
				for _, edge := range d.ClonePeers {
					if edge.Generation != d.COWGeneration {
						continue
					}
					if edge.Direction == "child" {
						child := client.ID(newVolumeID(edge.Bucket))
						if !alignedPrimaries(view.placement.bucketEntries(id), view.placement.bucketEntries(child)) {
							return fail(409, "clone requires the same primary volumes")
						}
						if err := s.checkpointCloneSource(volume.ID(id)); err != nil {
							return err
						}
					} else if err := s.validateCloneTarget(volume.ID(id), ""); err != nil {
						return err
					}
				}
			}
		}
		for _, row := range view.placement.bucketEntries(id) {
			if row.State == 4 || row.State == 5 {
				prior, exists := old.lookup(id, row.Start)
				if proposal.Kind != controlForceDisconnect && (!exists || prior.State != row.State) && !(s.joinPending() && proposal.Kind == controlMembership) {
					return errControlConflict
				}
				continue
			}
			active := d
			if d.DesiredPolicy != nil && row.PolicyVersion == d.DesiredPolicy.Version {
				active.Policy = *d.DesiredPolicy
			}
			if prior, exists := old.lookup(id, row.Start); exists && proposal.Kind == controlForceDisconnect && replicaExclusionReplacement(proposal.Claim.Exclusion, prior, row) {
				continue
			}
			// An old catalog can name a single node without a volume.
			// Retain only its exact CUR while the solver supplies a pinned
			// NEXT. This does not grant write admission on an unbound row.
			// Live routing can already include completed moves before promotion.
			if unboundPrimary(row) && committed != nil {
				if prior, ok := committed.lookup(id, row.Start); ok && prior.PolicyVersion == row.PolicyVersion && sameRangeAuthority(prior, row) {
					continue
				}
			}
			if !view.validCurrent(active, row, old) {
				return fail(409, "placement violates committed policy")
			}
		}
	}
	return nil
}

// Validate only new constraints. Losing a disk must never prevent an unrelated
// metadata change or reduce an already committed guarantee.
func (r *rangeManager) validateReplicaDemand(groups *placementGroupImage, ds []BucketDescription, m client.Membership) error {
	view := r.server.currentSystem.Load()
	if view == nil || groups == nil {
		return errControlConflict
	}
	check := func(p BucketPolicy) error {
		need := requiredReplicas(p, m, groups)
		if need <= 1 {
			return nil
		}
		_, nodes := r.eligibleDestinations(BucketDescription{Policy: p}, groups, true)
		if len(nodes) < need {
			return fail(409, "insufficient distinct eligible nodes for replica count")
		}
		return nil
	}
	for _, g := range groups.object.Groups {
		mask := g.Effective
		if g.Desired != nil {
			mask = *g.Desired
		}
		if _, ok := view.groupImage.mask(g.ID, mask.Version); ok || mask.Storage == nil {
			continue
		}
		p := mask.Storage.project(DefaultBucketPolicy())
		p.PlacementGroup, p.PlacementMaskVersion = g.ID, mask.Version
		if err := check(p); err != nil {
			return err
		}
	}
	for _, d := range ds {
		if d.DesiredPolicy == nil {
			continue
		}
		b, err := r.server.Bucket(newVolumeID(d.ID))
		if err != nil {
			return err
		}
		if old := b.storageDescription(); old.DesiredPolicy == nil {
			if err := check(*d.DesiredPolicy); err != nil {
				return err
			}
		}
	}
	return nil
}
