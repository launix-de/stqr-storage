// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// The planner submits an immutable result to the catalog transaction. All
// members install the same map references, including members with no moves.
type generationIntent struct {
	base    *systemView
	current *placementImage
	plan    *placementTargetMap
}

func (c *clusterController) attachNext(b *systemBundle, patches []client.MapPatch, policies *placementGroupImage, intent *generationIntent, ds []BucketDescription) error {
	view := c.server.currentSystem.Load()
	if view == nil {
		return nil
	}

	next := map[client.ID][]client.RangeEntry{}
	for _, d := range ds {
		if d.CloneDetach {
			id := client.ID(newVolumeID(d.ID))
			if rows := view.next.bucketEntries(id); len(rows) > 0 {
				next[id] = rows
			}
		}
	}
	for _, p := range patches {
		rows := view.next.bucketEntries(p.Bucket)
		if len(rows) > 0 && !slices.EqualFunc(rows, p.Entries, func(a, b client.RangeEntry) bool {
			return a.Start == b.Start && a.PrefixBits == b.PrefixBits && a.PolicyVersion == b.PolicyVersion && slices.Equal(a.Locations, b.Locations)
		}) {
			next[p.Bucket] = rows
		}
	}
	if intent.plan != nil {
		if intent.base != view || intent.current != c.server.placement.Load() {
			return errControlConflict
		}
		if err := c.applyTargets(view, policies, intent, next); err != nil {
			return err
		}
	}
	// An unlinked deletion supersedes any unstarted placement change. Keep CUR
	// until the former owners confirm disposal. Existing transfers have their
	// own recovery records and must cancel or finish before reclamation.
	if len(next) != 0 {
		for _, d := range ds {
			if d.State == BucketDeleting && len(d.ClonePeers) == 0 {
				delete(next, client.ID(newVolumeID(d.ID)))
			}
		}
	}
	if len(next) == 0 {
		return nil
	}
	var manifest systemManifest
	if err := decodeControlRecord(b.Objects[b.Root], &manifest); err != nil {
		return err
	}
	manifest.Coordinators = map[string]client.ID{}
	for _, d := range view.descriptions {
		if len(next[client.ID(newVolumeID(d.ID))]) == 0 {
			continue
		}
		group := d.Policy.PlacementGroup
		owner, ok := view.manifest.Coordinators[group]
		if !ok && intent.plan != nil {
			owner = intent.plan.coordinator
		}
		if owner != (client.ID{}) {
			manifest.Coordinators[group] = owner
		}
	}
	refs := map[client.ID]volume.ObjectID{}
	for _, p := range patches {
		if rows := next[p.Bucket]; len(rows) > 0 {
			p.Entries = rows
			wire, err := p.MarshalBinary()
			if err != nil {
				return err
			}
			refs[p.Bucket] = b.add(wire)
		}
	}
	for i, ref := range manifest.Maps {
		if id, ok := refs[ref.Bucket]; ok {
			manifest.Maps[i].Next = &id
		}
	}
	raw, err := json.Marshal(manifest)
	if err == nil {
		b.Root = b.add(raw)
	}
	return err
}

type generationIntentKey struct{}
type completedGroupKey struct{}
type refinementKey struct{}

func (r *rangeManager) validatePublishedMove(p rangePlan) error {
	if err := p.validate(); err != nil {
		return err
	}
	view := r.server.currentSystem.Load()
	if view == nil || p.Before.Membership != view.manifest.Membership.Epoch || p.Before.Generation != view.manifest.Generation || p.Before.Revision != view.manifest.Revision {
		return errControlConflict
	}
	r.mu.Lock()
	t := r.txns[p.id()]
	resumed := t != nil && !t.aborted && !t.forceRetired
	r.mu.Unlock()
	if resumed {
		return nil
	}
	want, ok := r.server.publishedKeyStep(volume.Key{Bucket: volume.ID(p.Before.Bucket), Object: volume.ObjectID(p.Moving.Start)})
	if !ok || want.Moving.Start != p.Moving.Start || want.Moving.PrefixBits != p.Moving.PrefixBits || !reflect.DeepEqual(want.Before.Entries, p.Before.Entries) {
		return errControlConflict
	}
	if !reflect.DeepEqual(want.After.Entries, p.After.Entries) || want.Target != p.Target || want.Volume != p.Volume {
		return errControlConflict
	}
	return nil
}

func (r *rangeManager) resumePublishedGeneration() {
	view := r.server.currentSystem.Load()
	if view == nil {
		return
	}
	r.mu.Lock()
	pending := r.hasScoped(nil) || len(r.pgOffers) > 0 || view.next != nil && len(view.next.bounds) > 0
	for _, state := range r.pgStates {
		pending = pending || state.Active != nil
	}
	for _, t := range r.txns {
		pending = pending || r.active(t)
	}
	r.mu.Unlock()
	for _, d := range view.descriptions {
		if d.DeletionComplete {
			continue
		}
		pending = pending || d.State == BucketDeleting
		id := client.ID(newVolumeID(d.ID))
		if view.placement != nil && view.placement.counters[id].unbound && (view.next == nil || view.next.bounds[id][1] == 0) {
			for _, row := range view.placement.bucketEntries(id) {
				if unboundPrimary(row) && view.recoveryOrigin(id, row) == nil {
					r.requestRebuild()
					return
				}
			}
		}
		if d.Policy.StorageStrategy == "ram" || (d.DesiredPolicy != nil || d.CloneDetach) && len(view.next.bucketEntries(client.ID(newVolumeID(d.ID)))) == 0 {
			r.requestRebuild()
			return
		}
	}
	if r.server.drainPending() {
		r.requestRebuild()
	} else if pending {
		r.needRebuild.Store(true)
		r.signalRebuild()
	}
}

func (r *rangeManager) runPGWorker(group string, w pgRebuildWorker) {
	defer r.server.workers.Done()
	var retry, maintenance <-chan time.Time
	solve := false
	for {
		maintenanceOnly := false
		select {
		case <-r.server.ctx.Done():
			return
		case <-w.stop:
			return
		case <-w.wake:
			solve = true
		case <-w.resume:
		case <-retry:
		case <-maintenance:
			maintenanceOnly = true
		}
		maintenance = nil
		if !maintenanceOnly {
			retry = nil
		}
		catalog, release := r.pinPGCatalog()
		if catalog != nil {
			view := r.server.currentSystem.Load()
			// A reason received during movement belongs to the next pass.
			// Progress notifications alone never request a new plan.
			pending := r.unfinished(catalog, group, view)
			if !maintenanceOnly && (solve || pending) {
				canSolve := solve && !pending
				if err := r.advanceGroup(catalog, group, canSolve); err != nil {
					retry = time.After(time.Second)
				} else if canSolve {
					solve = false
				}
			}
			// The cluster-wide worker covers former owners outside a bucket's
			// current group. Continue unfinished work without another solve.
			if group == "" && catalog.reclaim {
				maintenance = r.server.continueReclamation(catalog.sequence)
			}
		}
		release()
	}
}

func (r *rangeManager) advanceGroup(c *pgRebuildCatalog, group string, solve bool) (result error) {
	s := r.server
	ctx := s.ctx
	view, cur := s.currentSystem.Load(), s.placement.Load()
	if view == nil || cur == nil {
		return errControlConflict
	}
	gid := client.ID(newVolumeID(group))
	if err := r.retireOffer(gid); err != nil {
		return err
	}
	if p, ok := r.interruptedSource(gid); ok {
		closed, err := r.cancelDeletedBucketRound(ctx, p)
		if err != nil {
			return err
		}
		if !closed {
			r.mu.Lock()
			t := r.txns[p.id()]
			cancel := t == nil || t.aborted
			r.mu.Unlock()
			if cancel {
				if err := r.abortPG(ctx, p); err != nil {
					return err
				}
			} else if err := r.move(ctx, p); err != nil {
				return err
			}
		}
	}
	ds := c.groups[group]
	next := view.next
	scoped := r.scoped(group)
	if scoped != nil {
		if scoped.Stage != scopeLive {
			if scoped.Coordinator != r.node {
				return nil
			}
			return r.publishScope(ctx, scoped)
		}
		next = scoped.image
	}
	var plans []rangePlan
	r.mu.Lock()
	for _, d := range ds {
		for _, t := range r.activeBucketLocked(newVolumeID(d.ID)) {
			if t.plan.Source == r.node && r.active(t) {
				plans = append(plans, t.plan)
			}
		}
	}
	r.mu.Unlock()
	pending := false
	if len(plans) == 0 {
		for _, d := range ds {
			id := client.ID(newVolumeID(d.ID))
			// A recovered catalog from an older node can still contain this NEXT.
			if d.State == BucketDeleting && len(d.ClonePeers) == 0 {
				continue
			}
			for _, row := range next.bucketEntries(id) {
				pending = true
				before, ok := s.routingPatch(volume.ID(id), volume.ObjectID(row.Start))
				if !ok || len(before.Entries[0].Locations) == 0 {
					return errControlConflict
				}
				if before.Entries[0].Locations[0].Node != r.node {
					continue
				}
				target := placementTarget{shape: placementShape{id, row.Start, row.PrefixBits, len(row.Locations)}, description: d, locations: row.Locations}
				if placementTargetSatisfied(target, before.Entries[0]) {
					continue
				}
				p, ok := r.diffPlacementTarget(target, before)
				if !ok {
					return errControlConflict
				}
				plans = append(plans, p)
			}
		}
	}
	if len(plans) > 0 {
		var wg sync.WaitGroup
		var failed sync.Once
		var failure error
		slots := make(chan struct{}, 4)
		g, err := s.cowTopology()
		if err != nil {
			return err
		}
		started := map[placementShape]bool{}
		for _, p := range plans {
			if p.familyMove() && len(g.graph[volume.ID(p.Before.Bucket)]) > 0 {
				key := placementShape{bucket: client.ID(g.graph.component(volume.ID(p.Before.Bucket))[0]), start: p.Moving.Start, bits: p.Moving.PrefixBits}
				if started[key] {
					continue
				}
				started[key] = true
			}
			slots <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-slots }()
				if e := r.move(ctx, p); e != nil {
					failed.Do(func() { failure = e })
				}
			}()
		}
		wg.Wait()
		if failure != nil {
			return failure
		}
		r.resumePG(group)
		return nil
	}
	if len(ds) == 0 {
		return nil
	}
	members, err := r.placementMembers(ds[0])
	if err != nil {
		return err
	}
	if !hasControlNode(members, r.node) {
		return nil
	}
	coordinator := r.groupCoordinator(view, group)
	if coordinator == (client.ID{}) {
		var release func()
		coordinator, release, err = r.offerPlanning(ctx, view, ds[0], members)
		if err != nil {
			return err
		}
		defer release()
	}
	if view.manifest.Sequence == c.sequence {
		for _, d := range ds {
			if d.CloneDetach {
				if len(next.bucketEntries(client.ID(newVolumeID(d.ID)))) == 0 {
					continue
				}
			} else if pending || d.State != BucketDeleting {
				continue
			}
			if !deletingCowLeaf(d) {
				if err := r.preserveChildren(ctx, c, view, d); err != nil {
					return err
				}
				if !c.cloneProgress(newVolumeID(d.ID)).done {
					r.resumePG(group)
					return nil
				}
			}
			if coordinator == r.node {
				return r.advanceDeletion(ctx, view, d)
			}
			break
		}
	}
	if coordinator != r.node {
		return r.forwardPressure(ctx, coordinator, ds)
	}
	if !pending {
		if !solve {
			return nil
		}
		if view.manifest.Sequence != c.sequence {
			return nil
		}
		load, _ := r.loads.Load(group)
		targets, err := r.coordinatedTargets(c, group)
		if err != nil {
			return err
		}
		defer func() {
			if result == nil && !targets.refine && !targets.partial {
				r.consumePressure(targets.pressure)
				if load != nil {
					r.consumeLoad(group, load.(*loadTrigger))
				}
			}
		}()
		if targets.pending != 0 {
			// A new topology, policy or pressure event retries an infeasible plan.
			return nil
		}
		if !slices.ContainsFunc(targets.targets, func(t placementTarget) bool {
			row, ok := cur.lookup(t.shape.bucket, t.shape.start)
			return !ok || row.PrefixBits != t.shape.bits || row.Runtime != t.runtime || !placementTargetSatisfied(t, row) || row.PolicyVersion != quotaPolicy(t.description).Version
		}) {
			return nil
		}
		if targets.partial {
			defer func() {
				if result == nil {
					r.continueSolve.Store(group, true)
				}
			}()
		}
		intent := &generationIntent{view, cur, targets}
		if !targets.refine && !targets.partial && group != "" && len(members) < len(view.manifest.Membership.Members) && !slices.ContainsFunc(ds, func(d BucketDescription) bool {
			return d.DesiredPolicy != nil || d.CloneDetach || d.State == BucketDeleting
		}) {
			return r.startScope(ctx, group, members, intent)
		}
		ctx = context.WithValue(ctx, generationIntentKey{}, intent)
	} else {
		ctx = context.WithValue(ctx, completedGroupKey{}, group)
		refined := false
		for _, d := range ds {
			id := client.ID(newVolumeID(d.ID))
			for _, row := range next.bucketEntries(id) {
				old, ok := cur.lookup(id, row.Start)
				if !ok || !slices.Equal(row.Locations, old.Locations) {
					return errControlConflict
				}
				if row.Start != old.Start || row.PrefixBits != old.PrefixBits {
					// Only the solver's one-bit refinement can complete without
					// a handoff. No change of owner, epoch, policy or runtime.
					if scoped != nil || row.PrefixBits != old.PrefixBits+1 || old.PrefixBits >= 256 || row.PolicyVersion != old.PolicyVersion {
						return errControlConflict
					}
					old.Start, old.PrefixBits = row.Start, row.PrefixBits
					if !sameRangeAuthority(old, row) {
						return errControlConflict
					}
					refined = true
				}
			}
		}
		if refined {
			ctx = context.WithValue(ctx, refinementKey{}, true)
		}
	}
	if scoped != nil {
		return r.publishScope(ctx, scoped)
	}
	s.controller.mu.Lock()
	defer s.controller.mu.Unlock()
	if s.currentSystem.Load() != view {
		return errControlConflict
	}
	var build func() (*adminDraft, error)
	more := ctx.Value(refinementKey{}) == true
	if pending && !more && slices.ContainsFunc(ds, func(d BucketDescription) bool { return d.DesiredPolicy != nil }) {
		for _, d := range ds {
			if d.DesiredPolicy == nil {
				continue
			}
			id := client.ID(newVolumeID(d.ID))
			for _, row := range cur.bucketEntries(id) {
				goal, ok := view.next.lookup(id, row.Start)
				if !ok || goal.PolicyVersion != d.DesiredPolicy.Version {
					more = true
					break
				}
			}
		}
	}
	if pending && !more && slices.ContainsFunc(ds, func(d BucketDescription) bool { return d.DesiredPolicy != nil }) {
		if c.sequence != view.manifest.Sequence || cur != s.placement.Load() {
			return errControlConflict
		}
		build = func() (*adminDraft, error) { return s.completePolicies(view, cur, group, ds) }
	}
	_, _, err = s.controller.change(ctx, nil, build)
	if err == nil && (more || pending && s.drainPending()) {
		r.continueSolve.Store(group, true)
	}
	_, continued := r.continueSolve.Load(group)
	if _, loaded := r.loads.Load(group); err == nil && (continued || loaded || pending && r.hasPressure(ds)) {
		r.needRebuild.Store(true)
		r.signalRebuild()
	}
	return err
}

// Promote the group and its bucket policies in the same catalog commit that
// retires NEXT. No subset of the affected ranges can authorize a policy raise.
func (s *Server) completePolicies(view *systemView, cur *placementImage, group string, ds []BucketDescription) (*adminDraft, error) {
	var changes []BucketDescription
	for _, d := range ds {
		if d.DesiredPolicy == nil {
			continue
		}
		id := client.ID(newVolumeID(d.ID))
		rows := cur.bucketEntries(id)
		if len(rows) == 0 {
			return nil, errControlConflict
		}
		for _, row := range rows {
			target, ok := view.next.lookup(id, row.Start)
			if !ok || target.PolicyVersion != d.DesiredPolicy.Version || target.PrefixBits != row.PrefixBits || !slices.Equal(row.Locations, target.Locations) || !validCopies(*d.DesiredPolicy, view.manifest.Membership, view.groupImage, row) {
				return nil, errControlConflict
			}
		}
		d = cloneBucketDescription(d)
		d.Policy, d.DesiredPolicy = *d.DesiredPolicy, nil
		for i, r := range d.Receipts {
			if r.Running && r.Opcode == client.BucketSetPolicy {
				d.Receipts[i].Running = false
				d.Receipts[i].Status = 200
			}
		}
		changes = append(changes, d)
	}
	draft, err := s.catalogDraft(changes)
	if err != nil {
		return nil, err
	}
	preview := draft.server
	obj := preview.placementGroups.Load().object
	obj.Groups = slices.Clone(obj.Groups)
	obj.Receipts = slices.Clone(obj.Receipts)
	for i, g := range obj.Groups {
		if g.ID != group || g.Desired == nil {
			continue
		}
		g.Effective, g.Desired = *g.Desired, nil
		g.Revision++
		obj.Groups[i] = g
		for j, r := range obj.Receipts {
			if r.Target == group && r.Running {
				obj.Receipts[j].Running = false
				obj.Receipts[j].Status = 200
			}
		}
		if err = preview.savePlacementGroups(obj); err != nil {
			draft.close()
			return nil, err
		}
	}
	return draft, nil
}

func (s *Server) catalogDraft(changes []BucketDescription) (*adminDraft, error) {
	s.opMu.Lock()
	preview, err := s.newAdminPreview()
	s.opMu.Unlock()
	if err != nil {
		return nil, err
	}
	draft := &adminDraft{server: preview, status: 200}
	if err = preview.buckets.saveBatch(changes); err != nil {
		draft.close()
		return nil, err
	}
	return draft, nil
}

// A leaf has no dependent data. Publish both ends of the unlink before
// admitting reclamation. Completion requires the exact deletion revision
// from every member, including nodes outside the current placement group.
func (r *rangeManager) advanceDeletion(ctx context.Context, view *systemView, d BucketDescription) error {
	s := r.server
	id := newVolumeID(d.ID)
	d = cloneBucketDescription(d)
	var changes []BucketDescription
	if d.State == BucketDeleting && len(d.ClonePeers) == 0 || len(d.ClonePeers) > 0 && !deletingCowLeaf(d) {
		var e client.Encoder
		e.Blob(nil)
		e.ID(client.ID(id))
		e.U64(d.Revision)
		members := membershipIDs(view.manifest.Membership)
		if len(d.ClonePeers) > 0 {
			var err error
			members, err = r.placementMembers(d)
			if err != nil {
				return err
			}
			e.U64(view.manifest.Sequence)
		}
		for _, m := range members {
			var err error
			if m == r.node {
				_, err = s.purgeDeletedBucket(e.B, r.node)
			} else {
				_, err = (peerControlParticipants{runtime: s.control}).call(ctx, m, peerBucketPurge, e.B)
			}
			if err != nil {
				return err
			}
		}
	}
	if len(d.ClonePeers) > 0 {
		var err error
		changes, err = s.unlinkClone(d)
		if err != nil {
			return err
		}
		d.ClonePeers = nil
	} else if d.State == BucketDeleting {
		d.DeletionComplete = true
		for i, receipt := range d.Receipts {
			if receipt.Running {
				d.Receipts[i].Running = false
				d.Receipts[i].Status = 409
				if receipt.Opcode == client.BucketDelete {
					d.Receipts[i].Status = 200
				}
			}
		}
	}
	if d.CloneDetach {
		for i := range d.Receipts {
			if d.Receipts[i].Opcode == client.BucketDetach {
				d.Receipts[i].Status = 200
				d.Receipts[i].Running = false
			}
		}
		d.CloneDetach = false
	}
	s.controller.mu.Lock()
	defer s.controller.mu.Unlock()
	if view != s.currentSystem.Load() {
		return errControlConflict
	}
	_, _, err := s.controller.change(ctx, nil, func() (*adminDraft, error) { return s.catalogDraft(append(changes, d)) })
	return err
}

func (s *Server) publishedKeyStep(key volume.Key) (rangePlan, bool) {
	view := s.currentSystem.Load()
	if view == nil {
		return rangePlan{}, false
	}
	row, ok := view.next.lookup(client.ID(key.Bucket), client.ObjectID(key.Object))
	if !ok && s.scopes != nil {
		if active, found := s.scopes.scopeBuckets.Load(client.ID(key.Bucket)); found {
			row, ok = active.(*scopeDecision).image.lookup(client.ID(key.Bucket), client.ObjectID(key.Object))
		}
	}
	if !ok {
		return rangePlan{}, false
	}
	current, ok := s.routingPatch(key.Bucket, key.Object)
	if !ok || s.currentSystem.Load() != view {
		return rangePlan{}, false
	}
	b, err := s.Bucket(key.Bucket)
	if err != nil {
		return rangePlan{}, false
	}
	desc := b.storageDescription()
	if desc.State == BucketDeleting && len(desc.ClonePeers) == 0 {
		return rangePlan{}, false
	}
	target := placementTarget{description: desc, shape: placementShape{current.Bucket, row.Start, row.PrefixBits, len(row.Locations)}, locations: row.Locations}
	return publishedStep(target, current)
}

func (c *clusterController) applyTargets(view *systemView, policies *placementGroupImage, intent *generationIntent, next map[client.ID][]client.RangeEntry) error {
	for _, t := range intent.plan.targets {
		id := t.shape.bucket
		if _, present := intent.current.bounds[id]; !present {
			continue
		}
		if _, exists := view.next.bounds[id]; exists {
			return errControlConflict
		}
		rows := next[id]
		if rows == nil {
			rows = intent.current.bucketEntries(id)
		}
		index := slices.IndexFunc(rows, func(row client.RangeEntry) bool {
			return (rangePlan{Moving: row}).contains(volume.ObjectID(t.shape.start))
		})
		if intent.plan.refine {
			if index < 0 || rows[index].PrefixBits+1 != t.shape.bits || !slices.Equal(rows[index].Locations, t.locations) {
				return errControlConflict
			}
			left, right, err := client.SplitRange(rows[index])
			if err != nil {
				return err
			}
			rows[index] = left
			next[id] = slices.Insert(rows, index+1, right)
			continue
		}
		if index < 0 || rows[index].Start != t.shape.start || rows[index].PrefixBits != t.shape.bits {
			return errControlConflict
		}
		row := &rows[index]
		goal := quotaPolicy(t.description)
		if placementTargetSatisfied(t, *row) && row.PolicyVersion == goal.Version {
			// Detach is dependency work even if storage stays on the same volume.
			if t.description.CloneDetach {
				next[id] = rows
			}
			continue
		}
		row.Locations = t.locations
		row.OwnerEpoch++
		row.PolicyVersion = goal.Version
		row.Runtime = t.runtime
		if row.OwnerEpoch == 0 || !c.server.validGoal(goal, view.manifest.Membership, policies, *row) {
			return errControlConflict
		}
		next[id] = rows
	}
	return nil
}
