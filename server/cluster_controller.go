// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"path/filepath"
	"slices"
	"sort"
	"sync"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type clusterController struct {
	finishedExclusions map[client.ID]bool
	stopSender         func(context.Context, client.ID, []byte) error
	stopNotified       map[client.ID]shutdownDelivery
	mu                 sync.Mutex
	server             *Server
	coordinator        *controlCoordinator
	wake               chan struct{}
}

func (s *Server) initClusterControl(dataDir string) error {
	node, _ := parseID(s.cfg.Node.ID)
	cluster, _ := parseID(s.cfg.ClusterID)
	base := controlBase{Membership: client.Membership{Epoch: 1, Cluster: client.ID(cluster), Members: []client.Member{{ID: client.ID(node), Addresses: []string{s.localAddress()}}}}, Generation: s.cfg.Generation, MapRevision: s.cfg.Generation}
	if s.cfg.JoinPending {
		base = controlBase{Membership: client.Membership{Cluster: client.ID(cluster)}}
	}
	var initial *controlBase
	if s.cfg.ControlVersion == 0 {
		initial = &base
	} else if s.cfg.ControlVersion != 1 {
		return volume.ErrUnsupported
	}
	ledger, err := openControlLedger(filepath.Join(dataDir, "control.stqr"), cluster, node, initial)
	if err != nil {
		return err
	}
	if err = s.configureVolumeMemory(ledger.journal.store); err != nil {
		ledger.journal.close()
		return err
	}
	s.control = &controlRuntime{server: s, ledger: ledger, install: s.installSystemView}
	s.controller = &clusterController{server: s, wake: make(chan struct{}, 1)}
	s.controller.coordinator = &controlCoordinator{ledger: ledger, participants: peerControlParticipants{runtime: s.control}}
	s.cfg.ControlVersion = 1
	if err := saveConfig(s.configPath, s.cfg); err != nil {
		return err
	}
	return s.control.restore()
}

func (s *Server) localAddress() string {
	if s.cfg.Node.Advertise != "" {
		return s.cfg.Node.Advertise
	}
	host, port, err := net.SplitHostPort(s.cfg.Node.Listen)
	if err != nil {
		return "http://127.0.0.1:7419"
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port)
}

func (c *clusterController) initialCheckpoint() error {
	l := c.coordinator.ledger
	l.mu.Lock()
	base := cloneControlBase(l.current)
	pending := l.request != nil
	l.mu.Unlock()
	if pending {
		// Remote transports start after Open. A recovering coordinator must be
		// reachable first so its required peers can reconnect; the worker then
		// resumes this exact request. Initial self-bootstrap has no dependency.
		r := c.coordinator.requestSnapshot()
		if base.Sequence == 0 && r != nil && len(r.Claim.Required) == 1 && r.Claim.Required[0] == l.node {
			_, err := c.resume(c.server.ctx)
			return err
		}
		return nil
	}
	if base.Membership.Epoch == 0 || base.Sequence != 0 {
		return nil
	}
	// A discovery-only node has a catalog but no previous assignment.
	// Use the ledger's initial membership as the solver's empty baseline.
	s := c.server
	if s.currentSystem.Load() == nil && len(s.bucketSnapshots()) > 1 {
		empty, err := buildPlacement(nil)
		if err != nil {
			return err
		}
		idx, err := s.accountIndex()
		if err != nil {
			return err
		}
		accounts, err := json.Marshal(idx.image)
		if err != nil {
			return err
		}
		s.placement.Store(empty)
		s.currentSystem.Store(&systemView{accounts: accounts, manifest: systemManifest{Membership: base.Membership, Generation: base.Generation, Revision: base.MapRevision}, groupImage: s.placementGroups.Load(), placement: empty})
	}
	_, _, err := c.change(c.server.ctx, nil, nil)
	return err
}

func (c *clusterController) start() {
	c.notify()
	s := c.server
	s.workers.Add(1)
	go func() {
		defer s.workers.Done()
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-c.wake:
			}
			c.mu.Lock()
			_, _ = c.resume(s.ctx)
			c.finishExclusionReceipts()
			if c.processClusterShutdown(s.ctx) {
				c.mu.Unlock()
				continue
			}
			s.mu.RLock()
			draining := s.cfg.Node.Draining
			s.mu.RUnlock()
			if !s.joinPending() && !s.retiring() && !s.shortStopping.Load() {
				if !draining {
					c.admitDiscovered(s.ctx)
				}
			}
			c.mu.Unlock()
		}
	}()
}

// Directory/transport liveness is not membership. Only a committed change
// admits a candidate. A missing old member leaves this operation pending.
func (c *clusterController) admitDiscovered(ctx context.Context) {
	l := c.coordinator.ledger
	l.mu.Lock()
	base := cloneControlBase(l.current)
	busy := l.request != nil || l.slot != nil
	l.mu.Unlock()
	if busy || base.Membership.Epoch == 0 {
		return
	}
	s := c.server
	s.peerStatsMu.RLock()
	var peers []*peerConnection
	for _, observation := range s.peerStats {
		if observation.online && observation.connection.Capabilities&client.CapabilityClusterControl != 0 {
			peers = append(peers, observation.connection)
		}
	}
	s.peerStatsMu.RUnlock()
	sort.Slice(peers, func(i, j int) bool { return bytes.Compare(peers[i].Node[:], peers[j].Node[:]) < 0 })
	for _, peer := range peers {
		if hasControlNode(membershipIDs(base.Membership), peer.Node) {
			continue
		}
		if !supportsRecoveryOrigins(s.currentSystem.Load(), peer.Capabilities) || !supportsQuotaPolicies(s.currentSystem.Load(), peer.Capabilities) || !supportsReplicaPolicies(s.currentSystem.Load(), peer.Capabilities) {
			// Do not bind a join that cannot decode the immutable parent graph.
			// It may reconnect after upgrading; no membership reset is implied.
			continue
		}
		info, err := c.info(ctx, peer.Node)
		if err != nil || info.base.Membership.Epoch != 0 {
			continue
		}
		next := base.Membership
		next.Epoch++
		next.Members = append(append([]client.Member{}, base.Membership.Members...), client.Member{ID: peer.Node, Addresses: c.addresses(peer.Node)})
		sort.Slice(next.Members, func(i, j int) bool { return bytes.Compare(next.Members[i].ID[:], next.Members[j].ID[:]) < 0 })
		_, _, _ = c.change(ctx, &next, nil)
		return
	}
}

func (c *clusterController) addresses(node client.ID) []string {
	image := c.server.directory.Load()
	if image != nil {
		for _, known := range image.Nodes {
			if known.Node == node {
				return append([]string{}, known.Addresses...)
			}
		}
	}
	if node == c.coordinator.ledger.node {
		return []string{c.server.localAddress()}
	}
	return nil
}

// change runs with the local controller mutex held (Open is single threaded).
// The builder is isolated; no live account/catalog mutation precedes COMMIT.
func (c *clusterController) change(ctx context.Context, next *client.Membership, build func() (*adminDraft, error)) ([]byte, int, error) {
	return c.changeScoped(ctx, next, build, nil, nil, nil)
}

func (c *clusterController) changeWithShutdown(ctx context.Context, next *client.Membership, build func() (*adminDraft, error), stop *clusterShutdown) ([]byte, int, error) {
	return c.changeScoped(ctx, next, build, stop, nil, nil)
}
func (c *clusterController) changeWithExclusion(ctx context.Context, next *client.Membership, build func() (*adminDraft, error), stop *clusterShutdown, exclusion *controlExclusion) ([]byte, int, error) {
	return c.changeScoped(ctx, next, build, stop, exclusion, nil)
}

func (s *Server) blocksPlacement(claim controlClaim, id client.ID) bool {
	return hasControlNode(claim.Placement, id) || claim.Exclusion != nil
}
func (c *clusterController) changeScoped(ctx context.Context, next *client.Membership, build func() (*adminDraft, error), stop *clusterShutdown, exclusion *controlExclusion, placement []client.ID) ([]byte, int, error) {
	l := c.coordinator.ledger
	l.mu.Lock()
	base := cloneControlBase(l.current)
	l.mu.Unlock()
	membership := base.Membership
	kind := controlAdministration
	if stop != nil {
		kind = controlShutdown
	}
	if next != nil {
		membership = *next
		kind = controlMembership
	}
	required := membershipIDs(base.Membership)
	for _, id := range membershipIDs(membership) {
		if !hasControlNode(required, id) {
			required = append(required, id)
		}
	}
	if exclusion != nil {
		required = membershipIDs(membership)
		kind = controlForceDisconnect
	}
	// Check the exact ALL participants before binding any promises. Current
	// membership alone misses a freshly authenticated incompatible candidate.
	if err := c.server.requireUserQuotaCompatibility(ctx, required...); err != nil {
		return nil, 0, err
	}
	sort.Slice(required, func(i, j int) bool { return bytes.Compare(required[i][:], required[j][:]) < 0 })
	sort.Slice(placement, func(i, j int) bool { return bytes.Compare(placement[i][:], placement[j][:]) < 0 })
	claim, err := c.coordinator.beginScoped(ctx, kind, required, exclusion, placement)
	if err != nil {
		if claim.Round.Attempt != 0 {
			// beginScoped persisted this request before sending RESERVE.
			// A conflicting round can finish without another peer event,
			// and even a lost first reply may hide a durable reservation.
			// Abort on all participants, retaining the request until proven.
			if c.coordinator.cancelBuilding(ctx) != nil {
				c.notify()
			}
		}
		return nil, 0, err
	}
	return c.finishReservedChange(ctx, claim, membership, kind, next, build, stop, exclusion)
}

func (c *clusterController) finishReservedChange(ctx context.Context, claim controlClaim, membership client.Membership, kind uint16, next *client.Membership, build func() (*adminDraft, error), stop *clusterShutdown, exclusion *controlExclusion) ([]byte, int, error) {
	l := c.coordinator.ledger
	required := claim.Required
	base := cloneControlBase(claim.Base)
	if next == nil {
		membership = base.Membership
	}
	building := true
	defer func() {
		if building {
			if exclusion != nil && exclusion.Restore != nil {
				request := c.coordinator.requestSnapshot()
				if request != nil && request.Proposal == nil {
					if c.coordinator.cancelBuilding(ctx) == nil {
						c.server.opMu.Lock()
						if op, err := c.server.operation(exclusion.Operation.String()); err == nil {
							_, _ = c.server.finishOperation(op, fail(409, "takeover cancelled before READY; check volume, placement and quota prerequisites"))
						}
						c.server.opMu.Unlock()
					}
				} else {
					c.coordinator.suspendBuilding()
				}
			} else if exclusion != nil {
				c.coordinator.suspendBuilding()
			} else {
				_ = c.coordinator.cancelBuilding(ctx)
			}
		}
	}()
	// Ordinary global metadata only checkpoints the NULL rebuild scope.
	// Membership/shutdown/exclusion are explicit barriers across all scopes.
	var recovered []forceRecoveredRange
	if exclusion != nil {
		if err := l.startForceConstruction(claim); err != nil {
			return nil, 0, err
		}
		wire, err := marshalControlClaim(claim)
		if err != nil {
			return nil, 0, err
		}
		for _, node := range required {
			if _, err := (peerControlParticipants{runtime: c.server.control}).call(ctx, node, peerForceConstruction, wire); err != nil {
				return nil, 0, err
			}
		}
		if recovered, err = c.reconcileExcludedScopes(ctx, claim); err != nil {
			return nil, 0, err
		}
	}
	if c.server.scopes != nil {
		if exclusion != nil {
			for _, node := range required {
				if err := c.server.scopes.syncArchiveFrom(ctx, node); err != nil {
					return nil, 0, err
				}
			}
		} else {
			var err error
			if kind == controlMembership || claim.GlobalBarrier {
				err = c.server.scopes.syncArchives(ctx)
			} else {
				err = c.server.scopes.syncGlobalArchives(ctx)
			}
			if err != nil {
				return nil, 0, err
			}
		}
		if kind == controlMembership || claim.GlobalBarrier || exclusion != nil {
			for _, g := range c.server.placementGroups.Load().object.Groups {
				id, e := bucketID(g.ID)
				if e != nil || id == systemPlacementGroup {
					continue
				}
				for _, node := range required {
					if err := c.server.scopes.syncPGArchive(ctx, node, client.ID(id)); err != nil {
						return nil, 0, err
					}
				}
			}
		}
	}
	var err error
	roots := make(map[client.ID]volume.ID)
	for _, node := range required {
		info, err := c.info(ctx, node)
		if err != nil {
			return nil, 0, err
		}
		roots[node] = info.root
	}
	source := c.server
	var maxRAMPercent *uint64
	status := 200
	var result []byte
	if build != nil {
		draft, err := build()
		if err != nil {
			return nil, 0, err
		}
		if draft != nil {
			defer draft.close()
			source = draft.server
			maxRAMPercent = draft.maxRAMPercent
			result, status = draft.result, draft.status
		}
	}
	descriptions := source.bucketSnapshots()
	if source != c.server && c.server.scopes != nil {
		if err := c.server.scopes.validateReplicaDemand(source.placementGroups.Load(), descriptions, membership); err != nil {
			return nil, 0, err
		}
	}
	if err := c.server.requireQuotaCapabilities(descriptions, required); err != nil {
		return nil, 0, err
	}
	intent, _ := ctx.Value(generationIntentKey{}).(*generationIntent)
	if intent == nil {
		intent = &generationIntent{}
	}
	policies := source.placementGroups.Load()
	patches, err := c.plannedPatches(ctx, membership, descriptions, policies, intent)
	if err != nil {
		return nil, 0, err
	}
	replicated := replicaPoliciesRequired(descriptions) || intent.plan != nil && slices.ContainsFunc(intent.plan.targets, func(t placementTarget) bool { return len(t.locations) > 1 })
	if err := c.server.requireReplicaCapabilities(replicated, required); err != nil {
		return nil, 0, err
	}
	origins, err := c.server.recoveryOriginsForChange(patches, exclusion)
	if err != nil {
		return nil, 0, err
	}
	if exclusion != nil {
		// Seal the proven handoff cuts before computing an exclusion. The
		// interrupted generation cannot be resumed under a different membership.
		routing := c.server.placement.Load()
		for i, p := range patches {
			if routing.progress[p.Bucket] != nil {
				patches[i].Entries = routing.bucketEntries(p.Bucket)
			}
		}
		if err := c.applyRecoveredRanges(patches, recovered); err != nil {
			return nil, 0, err
		}
		origins, err = c.server.recoveryOriginsForChange(patches, exclusion)
		if err != nil {
			return nil, 0, err
		}
		if exclusion.RecoverOnly {
			if err := c.collectRecoveryCancellations(ctx, claim, origins); err != nil {
				return nil, 0, err
			}
		}
		if err := c.solveRecoveryPlacement(ctx, patches, descriptions, claim, origins, recovered); err != nil {
			return nil, 0, err
		}
	}
	var reserves []quotaPhysicalReservation
	// A joining member has no existing placement or credit. Preserve
	// established guarantees while the current owners continue writing.
	if stop != nil || claim.addsMembers() {
		if current := c.server.currentSystem.Load(); current != nil {
			reserves = append(reserves, current.manifest.QuotaReserves...)
		}
	} else {
		reserves, err = c.plannedReservations(ctx, claim, membership, descriptions, source)
		if err != nil {
			return nil, 0, err
		}
	}
	bundle, err := source.captureSystemImage(membership, base.Sequence+1, base.Generation, base.MapRevision, roots, patches, reserves)
	if err != nil {
		return nil, 0, err
	}
	if maxRAMPercent == nil {
		if current := c.server.currentSystem.Load(); current != nil && current.manifest.MaxRAMPercent != 0 {
			value := current.manifest.MaxRAMPercent
			maxRAMPercent = &value
		}
	}
	if maxRAMPercent != nil {
		if err := setBundleMaxRAM(bundle, *maxRAMPercent); err != nil {
			return nil, 0, err
		}
	}
	if err := c.server.preserveQuotaProtocol(bundle, descriptions); err != nil {
		return nil, 0, err
	}
	if err := c.server.preserveReplicaProtocol(bundle, replicated); err != nil {
		return nil, 0, err
	}
	if err := setRecoveryBundle(bundle, origins); err != nil {
		return nil, 0, err
	}
	if exclusion == nil {
		err = c.attachNext(bundle, patches, policies, intent, descriptions)
	}
	if err != nil {
		return nil, 0, err
	}
	if err := c.attachScopeGenerations(bundle, descriptions); err != nil {
		return nil, 0, err
	}
	allocations, err := c.plannedQuotaAllocations(ctx, claim, bundle)
	if err != nil {
		return nil, 0, err
	}
	if err := setBundleQuotas(bundle, allocations); err != nil {
		return nil, 0, err
	}
	if stop != nil {
		stop.Coordinator, stop.Sequence, stop.Membership = l.node, base.Sequence+1, membership.Epoch
		if err := setBundleShutdown(bundle, stop); err != nil {
			return nil, 0, err
		}
	}
	if err = c.server.stageSystemBundle(bundle); err != nil {
		return nil, 0, err
	}
	e := client.Encoder{}
	e.V(uint64(status))
	e.Blob(result)
	proposal := controlProposal{Claim: claim, Kind: kind, Image: [32]byte(bundle.Root), NextMembership: next}
	if exclusion == nil && quotaPoliciesRequired(descriptions) {
		// No irreversible requester result until ALL resource reservations are READY.
		// A participant's 507 still takes the existing durable ALL-abort path.
		for _, node := range required {
			if node != l.node {
				if err := c.sendBundle(ctx, node, bundle); err != nil {
					return nil, 0, err
				}
			}
		}
		err = c.coordinator.preparedAll(ctx, proposal, e.B)
	} else {
		err = c.coordinator.prepared(ctx, proposal, e.B)
	}
	if err != nil {
		return nil, 0, err
	}
	building = false
	public, err := c.resume(ctx)
	if err != nil {
		return nil, 0, err
	}
	d := client.Decoder{B: public}
	status = int(d.V())
	result = d.Blob()
	if d.Done() != nil {
		return nil, 0, client.ErrProtocol
	}
	return result, status, nil
}

func (c *clusterController) resume(ctx context.Context) ([]byte, error) {
	r := c.coordinator.requestSnapshot()
	if r == nil {
		return nil, nil
	}
	if r.Kind == controlForceDisconnect && !r.ResultReady {
		return c.resumeExclusionBuild(ctx, r)
	}
	if r.ResultReady && r.Proposal != nil {
		bundle, err := c.server.exportSystemBundle(volume.ObjectID(r.Proposal.Image))
		if err != nil {
			return nil, err
		}
		for _, node := range r.Claim.Required {
			if node == c.coordinator.ledger.node {
				continue
			}
			if err := c.sendBundle(ctx, node, bundle); err != nil {
				return nil, err
			}
		}
	}
	return c.coordinator.resume(ctx)
}

func (s *Server) executeGlobalAdmin(m client.Message, actor principal) ([]byte, int, error) {
	c := s.controller
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.joinRequested.Load() {
		return nil, 503, fail(503, "node is joining another cluster")
	}
	if _, err := c.resume(s.ctx); err != nil {
		return nil, 0, err
	}
	var affected []client.ID
	if (m.Opcode == client.BucketDelete || m.Opcode == client.BucketDetach) && len(m.Body) >= 16 {
		s.opMu.Lock()
		_, authErr := s.requireBucketAdminOperation(m, actor)
		s.opMu.Unlock()
		if authErr != nil {
			return nil, 0, authErr
		}
		if err := s.requireDirectedCOWCompatibility(s.ctx); err != nil {
			return nil, 0, err
		}
	}

	if m.Opcode == client.UserQuotaSet {
		d := client.Decoder{B: m.Body}
		d.ID()
		if d.Err != nil {
			return nil, 0, client.ErrProtocol
		}
		revision := uint16(1)
		if len(m.Body) > 24 {
			revision = 2
		}
		if err := s.requireQuotaRevision(s.ctx, revision); err != nil {
			return nil, 0, err
		}
	}
	if m.Opcode == client.BucketSetQuota || m.Opcode == client.BucketSetPolicy {
		if len(m.Body) < 16 {
			return nil, 0, client.ErrProtocol
		}
		affected = []client.ID{client.ID(m.Body[:16])}
	}
	if m.Opcode == bucketSetPlacementGroup {
		d := client.Decoder{B: m.Body}
		schema := d.U16()
		id := d.ID()
		if d.Err != nil || schema != 1 && schema != 2 && schema != 3 {
			return nil, 0, client.ErrProtocol
		}
		affected = append(affected, id)
	}
	if m.Opcode == placementGroupSet {
		d := client.Decoder{B: m.Body}
		schema, group := d.U16(), d.ID()
		if d.Err != nil || schema != 1 && schema != 2 {
			return nil, 0, client.ErrProtocol
		}
		for _, desc := range s.bucketSnapshots() {
			if !desc.DeletionComplete && (desc.Policy.PlacementGroup == group.String() || desc.DesiredPolicy != nil && desc.DesiredPolicy.PlacementGroup == group.String()) {
				id, err := bucketID(desc.ID)
				if err != nil {
					return nil, 0, err
				}
				affected = append(affected, client.ID(id))
			}
		}
	}
	return c.changeScoped(s.ctx, nil, func() (*adminDraft, error) {
		draft, err := s.prepareAdminDraft(m, actor)
		if err != nil {
			return nil, err
		}
		return draft, nil
	}, nil, nil, affected)
}

func (c *clusterController) notify() {
	if c != nil {
		select {
		case c.wake <- struct{}{}:
		default:
		}
	}
}
