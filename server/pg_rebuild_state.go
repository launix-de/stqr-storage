// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"math"
	"reflect"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

const (
	peerPGRebuildRequest uint16 = 0x10a0
	peerPGRebuildState   uint16 = 0x10a1
	peerPGRebuildArchive uint16 = 0x10a2
	peerPGRebuildRanges  uint16 = 0x10a4
)

// A PG generation is a placement round, never an object content version. The
// immutable binding includes the PG, prior round, membership and policy mask.
// Journaled rounds retain their original coordinator across transport loss.
type pgRebuildRound struct {
	Cancelled                    bool `json:",omitempty"`
	Group                        client.ID
	ID, Parent                   [32]byte
	Generation, Membership, Mask uint64
	Members                      []client.ID
	Plan                         []byte
	Done                         client.Proof
	Commit                       *rangeCommit `json:",omitempty"`
}
type pgRebuildWork struct {
	Round   pgRebuildRound
	Started bool
	// First durable source cancellation, retained across journal replay. Older
	// writers could append duplicates; the first proof may already be accepted
	// by another participant and must not be replaced on a retry.
	Cancellation  client.Proof
	Cancellations map[client.Proof]bool
}
type pgRebuildState struct {
	Generation uint64
	Head       [32]byte
	Active     *pgRebuildWork
}
type pgRebuildRequest struct {
	Commit *rangeCommit `json:",omitempty"`
	Action uint8
	Plan   []byte
	Done   client.Proof
}
type pgRebuildStateRequest struct {
	Scope  *scopeDecision `json:",omitempty"`
	Action uint8
	Round  pgRebuildRound
}
type pgRebuildRuntime struct {
	gates        sync.Map // PG ID -> bounded coordinator gate
	leaseGates   sync.Map // bucket ID -> independent maintenance coordinator gate
	executionsMu sync.Mutex
	executions   map[[32]byte]*rangeExecution
	workersMu    sync.Mutex
	workers      map[string]pgRebuildWorker
}

type pgRebuildInfo struct {
	Generation   string      `json:"generation"`
	State        string      `json:"state"`
	Round        string      `json:"round,omitempty"`
	Coordinator  string      `json:"coordinator,omitempty"`
	Participants []client.ID `json:"participants,omitempty"`
}

func (r *rangeManager) pgInfo(group string) *pgRebuildInfo {
	id, err := bucketID(group)
	if err != nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	state := r.pgStates[client.ID(id)]
	out := &pgRebuildInfo{Generation: "0", State: "idle"}
	if state != nil {
		out.Generation = strconv.FormatUint(state.Generation, 10)
		if state.Active != nil {
			a := state.Active.Round
			out.State = "preparing"
			if state.Active.Started {
				out.State = "rebuilding"
			}
			out.Round = hex.EncodeToString(a.ID[:])
			out.Coordinator = a.Members[0].String()
			out.Participants = append([]client.ID(nil), a.Members...)
		}
	}
	if active := r.scoped(group); active != nil {
		out.State = "preparing"
		if active.Stage == scopeLive {
			out.State = "rebuilding"
		}
		out.Round = active.ID.String()
		out.Coordinator = active.Coordinator.String()
		out.Participants = append([]client.ID(nil), active.Members...)
	}
	return out
}
func (s *Server) pgMembers(d BucketDescription) ([]client.ID, uint64, error) {
	return pgMembersFrom(d, s.currentSystem.Load(), s.placementGroups.Load())
}
func pgMembersFrom(d BucketDescription, view *systemView, groups *placementGroupImage) ([]client.ID, uint64, error) {
	if view == nil || groups == nil {
		return nil, 0, fail(503, "PG membership unavailable")
	}
	policy := d.Policy
	mask, ok := groups.mask(policy.PlacementGroup, policy.PlacementMaskVersion)
	if !ok {
		return nil, 0, fail(503, "PG mask unavailable")
	}
	allowed := func(id client.ID) bool {
		if mask.NodeSelection == "all" {
			return true
		}
		for _, n := range mask.Nodes {
			if n.NodeID == id.String() {
				return n.Mode != VolumesWhitelist || len(n.Volumes) > 0
			}
		}
		return false
	}
	var members []client.ID
	for _, m := range view.manifest.Membership.Members {
		if allowed(m.ID) {
			members = append(members, m.ID)
		}
	}
	// A released PG migration may need both old and new masks until cutover.
	if d.DesiredPolicy != nil {
		next, ok := groups.mask(d.DesiredPolicy.PlacementGroup, d.DesiredPolicy.PlacementMaskVersion)
		if !ok {
			return nil, 0, fail(503, "target PG mask unavailable")
		}
		for _, m := range view.manifest.Membership.Members {
			eligible := next.NodeSelection == "all"
			for _, n := range next.Nodes {
				if n.NodeID == m.ID.String() && (n.Mode != VolumesWhitelist || len(n.Volumes) > 0) {
					eligible = true
				}
			}
			if eligible && !hasControlNode(members, m.ID) {
				members = append(members, m.ID)
			}
		}
	}
	sort.Slice(members, func(i, j int) bool { return bytes.Compare(members[i][:], members[j][:]) < 0 })
	if len(members) == 0 {
		return nil, 0, fail(503, "PG has no admitted participants")
	}
	return members, mask.Version, nil
}

func samePGRound(a, b pgRebuildRound) bool {
	return a.Group == b.Group && a.ID == b.ID && a.Parent == b.Parent && a.Generation == b.Generation && a.Membership == b.Membership && a.Mask == b.Mask && bytes.Equal(a.Plan, b.Plan) && equalIDs(a.Members, b.Members)
}
func samePGCompletion(a, b pgRebuildRound) bool {
	return samePGRound(a, b) && a.Cancelled == b.Cancelled && a.Done == b.Done && reflect.DeepEqual(a.Commit, b.Commit)
}
func equalIDs(a, b []client.ID) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
func validPGRound(a pgRebuildRound) bool {
	p, err := decodeRangePlan(a.Plan)
	if err != nil || a.Group == (client.ID{}) || a.ID != p.id() || a.Generation == 0 || a.Membership != p.Before.Membership || a.Mask == 0 || len(a.Members) == 0 || !hasControlNode(a.Members, p.Source) || !hasControlNode(a.Members, p.Target) {
		return false
	}
	for i, m := range a.Members {
		if m == (client.ID{}) || i > 0 && bytes.Compare(a.Members[i-1][:], m[:]) >= 0 {
			return false
		}
	}
	return true
}
func validPGCompletion(a pgRebuildRound) bool {
	if !validPGRound(a) {
		return false
	}
	p := mustDecodePGPlan(a.Plan)
	if a.Done.Node != p.Source || a.Done.RecordSequence == 0 {
		return false
	}
	if _, err := a.Done.MarshalBinary(); err != nil {
		return false
	}
	if a.Cancelled {
		return a.Commit == nil
	}
	if a.Commit == nil {
		return false
	}
	return (&rangeManager{}).validCommit(&rangeTxn{plan: p}, *a.Commit, true)
}

func (r *rangeManager) replayPG(kind uint16, a *pgRebuildRound, proof client.Proof) error {
	if a == nil || !validPGRound(*a) {
		return volume.ErrCorrupt
	}
	if r.pgStates == nil {
		r.pgStates = map[client.ID]*pgRebuildState{}
		r.pgRounds = map[[32]byte]pgRebuildRound{}
	}
	state := r.pgStates[a.Group]
	if state == nil {
		state = &pgRebuildState{}
		r.pgStates[a.Group] = state
	}
	if kind == rangePGSourceCancelled {
		if state.Active == nil || !samePGRound(state.Active.Round, *a) || proof.Node != mustDecodePGPlan(a.Plan).Source || proof.RecordSequence == 0 {
			return volume.ErrCorrupt
		}
		if state.Active.Cancellations == nil {
			state.Active.Cancellations = map[client.Proof]bool{}
		}
		state.Active.Cancellations[proof] = true
		if state.Active.Cancellation.RecordSequence == 0 {
			state.Active.Cancellation = proof
		}
		return nil
	}
	if kind == rangePGPrepared {
		if state.Active != nil || a.Generation != state.Generation+1 || a.Parent != state.Head {
			return volume.ErrCorrupt
		}
		state.Active = &pgRebuildWork{Round: *a}
		return nil
	}
	if (kind == rangePGImported || kind == rangePGCompleted) && !validPGCompletion(*a) {
		return volume.ErrCorrupt
	}
	if kind == rangePGImported {
		if state.Active != nil || a.Generation != state.Generation+1 || a.Parent != state.Head || a.Done.RecordSequence == 0 {
			return volume.ErrCorrupt
		}
	} else {
		if state.Active == nil || !samePGRound(state.Active.Round, *a) {
			return volume.ErrCorrupt
		}
		if kind == rangePGStarted {
			state.Active.Started = true
			delete(r.pgOffers, a.Group)
			return nil
		}
		if kind != rangePGCompleted || !state.Active.Started && !a.Cancelled || a.Done.RecordSequence == 0 {
			return volume.ErrCorrupt
		}
	}
	p, _ := decodeRangePlan(a.Plan)
	if a.Done.Node != p.Source {
		return volume.ErrCorrupt
	}
	if _, err := a.Done.MarshalBinary(); err != nil {
		return err
	}
	state.Generation = a.Generation
	state.Head = a.ID
	state.Active = nil
	delete(r.pgOffers, a.Group)
	r.pgRounds[a.ID] = *a
	r.pgOrder = append(r.pgOrder, a.ID)
	return nil
}
func (r *rangeManager) pgCall(ctx context.Context, node client.ID, opcode uint16, request any) ([]byte, error) {
	body, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	return (peerControlParticipants{runtime: r.server.control}).call(ctx, node, opcode, body)
}
func (s *Server) pgRebuildPeer(ctx context.Context, m client.Message, actor client.ID) ([]byte, error) {
	if m.Kind != client.Request || s.scopes == nil || len(m.Body) > client.MaxMessage-256 {
		return nil, client.ErrProtocol
	}
	r := s.scopes
	if m.Opcode == peerPGPlacement {
		return r.placementPeer(actor, m.Body)
	}
	if m.Opcode == peerPGRebuildRanges {
		var req pgArchiveRequest
		if json.Unmarshal(m.Body, &req) != nil {
			return nil, client.ErrProtocol
		}
		return r.archivePage(req.After, &req.Group)
	}
	if m.Opcode == peerPGRebuildArchive {
		return r.pgArchive(m.Body)
	}
	return r.handleGenerationProgress(ctx, m, actor)
}
func mustDecodePGPlan(wire []byte) rangePlan { p, _ := decodeRangePlan(wire); return p }

// Archives contain completed generations, including the complete prior binding.
// Only a contiguous chain can be imported; conflicting equal counters are fatal.
type pgArchiveRequest struct {
	Group client.ID
	After uint64
	Head  [32]byte
}

func (r *rangeManager) pgArchive(body []byte) ([]byte, error) {
	var req pgArchiveRequest
	if json.Unmarshal(body, &req) != nil {
		return nil, client.ErrProtocol
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if req.After > 0 {
		for _, id := range r.pgOrder {
			prior := r.pgRounds[id]
			if prior.Group == req.Group && prior.Generation == req.After && prior.ID != req.Head {
				return nil, errControlConflict
			}
		}
	}
	rounds := []pgRebuildRound{}
	for _, id := range r.pgOrder {
		a := r.pgRounds[id]
		if a.Group == req.Group && a.Generation > req.After {
			candidate, err := json.Marshal(append(rounds, a))
			if err != nil {
				return nil, err
			}
			if len(candidate) > 1<<20 && len(rounds) > 0 {
				break
			}
			rounds = append(rounds, a)
			if len(rounds) == 16 {
				break
			}
		}
	}
	return json.Marshal(rounds)
}
func (r *rangeManager) syncPGArchive(ctx context.Context, node, group client.ID) error {
	if node == r.node {
		return nil
	}
	for {
		r.mu.Lock()
		after := uint64(0)
		var head [32]byte
		if state := r.pgStates[group]; state != nil {
			after = state.Generation
			head = state.Head
		}
		r.mu.Unlock()
		body, err := r.pgCall(ctx, node, peerPGRebuildArchive, pgArchiveRequest{Group: group, After: after, Head: head})
		if err != nil {
			return err
		}
		var rounds []pgRebuildRound
		if json.Unmarshal(body, &rounds) != nil || len(rounds) > 16 {
			return client.ErrProtocol
		}
		if len(rounds) == 0 {
			return nil
		}
		for _, a := range rounds {
			if !validPGCompletion(a) || a.Group != group || a.Generation <= after {
				err = client.ErrProtocol
				break
			}
			if a.Commit != nil && !a.Cancelled {
				if err = r.observe(mustDecodePGPlan(a.Plan), *a.Commit); err != nil {
					break
				}
			}
			r.mu.Lock()
			if old, ok := r.pgRounds[a.ID]; ok {
				if !samePGCompletion(old, a) {
					r.mu.Unlock()
					err = errControlConflict
					break
				}
				r.mu.Unlock()
				continue
			}
			state := r.pgStates[group]
			if a.Cancelled && mustDecodePGPlan(a.Plan).Source == r.node && (state == nil || state.Active == nil || (state.Active.Cancellation != a.Done && !state.Active.Cancellations[a.Done])) {
				r.mu.Unlock()
				err = errControlConflict
				break
			}
			if state != nil && state.Active != nil {
				if !samePGRound(state.Active.Round, a) {
					r.mu.Unlock()
					err = errControlConflict
					break
				}
				if !state.Active.Started && !a.Cancelled {
					err = errControlConflict
				} else {
					_, err = r.persist(rangePGCompleted, rangeEvent{PG: &a})
				}
			} else {
				generation := uint64(0)
				var head [32]byte
				if state != nil {
					generation = state.Generation
					head = state.Head
				}
				if generation == math.MaxUint64 || a.Generation != generation+1 || a.Parent != head {
					err = errControlConflict
				} else {
					_, err = r.persist(rangePGImported, rangeEvent{PG: &a})
				}
			}
			r.mu.Unlock()
			if err != nil {
				break
			}
		}
		if err != nil {
			return err
		}
	}
}

// A normal global metadata action must not serialize unrelated PG work.
// Membership/exclusion and explicitly fenced bucket changes still interlock.
func (s *Server) controlBlocksPG(bucket client.ID) bool {
	if s.control == nil {
		return false
	}
	l := s.control.ledger
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.slot == nil {
		return false
	}
	claim := l.slot.Claim
	return claim.GlobalBarrier || claim.addsMembers() || s.blocksPlacement(claim, bucket) || l.slot.Proposal != nil && (l.slot.Proposal.Kind == controlMembership || l.slot.Proposal.Kind == controlShutdown)
}

// Reconnection retries archive catch-up independently of telemetry and other
// PG workers. Each peer has its own bounded attempt; silence changes no owner.
func (s *Server) catchupRangePeer(p *peerConnection) {
	if s.scopes == nil {
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.workers.Add(1)
	s.mu.Unlock()
	go func() {
		defer s.workers.Done()
		// Archive catchup changes the effective ownership predicate. Keep it
		// behind the same recovery barrier as local migration workers.
		if s.storageWarming.Load() {
			select {
			case <-s.storageWarmDone:
			case <-p.ctx.Done():
				return
			case <-s.ctx.Done():
				return
			}
			if s.storageWarming.Load() {
				return
			}
		}
		ctx, cancel := context.WithTimeout(p.ctx, 30*time.Second)
		defer cancel()
		if s.scopes.syncArchiveFrom(ctx, p.Node) != nil {
			return
		}
		for _, g := range s.placementGroups.Load().object.Groups {
			id, err := bucketID(g.ID)
			if err == nil && id != systemPlacementGroup {
				_ = s.scopes.syncPGArchive(ctx, p.Node, client.ID(id))
			}
		}
	}()
}

// Persist cancellation before asking participants to close a generation whose
// range never fenced, or was durably aborted. Late activations cannot revive it.
func (r *rangeManager) abortPG(ctx context.Context, p rangePlan) error {
	if p.Source != r.node {
		return errControlConflict
	}
	r.mu.Lock()
	round, ok := r.retainedPGRoundLocked(p.id())
	if !ok {
		r.mu.Unlock()
		return nil
	}
	state := r.pgStates[round.Group]
	t := r.txns[p.id()]
	if state == nil || state.Active == nil || state.Active.Round.ID != p.id() || t != nil && !t.aborted {
		r.mu.Unlock()
		return nil
	}
	proof := state.Active.Cancellation
	var err error
	if proof.RecordSequence == 0 {
		proof, err = r.persist(rangePGSourceCancelled, rangeEvent{PG: &round})
	}
	r.mu.Unlock()
	if err != nil {
		return err
	}
	_, err = r.pgCall(ctx, round.Members[0], peerPGRebuildRequest, pgRebuildRequest{Action: 2, Plan: mustRangeWire(p), Done: proof})
	return err
}

// Only a committed membership change can retire an old participant binding.
// Range ownership is reconciled by the global membership/force protocol first;
// this clears scheduling shells, never decides data authority on a timeout.
func (r *rangeManager) retirePGMembership() error {
	view := r.server.currentSystem.Load()
	if view == nil {
		return nil
	}
	return r.retirePGMembershipFor(view)
}
func (r *rangeManager) retirePGMembershipFor(view *systemView) error {
	if view == nil {
		return nil
	}
	epoch := view.manifest.Membership.Epoch
	r.mu.Lock()
	defer r.mu.Unlock()
	for d := r.staleScope(epoch); d != nil; d = r.staleScope(epoch) {
		if _, err := r.persist(rangeScopedDecision, rangeEvent{Scope: &scopeDecision{Group: d.Group, ID: d.ID}, RetiredMembership: epoch}); err != nil {
			return err
		}
	}
	for _, state := range r.pgStates {
		if state.Active == nil || state.Active.Round.Membership >= epoch {
			continue
		}
		a := state.Active.Round
		if _, err := r.persist(rangePGRetired, rangeEvent{PG: &a, RetiredMembership: epoch}); err != nil {
			return err
		}
	}
	for group, p := range r.pgOffers {
		if p.Before.Membership >= epoch {
			continue
		}
		if _, err := r.persist(rangePGOfferRetired, rangeEvent{PGGroup: group, Plan: mustRangeWire(p)}); err != nil {
			return err
		}
	}
	return nil
}

// A source reports a durable range completion to the coordinator. The round
// binding and DONE proof travel together so retries cannot complete a different
// range or acknowledge a handoff for a different incarnation.
func (r *rangeManager) finishPG(ctx context.Context, p rangePlan) error {
	r.mu.Lock()
	t := r.txns[p.id()]
	if t == nil || p.Source != r.node || t.decision == nil || t.sourceDone.RecordSequence == 0 {
		r.mu.Unlock()
		return errControlConflict
	}
	req := pgRebuildRequest{Action: 1, Plan: mustRangeWire(p), Commit: t.decision, Done: t.sourceDone}
	round, retained := r.retainedPGRoundLocked(p.id())
	r.mu.Unlock()
	if retained {
		if round.Members[0] != r.node {
			_, err := r.pgCall(ctx, round.Members[0], peerPGRebuildRequest, req)
			return err
		}
		return r.finishInterruptedRound(ctx, round, req)
	}
	b, err := r.server.Bucket(volume.ID(p.Before.Bucket))
	if err != nil {
		return err
	}
	d := b.storageDescription()
	members, err := r.placementMembers(d)
	if err != nil {
		return err
	}
	coordinator := r.groupCoordinator(r.server.currentSystem.Load(), d.Policy.PlacementGroup)
	if coordinator == (client.ID{}) {
		coordinator = members[0]
	}
	if coordinator != r.node {
		if _, err = r.pgCall(ctx, coordinator, peerPGRebuildRequest, req); err != nil {
			return err
		}
	}
	r.resumePG(d.Policy.PlacementGroup)
	return nil
}

func (r *rangeManager) handleGenerationProgress(ctx context.Context, m client.Message, actor client.ID) ([]byte, error) {
	if m.Opcode == peerPGRebuildState {
		var msg pgRebuildStateRequest
		if json.Unmarshal(m.Body, &msg) != nil {
			return nil, client.ErrProtocol
		}
		if msg.Scope != nil {
			return nil, r.acceptScope(actor, msg.Scope)
		}
		if !validPGCompletion(msg.Round) || msg.Round.Members[0] != actor || !hasControlNode(msg.Round.Members, r.node) {
			return nil, client.ErrProtocol
		}
		return nil, r.recordPGCompletion(msg.Round)
	}
	if m.Opcode != peerPGRebuildRequest {
		return nil, client.ErrProtocol
	}
	var req pgRebuildRequest
	if json.Unmarshal(m.Body, &req) != nil {
		return nil, client.ErrProtocol
	}
	p, err := decodeRangePlan(req.Plan)
	if err != nil || p.Source != actor || req.Done.Node != actor || req.Done.RecordSequence == 0 {
		return nil, ErrBucketForbidden
	}
	if _, err = req.Done.MarshalBinary(); err != nil {
		return nil, err
	}
	if req.Action == 2 {
		if req.Commit != nil {
			return nil, client.ErrProtocol
		}
		return r.requestPGCancellation(ctx, p, req.Done)
	}
	if req.Action != 1 || req.Commit == nil || !r.validCommit(&rangeTxn{plan: p}, *req.Commit, true) {
		return nil, client.ErrProtocol
	}
	r.mu.Lock()
	round, retained := r.retainedPGRoundLocked(p.id())
	r.mu.Unlock()
	if retained {
		return nil, r.finishInterruptedRound(ctx, round, req)
	}
	b, err := r.server.Bucket(volume.ID(p.Before.Bucket))
	if err != nil {
		return nil, err
	}
	d := b.storageDescription()
	members, err := r.placementMembers(d)
	coordinator := r.groupCoordinator(r.server.currentSystem.Load(), d.Policy.PlacementGroup)
	if err != nil || !hasControlNode(members, r.node) || coordinator != (client.ID{}) && coordinator != r.node || !hasControlNode(members, actor) {
		return nil, ErrBucketForbidden
	}
	if err = r.validatePublishedMove(p); err != nil {
		return nil, err
	}
	if err = r.observe(p, *req.Commit); err != nil {
		return nil, err
	}
	r.resumePG(d.Policy.PlacementGroup)
	return nil, nil
}

// Unfinished rounds already in the journal retain their original identities.
func (r *rangeManager) recordPGCompletion(a pgRebuildRound) error {
	if !validPGCompletion(a) {
		return client.ErrProtocol
	}
	if a.Cancelled {
		return r.acceptPGCancellation(a)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if prior, ok := r.pgRounds[a.ID]; ok {
		if !samePGCompletion(prior, a) {
			return errControlConflict
		}
		return nil
	}
	state := r.pgStates[a.Group]
	if state == nil || state.Active == nil || !state.Active.Started || !samePGRound(state.Active.Round, a) {
		return errControlConflict
	}
	if err := r.observeLocked(mustDecodePGPlan(a.Plan), *a.Commit); err != nil {
		return err
	}
	_, err := r.persist(rangePGCompleted, rangeEvent{PG: &a})
	return err
}
func (r *rangeManager) completePG(ctx context.Context, a pgRebuildRound) error {
	if !validPGCompletion(a) || a.Members[0] != r.node {
		return errControlConflict
	}
	for _, member := range a.Members[1:] {
		if _, err := r.pgCall(ctx, member, peerPGRebuildState, pgRebuildStateRequest{Round: a}); err != nil {
			return err
		}
	}
	return r.recordPGCompletion(a)
}

func (r *rangeManager) finishInterruptedRound(ctx context.Context, round pgRebuildRound, req pgRebuildRequest) error {
	if !bytes.Equal(round.Plan, req.Plan) || round.Cancelled {
		return errControlConflict
	}
	if round.Commit != nil && (*round.Commit != *req.Commit || round.Done != req.Done) {
		return errControlConflict
	}
	round.Commit = req.Commit
	round.Done = req.Done
	return r.completePG(ctx, round)
}
