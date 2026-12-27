// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"sync"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

// Observations are administrative telemetry, never a membership or ownership
// list. A transport loss marks the observation offline but retains its counters.
// The membership/recovery controller owns dialing and admission; it attaches one
// observer only after validating a peer. No heartbeat timeout evicts a node.
type peerObservation struct {
	connection *peerConnection
	snapshot   *client.StatsSnapshot
	lastSeen   time.Time
	online     bool
	owner      *peerStatsOwner
	memory     *memorybudget.Credit
	workerDone bool
}

// startPeerObservation owns consumption of this peer's telemetry push stream.
// It may be reattached after reconnect. An obsolete observer cannot overwrite
// the snapshot or offline status of a newer connection.
// A cache image and every planner pin share one owner. Dropping cache base
// ownership never refunds vectors/strings while a borrowed projection survives.
type peerStatsOwner struct {
	mu     sync.Mutex
	refs   uint64
	finish func()
}

func newPeerStatsOwner(finish func()) *peerStatsOwner {
	return &peerStatsOwner{refs: 1, finish: finish}
}
func (o *peerStatsOwner) retain() func() {
	o.mu.Lock()
	o.refs++
	o.mu.Unlock()
	var once sync.Once
	return func() { once.Do(o.drop) }
}
func (o *peerStatsOwner) drop() {
	o.mu.Lock()
	o.refs--
	last := o.refs == 0
	finish := o.finish
	if last {
		o.finish = nil
	}
	o.mu.Unlock()
	if last && finish != nil {
		finish()
	}
}

// Caller holds peerStatsMu while obtaining a pin. Its descriptor is part of the
// caller's projection/catalog budget. Manually injected test images are owned
// by their test caller and therefore have no cache credit to pin.
func (o *peerObservation) retainSnapshot() func() {
	if o == nil || o.owner == nil {
		return func() {}
	}
	return o.owner.retain()
}

func (s *Server) startPeerObservation(p *peerConnection) error {
	memory, ok := s.reserveControlAdmission(512)
	if !ok {
		return fail(503, "peer telemetry descriptor memory is busy")
	}
	s.mu.Lock()
	if s.closed || p.server != s || p.Node == (client.ID{}) || p.ctx.Err() != nil {
		s.mu.Unlock()
		memory.Release()
		return fail(503, "peer is not connected")
	}
	// Close cannot begin Wait before this registration. Do NOT retain s.mu
	// underneath peerStatsMu: replay encoders may borrow stats then read config.
	s.workers.Add(1)
	s.mu.Unlock()
	s.peerStatsMu.Lock()
	reject := func(err error) error { s.peerStatsMu.Unlock(); s.workers.Done(); memory.Release(); return err }
	if p.ctx.Err() != nil {
		return reject(fail(503, "peer is not connected"))
	}
	if s.peerStats == nil {
		s.peerStats = make(map[client.ID]*peerObservation)
	}
	prior := s.peerStats[p.Node]
	if prior != nil && prior.online && prior.connection != p && prior.connection.ctx.Err() == nil {
		return reject(fail(409, "peer already has a telemetry connection"))
	}
	if prior != nil && prior.connection == p {
		return reject(fail(409, "peer telemetry already started"))
	}
	if prior == nil && len(s.peerStats) >= 10000 {
		return reject(fail(507, "peer telemetry source budget exhausted"))
	}
	observation := &peerObservation{connection: p, online: true, memory: memory}
	if prior != nil {
		observation.snapshot, observation.lastSeen, observation.owner = prior.snapshot, prior.lastSeen, prior.owner
		prior.snapshot, prior.owner = nil, nil
		if prior.workerDone && prior.memory != nil {
			prior.memory.Release()
			prior.memory = nil
		}
	}
	s.peerStats[p.Node] = observation
	s.peerStatsMu.Unlock()
	s.controller.notify()
	go func() {
		defer s.workers.Done()
		defer func() {
			p.close()
			s.peerStatsMu.Lock()
			observation.workerDone = true
			if s.peerStats[p.Node] == observation {
				observation.online = false
			} else if observation.memory != nil {
				observation.memory.Release()
				observation.memory = nil
			}
			s.peerStatsMu.Unlock()
		}()
		s.observePeer(p, observation)
	}()
	return nil
}

// Snapshot completion transfers the entire decode scope into cache ownership.
// Return a pin for processing/encoding outside the peer map lock.
func (s *Server) replacePeerSnapshot(node client.ID, observation *peerObservation, snapshot *client.StatsSnapshot, finish func()) (func(), bool) {
	owner := newPeerStatsOwner(finish)
	s.peerStatsMu.Lock()
	if s.peerStats[node] != observation {
		s.peerStatsMu.Unlock()
		owner.drop()
		return nil, false
	}
	old := observation.owner
	observation.snapshot, observation.owner, observation.lastSeen = snapshot, owner, time.Now()
	pin := owner.retain()
	s.peerStatsMu.Unlock()
	if old != nil {
		old.drop()
	}
	return pin, true
}

func (s *Server) closePeerStats() {
	s.peerStatsMu.Lock()
	for _, observation := range s.peerStats {
		if observation.owner != nil {
			observation.owner.drop()
			observation.owner = nil
		}
		observation.snapshot = nil
		observation.online = false
		if observation.workerDone && observation.memory != nil {
			observation.memory.Release()
			observation.memory = nil
		}
	}
	s.peerStats = nil
	s.peerStatsMu.Unlock()
}

func (s *Server) observePeer(p *peerConnection, observation *peerObservation) {
	sub := client.NewRequestID()
	e := client.Encoder{}
	e.ID(sub)
	e.U8(0) // LOCAL: avoid forwarding cluster snapshots in loops.
	e.V(0)
	e.V(0)
	e.V(0)
	e.Bool(true)
	e.U32(3000)
	// This bounds a transport handshake only, not membership or node lifetime.
	ctx, cancel := context.WithTimeout(p.ctx, 10*time.Second)
	ack, err := p.request(ctx, client.StatsSubscribe, e.B)
	cancel()
	if err != nil {
		return
	}
	d := client.Decoder{B: ack}
	if d.ID() != sub || d.Done() != nil {
		return
	}
	assemblyContext, closeAssembly, err := s.withNodeMemory(p.ctx)
	if err != nil {
		return
	}
	defer closeAssembly()
	assembler := client.NewOwnedStatsAssembler(1,
		func(n uint64) (func(), error) { return reserveHTTPMetadata(assemblyContext, n) },
		func(n uint64) (func(), error) {
			// One owner scope per decoded image, independent of the transport scope.
			ctx, closeImage, err := s.withNodeMemory(p.ctx)
			if err != nil {
				return nil, err
			}
			release, err := reserveHTTPMetadata(ctx, n)
			if err != nil {
				closeImage()
				return nil, err
			}
			return func() { release(); closeImage() }, nil
		})
	defer assembler.Close()
	for {
		m, releaseFrame, err := p.nextPushOwned(p.ctx)
		if err != nil {
			return
		}
		if m.Opcode != client.StatsSnapshotMessage {
			releaseFrame()
			return
		}
		id, part, err := client.DecodeStatsPush(m.Body)
		if err != nil || id != sub || part.Source != p.Node {
			releaseFrame()
			return
		}
		owned, err := assembler.AddOwned(part)
		releaseFrame()
		if err != nil {
			return
		}
		if owned == nil {
			continue
		}
		s.peerStatsMu.RLock()
		changed := placementTopologyChanged(observation.snapshot, &owned.Snapshot)
		s.peerStatsMu.RUnlock()
		pin, current := s.replacePeerSnapshot(p.Node, observation, &owned.Snapshot, owned.Close)
		if !current {
			return
		}
		s.statistics.observePeer(owned.Snapshot, s.placementStatsHalfLife())
		// React to topology events on the existing peer push stream. Never
		// forward local scheduler activity or changes in traffic counters.
		if changed {
			s.controller.notify()
			s.scopes.requestRebuild()
		} else if s.control != nil {
			// A local requester may still need the release proofs after a
			// restart or lost reply. Resume on a live peer update without
			// waiting for another topology change or starting a rebuild.
			l := s.control.ledger
			if a := l.activity.Load(); a != nil && a.Busy && a.Coordinator == l.node {
				s.controller.notify()
			}
		}
		s.broadcastStats(owned.Snapshot)
		pin()
	}
}

// The callback borrows images only through encoding/scalar projection. It must
// not retain any referenced vectors/strings or perform network I/O. Planner
// consumers needing longer lifetimes use observation.retainSnapshot instead.
func (s *Server) withStatsSnapshots(f client.StatsFilter, consume func(client.StatsSnapshot)) {
	s.withLatestStats(func(snapshot *client.StatsSnapshot) {
		if snapshot != nil && matches(f.Nodes, snapshot.Node) {
			consume(*snapshot)
		}
	})
	if f.Scope == 1 {
		s.peerStatsMu.RLock()
		defer s.peerStatsMu.RUnlock()
		for _, observation := range s.peerStats {
			if snapshot := observation.snapshot; snapshot != nil && matches(f.Nodes, snapshot.Node) {
				consume(*snapshot)
			}
		}
	}
}

// Compatibility/test helper returning independent caller-owned values. Serving
// subscriptions use withStatsSnapshots so no shallow slice escapes cache credit.

func placementTopologyChanged(old, next *client.StatsSnapshot) bool {
	if old == nil || old.BootID != next.BootID || old.NodeState != next.NodeState || len(old.Volumes) != len(next.Volumes) || (old.ReasonBits^next.ReasonBits)&(1<<3) != 0 {
		return true
	}
	for i, v := range next.Volumes {
		prior := old.Volumes[i]
		if prior.ID != v.ID {
			// Snapshot order is not topology.
			for _, p := range old.Volumes {
				if p.ID == v.ID {
					prior = p
					break
				}
			}
		}
		if prior.ID != v.ID || prior.Class != v.Class || prior.State != v.State || prior.CapacityPhysical != v.CapacityPhysical {
			return true
		}
	}
	return false
}
