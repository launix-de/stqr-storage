// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/volume"
)

const peerReplicaSync uint16 = 0x10a5

type replicaDisk struct{ node, boot, disk client.ID }

func (s *Server) replicaMark(bucket volume.ID, v *volume.Volume, h *volume.Handle, accepted bool) ([]byte, error) {
	if !accepted {
		return nil, nil
	}
	g, err := h.Generation()
	if err != nil {
		return nil, err
	}
	// This node may be asked to retire a COW dependency independently
	// of the primary's client Sync. Include this copy in the local cut.
	s.recordAccepted(bucket, v, g)
	return (client.CommitMark{Boot: s.boot, Sequence: g}).MarshalBinary(), nil
}

// Bind proof to the original disk and incarnation. A later owner or restarted peer cannot attest this cut.
func (s *Server) noteReplica(ctx context.Context, bucket volume.ID, loc client.Location, raw []byte) error {
	mark, err := client.DecodeCommitMark(raw)
	if err != nil {
		return err
	}
	ref := replicaDisk{loc.Node, mark.Boot, loc.Volume}
	g := mark.Sequence
	s.durability.mu.Lock()
	b := s.durability.bucket(bucket)
	if b.peers == nil {
		b.peers = map[replicaDisk]uint64{}
	}
	if job, _ := ctx.Value(deliveryContextKey{}).(*replicaDelivery); job != nil {
		if b.delivered == nil {
			b.delivered = make(map[replicaDisk][]deliveryMark)
		}
		b.delivered[ref] = append(b.delivered[ref], deliveryMark{job.store, job.generation, g})
	}
	b.sequence++
	b.peers[ref] = max(g, b.peers[ref])
	b.peerCuts[ref] = b.peerCuts[ref].add(b.sequence, g)
	s.durability.mu.Unlock()
	if job := connectionWorkFrom(ctx); job != nil && job.session.connectionFenceCap.Load() {
		ws := job.session
		ws.fenceMu.Lock()
		if ws.connectionPeers == nil {
			ws.connectionPeers = map[replicaDisk]uint64{}
			ws.connectionPeerCredits = make(map[replicaDisk]*memorybudget.Credit)
		}
		if _, exists := ws.connectionPeers[ref]; !exists {
			credit, ok := ws.reserveControlMemory(512)
			if !ok {
				ws.fenceMu.Unlock()
				ws.close()
				return client.ErrWouldBlock
			}
			ws.connectionPeerCredits[ref] = credit
		}
		if job.peers == nil {
			job.peers = map[replicaDisk]uint64{}
		}
		ws.connectionPeers[ref] = max(g, ws.connectionPeers[ref])
		job.peers[ref] = max(g, job.peers[ref])
		ws.fenceMu.Unlock()
	}
	return nil
}

// Start all independent proofs before waiting for any. Successful proofs
// retire only the covered generations, even when another participant fails.
func (s *Server) checkpointCut(ctx context.Context, bucket volume.ID, local map[*volume.Volume]uint64, peers map[replicaDisk]uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// An empty cut supplies no proof. In particular a rejected upload can
	// leave a connection with only a failure to report and no disk touches.
	if len(local) == 0 && len(peers) == 0 {
		return nil
	}
	if peers == nil {
		peers = make(map[replicaDisk]uint64)
	}
	if err := s.awaitDeliveries(ctx, bucket, local, peers); err != nil {
		return err
	}
	var wg sync.WaitGroup
	failures := make(chan error, len(local)+len(peers))
	for v, g := range local {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := checkpointDisk(v, g); err != nil {
				failures <- err
			}
		}()
	}
	for ref, g := range peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e := client.Encoder{}
			e.ID(ref.boot)
			e.ID(ref.disk)
			e.U64(g)
			if _, err := s.replicas.call(ctx, ref.node, peerReplicaSync, e.B); err != nil {
				failures <- err
				return
			}
			s.durability.mu.Lock()
			b := s.durability.bucket(bucket)
			if marks := b.delivered[ref]; len(marks) > 0 {
				marks = slices.DeleteFunc(marks, func(m deliveryMark) bool { return m.remote <= g })
				if len(marks) == 0 {
					delete(b.delivered, ref)
				} else {
					b.delivered[ref] = marks
				}
			}
			if b.peers[ref] <= g {
				delete(b.peers, ref)
				delete(b.peerCuts, ref)
			} else {
				b.peerCuts[ref] = b.peerCuts[ref].remaining(g)
			}
			s.durability.mu.Unlock()
		}()
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Keep the local cut on failure so a retry can still find late peer proofs.
	s.durability.mu.Lock()
	for v, g := range local {
		if b := s.durability.buckets[bucket]; b != nil {
			if b.volumes[v] <= g {
				delete(b.volumes, v)
				delete(b.localCuts, v)
			} else {
				b.localCuts[v] = b.localCuts[v].remaining(g)
			}
		}
	}
	// A connection fence may have supplied the last outstanding proof
	// without a separate BUCKET_SYNC. Keep the restart ledger consistent.
	if b := s.durability.buckets[bucket]; b != nil && len(b.volumes) == 0 && len(b.peers) == 0 && len(b.deliveries) == 0 {
		b.durable = b.sequence
	}
	s.durability.mu.Unlock()
	return nil
}
func (s *Server) checkpointReplica(body []byte, actor client.ID) error {
	d := client.Decoder{B: body}
	boot, id, g := d.ID(), d.ID(), d.U64()
	if d.Done() != nil || g == 0 {
		return client.ErrProtocol
	}
	view := s.currentSystem.Load()
	if view == nil || !hasControlNode(membershipIDs(view.manifest.Membership), actor) {
		return ErrBucketForbidden
	}
	if boot != s.boot {
		return fail(410, "replica restarted before sync")
	}
	s.mu.RLock()
	v := s.volumes[id.String()]
	s.mu.RUnlock()
	if v == nil || g > v.store.Header().Generation {
		return fail(503, "replica checkpoint unavailable")
	}
	return checkpointDisk(v.store, g)
}

// A failed persistence barrier poisons this volume instance. Retrying
// against the same incarnation cannot turn that failure into proof.
func checkpointDisk(v *volume.Volume, g uint64) error {
	err := v.CheckpointThrough(g)
	if errors.Is(err, volume.ErrRecovery) {
		return fail(500, "checkpoint failed, volume requires recovery")
	}
	return err
}
