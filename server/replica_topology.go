// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func (s *Server) replicaTopologyMessage(m client.Message, actor client.ID) ([]byte, error) {
	if s.scopes == nil {
		return nil, client.ErrProtocol
	}
	d := client.Decoder{B: m.Body}
	schema := d.U16()
	var id [32]byte
	copy(id[:], d.Take(32))
	if schema != 1 || d.Done() != nil {
		return nil, client.ErrProtocol
	}
	r := s.scopes
	s.opMu.Lock()
	defer s.opMu.Unlock()
	r.mu.Lock()
	t := r.txns[id]
	valid := t != nil && (t.plan.ReplicaRemove || t.plan.ReplicaPromote || t.plan.ReplicaRelocate) && t.plan.Source == actor && t.plan.Target == r.node && !t.aborted && !t.forceRetired
	r.mu.Unlock()
	if !valid {
		return nil, errControlConflict
	}
	if err := s.checkPendingReplicas(func(k volume.Key) bool {
		return client.ID(k.Bucket) == t.plan.Before.Bucket && t.plan.contains(k.Object)
	}); err != nil {
		return nil, err
	}
	if m.Opcode == peerReplicaTopologyReady {
		if !t.plan.ReplicaRemove && !t.plan.ReplicaPromote {
			return nil, errControlConflict
		}
		used := uint64(0)
		if t.plan.ReplicaPromote {
			store, err := r.destination(t.plan)
			if err != nil {
				return nil, err
			}
			used, err = r.replicaLogicalUsage(t.plan, store)
			if err != nil {
				return nil, err
			}
		}
		if t.plan.ReplicaPromote {
			var err error
			used, err = r.handoffLogicalUsage(s.ctx, t.plan, used)
			if err != nil {
				return nil, err
			}
		}
		proof, err := r.ready(id, replicaTopologyDigest(t.plan, used), false, used, 0)
		if err != nil {
			return nil, err
		}
		wire, err := proof.MarshalBinary()
		if err != nil {
			return nil, err
		}
		if t.plan.ReplicaPromote {
			e := client.Encoder{B: wire}
			e.U64(used)
			wire = e.B
		}
		return wire, nil
	}
	r.mu.Lock()
	committed := t.decision != nil
	r.mu.Unlock()
	if !committed {
		return nil, errControlConflict
	}
	s.mu.RLock()
	retired := t.plan.Volume
	if t.plan.ReplicaRelocate {
		for _, loc := range t.plan.Before.Entries[0].Locations {
			if loc.Node == r.node {
				retired = volume.ID(loc.Volume)
			}
		}
	}
	managed := s.volumes[retired.String()]
	s.mu.RUnlock()
	if managed == nil {
		return nil, volume.ErrNotFound
	}
	h, err := managed.store.Open(true)
	if err != nil {
		return nil, err
	}
	defer h.Close()
	owned := func(k volume.Key) bool {
		entry, ok := s.placement.Load().lookup(client.ID(k.Bucket), client.ObjectID(k.Object))
		if !ok {
			return false
		}
		for _, loc := range entry.Locations {
			if loc.Node == r.node && loc.Role <= 1 && (loc.Volume == (client.ID{}) || loc.Volume == client.ID(retired)) {
				return true
			}
		}
		return false
	}
	var cursor *volume.ObjectID
	for {
		records, err := t.plan.scanObjects(h, cursor, 128)
		if err != nil {
			return nil, err
		}
		if len(records) == 0 {
			break
		}
		var obsolete []volume.ObjectRecord
		for _, record := range records {
			if t.plan.contains(record.Key.Object) && !owned(record.Key) {
				obsolete = append(obsolete, record)
			}
		}
		s.noteRecordUsagePublication(obsolete)
		if err = h.PurgeBatch(obsolete); err != nil {
			return nil, err
		}
		last := records[len(records)-1].Key.Object
		cursor = &last
	}
	var after *volume.ID
	for {
		records, err := h.ScanRequestRecords(after, 128)
		if err != nil {
			return nil, err
		}
		if len(records) == 0 {
			break
		}
		for _, record := range records {
			if client.ID(record.Key.Bucket) == t.plan.Before.Bucket && t.plan.contains(record.Key.Object) && !owned(record.Key) {
				if err = h.ForgetRequest(record.ID); err != nil {
					return nil, err
				}
			}
		}
		last := records[len(records)-1].ID
		after = &last
	}
	var replicaAfter *volume.ID
	for {
		records, err := h.ScanReplicaRecords(replicaAfter, 128)
		if err != nil {
			return nil, err
		}
		if len(records) == 0 {
			break
		}
		for _, record := range records {
			if record.State == volume.ReplicaAborted && client.ID(record.Request.Key.Bucket) == t.plan.Before.Bucket && t.plan.contains(record.Request.Key.Object) && !owned(record.Request.Key) {
				if err := h.ForgetRequest(record.Request.ID); err != nil {
					return nil, err
				}
			}
		}
		last := records[len(records)-1].Request.ID
		replicaAfter = &last
	}
	return nil, nil
}
