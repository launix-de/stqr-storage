// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"slices"
	"sort"
	"sync"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

const (
	peerRangeReserve uint16 = 0x1050 + iota
	peerRangeSnapshot
	peerRangeObject
	peerRangeChunk
	peerRangeObjectEnd
	peerRangeReceipts
	peerRangeSnapshotEnd
	peerRangeCommit
	peerRangeDone
	peerRangeObserve
	peerRangeArchive
	peerRangeProbe
	peerRangeAbort
	peerRangeState
	peerRangeRAMAbort
	peerRangeRAMLostCommit
)

type rangeSnapshot struct {
	mu          sync.Mutex
	final       bool
	logicalUsed uint64
	generation  uint64
	object      *rangeIncomingObject
}
type rangeObjectMemo struct {
	Key    volume.Key
	Info   volume.Info
	Digest [32]byte
}
type rangeIncomingObject struct {
	transfer    client.ID
	key         volume.Key
	info        volume.Info
	store       *volume.Volume
	reservation *volume.ImportReservation
	last        uint64
}

func (o *rangeIncomingObject) close() {
	if o.reservation != nil {
		_ = o.reservation.Abort()
	}
}

func (r *rangeManager) snapshot(id [32]byte) (*rangeTxn, *rangeSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	t := r.txns[id]
	if t == nil || t.aborted || t.forceRetired || t.plan.Target != r.node || t.decision != nil {
		return nil, nil, errControlConflict
	}
	return t, t.snapshot, nil
}
func encodeRangeInfo(e *client.Encoder, k volume.Key, info volume.Info) {
	e.ID(client.ID(k.Bucket))
	e.B = append(e.B, k.Object[:]...)
	writeCowInfo(e, info)
}
func decodeRangeInfo(d *client.Decoder) (volume.Key, volume.Info) {
	k := volume.Key{Bucket: volume.ID(d.ID())}
	copy(k.Object[:], d.Take(32))
	info := readCowInfo(d)
	return k, info
}
func encodeRangeReceipt(x volume.RequestRecord) []byte {
	e := client.Encoder{}
	e.ID(client.ID(x.ID))
	encodeRangeInfo(&e, x.Key, x.Result.Info)
	e.B = append(e.B, x.Fingerprint[:]...)
	e.U64(x.Result.Offset)
	return e.B
}
func decodeRangeReceipt(d *client.Decoder) volume.RequestRecord {
	x := volume.RequestRecord{ID: volume.ID(d.ID())}
	x.Key, x.Result.Info = decodeRangeInfo(d)
	copy(x.Fingerprint[:], d.Take(32))
	x.Result.Offset = d.U64()
	return x
}

const rangeReceiptBytes = 121

func rangeMessage(op uint16, id [32]byte) client.Encoder {
	e := client.Encoder{}
	e.U16(1)
	e.B = append(e.B, id[:]...)
	return e
}
func (r *rangeManager) call(ctx context.Context, node client.ID, opcode uint16, body []byte) ([]byte, error) {
	if force := forceScopeContext(ctx); force != nil {
		wire, err := marshalControlClaim(*force)
		if err != nil {
			return nil, err
		}
		e := client.Encoder{}
		e.U16(1)
		e.Blob(wire)
		e.U16(opcode)
		e.Blob(body)
		if node == r.node {
			return r.server.receiveForceScopeEnvelope(e.B, r.node, r.server.boot)
		}
		return (peerControlParticipants{runtime: r.server.control}).call(ctx, node, peerForceScopeEnvelope, e.B)
	}

	if node == r.node {
		if opcode == peerReplicaAbortHistory {
			return r.server.receiveReplicaAbortHistory(client.Message{Kind: client.Request, Opcode: opcode, Body: body}, r.node)
		}
		return r.server.rangePeerMessage(client.Message{Kind: client.Request, Opcode: opcode, Body: body}, r.node, r.server.boot)
	}
	return (peerControlParticipants{runtime: r.server.control}).call(ctx, node, opcode, body)
}

// sourceVolumes contains authoritative storage only; retained stale copies from
// an earlier handoff must never be re-exported over a newer range location.
// Binding a legacy cohort to a disk it already owns leaves that disk's
// records in place. Never include it in transfer or reclamation.
func (r *rangeManager) sourceVolumes(p rangePlan) []*volume.Volume {
	stores := r.sourceCohort(p)
	if p.Source == p.Target {
		stores = slices.DeleteFunc(stores, func(v *volume.Volume) bool { return v.Identity().VolumeID == p.Volume })
	}
	return stores
}

func (r *rangeManager) retainsLocal(p rangePlan) bool {
	return p.Source == p.Target && len(p.Moving.Locations) == 1 && p.Moving.Locations[0].Volume == (client.ID{}) &&
		slices.ContainsFunc(r.sourceCohort(p), func(v *volume.Volume) bool { return v.Identity().VolumeID == p.Volume })
}

func (r *rangeManager) sourceCohort(p rangePlan) []*volume.Volume {
	b, err := r.server.Bucket(volume.ID(p.Before.Bucket))
	if err != nil {
		return nil
	}
	description := b.storageDescription()
	if description.DesiredPolicy != nil && p.Before.Entries[0].PolicyVersion == description.DesiredPolicy.Version {
		description.Policy = *description.DesiredPolicy
	}
	all := b.volumesFor(description)
	var out []*volume.Volume
	pin := volume.ID(p.Before.Entries[0].Locations[0].Volume)
	for _, v := range all {
		if !r.server.volumeAllowedForEntry(p.Before.Bucket, p.Before.Entries[0], v.Identity().VolumeID, r.server.currentSystem.Load()) {
			continue
		}
		if pin == (volume.ID{}) || v.Identity().VolumeID == pin {
			out = append(out, v)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Identity().VolumeID.String() < out[j].Identity().VolumeID.String() })
	return out
}
