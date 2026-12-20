// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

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
	digest      hash.Hash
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
	header      []byte
	store       *volume.Volume
	reservation *volume.ImportReservation
	hash        hash.Hash
	last        uint64
	baseDigest  [32]byte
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
	e.U64(info.Length)
	e.Bool(info.Deleted)
}
func decodeRangeInfo(d *client.Decoder) (volume.Key, volume.Info) {
	k := volume.Key{Bucket: volume.ID(d.ID())}
	copy(k.Object[:], d.Take(32))
	info := volume.Info{Length: d.U64(), Deleted: d.Bool()}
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

const rangeReceiptBytes = 113

func (r *rangeManager) receiveSnapshot(m client.Message, actor client.ID, force *controlClaim) ([]byte, error) {
	d := client.Decoder{B: m.Body}
	schema := d.U16()
	var id [32]byte
	copy(id[:], d.Take(32))
	if d.Err != nil || !(schema == 1 || schema == 2 && (m.Opcode == peerRangeSnapshotEnd || m.Opcode == peerRangeObject || m.Opcode == peerRangeChunk) || schema == 3 && (m.Opcode == peerRangeSnapshotEnd || m.Opcode == peerRangeProbe || m.Opcode == peerRangeSnapshot)) {
		return nil, client.ErrProtocol
	}
	t, snapshot, err := r.snapshot(id)
	if err != nil {
		return nil, err
	}
	if t.plan.Source != actor {
		return nil, fail(403, "range snapshot source identity mismatch")
	}
	if m.Opcode == peerRangeSnapshot {
		final := d.Bool()
		if d.Done() != nil {
			return nil, client.ErrProtocol
		}
		if schema == 3 {
			// A fenced retry must reuse the durable READY. Replaying a
			// different copy order would produce a different transcript.
			if !final || t.plan.ram() {
				return nil, client.ErrProtocol
			}
			r.mu.Lock()
			if t.targetReady.RecordSequence != 0 {
				defer r.mu.Unlock()
				wire, err := t.targetReady.MarshalBinary()
				if err != nil {
					return nil, err
				}
				e := client.Encoder{}
				e.B = append(e.B, t.digest[:]...)
				e.U64(t.logicalUsed)
				e.U64(t.quotaUsed)
				return append(e.B, wire...), nil
			}
			r.mu.Unlock()
		}
		if snapshot != nil {
			snapshot.mu.Lock()
			defer snapshot.mu.Unlock()
			if snapshot.object != nil {
				snapshot.object.close()
				snapshot.object = nil
			}
		}
		store, err := r.destination(t.plan)
		if err != nil {
			return nil, err
		}
		r.mu.Lock()
		prior := t.cut
		retry := snapshot != nil && snapshot.final || snapshot == nil && (t.checkCut || prior != nil)
		sealed := t.targetReady.RecordSequence != 0
		r.mu.Unlock()
		if final && retry && !sealed && !t.plan.ram() && t.plan.Source != t.plan.Target && !t.plan.ReplicaAdd && !t.plan.ReplicaRelocate {
			if err := r.discardStaging(t, store, prior); err != nil {
				return nil, err
			}
		}
		// A same-node destination is also an existing physical source. Its
		// complete local inventory below establishes the baseline before READY.
		accounting, err := observeRangeAccounting(store, t.plan, t.plan.Source == r.node && t.plan.Target == r.node)
		if err != nil {
			return nil, err
		}
		if err = store.ReleaseAccountingRange(accounting.token); err != nil {
			return nil, err
		}
		// A proven empty destination needs neither a per-key probe nor a
		// preliminary walk over the pinned payload at the source.
		empty := !accounting.needed && accounting.totals.Ordinary.Objects == 0 && accounting.totals.Imported.Objects == 0
		generation := store.Stats().Generation
		r.mu.Lock()
		defer r.mu.Unlock()
		if t.aborted || t.forceRetired {
			return nil, errControlConflict
		}
		t.snapshot = &rangeSnapshot{final: final, digest: sha256.New(), generation: generation}
		if t.cut != nil {
			t.snapshot.logicalUsed = t.cut.Used
		}
		if empty {
			return []byte{1}, nil
		}
		return nil, nil
	}
	if snapshot == nil {
		return nil, errControlConflict
	}
	snapshot.mu.Lock()
	defer snapshot.mu.Unlock()
	r.mu.Lock()
	cut := t.cut
	aborted := t.aborted || t.forceRetired || t.snapshot != snapshot || t.decision != nil
	r.mu.Unlock()
	if aborted {
		return nil, errControlConflict
	}
	switch m.Opcode {
	case peerRangeProbe:
		key, info := decodeRangeInfo(&d)
		headerEncoder := client.Encoder{}
		encodeRangeInfo(&headerEncoder, key, info)
		header := headerEncoder.B
		var expected [32]byte
		copy(expected[:], d.Take(32))
		var replaced uint64
		if schema == 3 {
			replaced = d.U64()
			if !snapshot.final || replaced > snapshot.logicalUsed {
				return nil, client.ErrProtocol
			}
		}
		if d.Done() != nil || key.Bucket != volume.ID(t.plan.Before.Bucket) || !t.plan.contains(key.Object) || cut.owns(key.Object) || snapshot.object != nil {
			return nil, client.ErrProtocol
		}
		// Memos from an earlier process cannot certify accepted bytes: a crash
		// may discard them while a private journal checkpoint survives. Compare
		// the actual shadow content instead of trusting an on-disk digest.
		store, err := r.destination(t.plan)
		if err != nil {
			return nil, err
		}
		end, err := r.server.beginRebuildIO(r.server.ctx)
		if err != nil {
			return nil, err
		}
		var actual [32]byte
		available := false
		err = func() error {
			defer end()
			h, err := store.Open(false)
			if err != nil {
				return err
			}
			defer h.Close()
			current, err := h.RecordInfo(key)
			if errors.Is(err, volume.ErrNotFound) && replaced == 0 {
				return nil
			}
			if err != nil {
				return err
			}
			if schema == 3 && current.Length != replaced {
				return errControlConflict
			}
			if current.Length != info.Length || current.Deleted != info.Deleted {
				return nil
			}
			actual, err = rangeObjectDigest(r.server.ctx, h, key, info)
			if err != nil {
				return err
			}
			available = actual == expected
			if available {
				generation, err := h.Generation()
				if err != nil {
					return err
				}
				snapshot.generation = max(snapshot.generation, generation)
			}
			return nil
		}()
		if err != nil {
			return nil, err
		}
		e := client.Encoder{}
		e.Bool(available)
		snapshot.logicalUsed -= replaced
		if available {
			e.B = append(e.B, actual[:]...)
			snapshot.digest.Write([]byte{0})
			snapshot.digest.Write(header)
			snapshot.digest.Write(actual[:])
			if !info.Deleted {
				if info.Length > math.MaxUint64-snapshot.logicalUsed {
					return nil, volume.ErrRange
				}
				snapshot.logicalUsed += info.Length
			}
		} else if hashes, base, e2 := r.deltaHashes(t, key, info); e2 == nil && len(hashes) != 0 {
			e.B = append(e.B, base[:]...)
			e.U32(rangeDeltaPage)
			e.U32(uint32(len(hashes)))
			for _, sum := range hashes {
				e.B = append(e.B, sum[:]...)
			}
		}
		return e.B, nil
	case peerRangeObject:
		transfer := d.ID()
		header := append([]byte{}, d.B...)
		key, info := decodeRangeInfo(&d)
		var baseDigest [32]byte
		if schema == 2 {
			copy(baseDigest[:], d.Take(32))
			if d.Err != nil || len(header) < 32 {
				return nil, client.ErrProtocol
			}
			header = header[:len(header)-32]
		}
		if d.Done() != nil || schema == 2 && (baseDigest == ([32]byte{}) || info.Deleted) || transfer == (client.ID{}) || key.Bucket != volume.ID(t.plan.Before.Bucket) || !t.plan.contains(key.Object) || cut.owns(key.Object) || info.Deleted && info.Length != 0 {
			return nil, client.ErrProtocol
		}
		if snapshot.object != nil {
			return nil, errControlConflict
		}
		store, err := r.destination(t.plan)
		if err != nil {
			return nil, err
		}
		allowance, err := r.allowance(t, force)
		if err != nil {
			return nil, err
		}
		reservation, err := store.BeginImport(key, info, volume.Options{Accepted: true, InFlightAllowance: allowance, ImportShadow: true}, nil)
		if err != nil {
			return nil, err
		}
		o := &rangeIncomingObject{store: store, transfer: transfer, key: key, info: info, header: header, reservation: reservation, hash: sha256.New(), baseDigest: baseDigest}

		o.hash.Write(header)
		snapshot.object = o
		return nil, nil
	case peerRangeChunk:
		if schema != 1 {
			return nil, client.ErrProtocol
		}
		transfer := d.ID()
		chunk := d.B
		offset := d.U64()
		data := d.Blob()
		logicalLength := uint64(len(data))
		o := snapshot.object
		if d.Done() != nil || o == nil || o.transfer != transfer || len(data) == 0 || len(data) > 1<<20 || logicalLength == 0 || offset < o.last || offset > o.info.Length || logicalLength > o.info.Length-offset {
			return nil, client.ErrProtocol
		}
		end, err := r.server.beginTransferIO(r.server.ctx, o.store)
		if err != nil {
			return nil, err
		}
		defer end()
		extent, err := o.reservation.BeginExtent(offset, uint64(len(data)))
		if err != nil {
			return nil, err
		}
		n, err := extent.WriteAt(data, 0)
		if err != nil {
			return nil, err
		}
		if n != len(data) {
			return nil, io.ErrShortWrite
		}

		// Bind the received sparse image to the ownership proof without
		// allocating another copy of this chunk.
		o.hash.Write(chunk)
		o.last = offset + logicalLength
		return nil, nil
	case peerRangeObjectEnd:
		transfer := d.ID()
		o := snapshot.object
		if d.Done() != nil || o == nil || o.transfer != transfer {
			return nil, client.ErrProtocol
		}
		if cut.owns(o.key.Object) {
			return nil, errControlConflict
		}
		if err := o.reservation.Seal(); err != nil {
			return nil, err
		}

		store, err := r.destination(t.plan)
		if err != nil {
			return nil, err
		}
		end, err := r.server.beginRebuildIO(r.server.ctx)
		if err != nil {
			return nil, err
		}
		defer end()
		r.server.opMu.Lock()
		reservedBefore := store.ImportReservedPhysical()
		allowance, err := r.allowance(t, force)
		if err != nil {
			r.server.opMu.Unlock()
			return nil, err
		}
		err = r.server.publishObjectLocally(r.server.ctx, store, o.key, volume.ID{}, func(h *volume.Handle) error {
			defer func() {
				generation, e := h.Generation()
				if e == nil {
					snapshot.generation = max(snapshot.generation, generation)
				}
			}()
			info := o.info
			source := o.reservation.Source()
			opts := volume.Options{Accepted: true, InFlightAllowance: allowance, ImportShadow: true}.WithImportReservation(o.reservation)
			r.server.noteBucketUsagePublication(o.key.Bucket)
			if info.Deleted && !t.plan.ram() && t.plan.Source != t.plan.Target && !t.plan.ReplicaAdd && !t.plan.ReplicaRelocate {
				// A staged shadow has never been authoritative. Discard it
				// directly unless absence could expose an inherited value.
				b, err := r.server.Bucket(o.key.Bucket)
				if err != nil {
					return err
				}
				if len(b.storageDescription().ClonePeers) == 0 && !b.lostRange(o.key.Object) {
					shadow, err := h.ImportShadow(o.key)
					if errors.Is(err, volume.ErrNotFound) {
						return nil
					}
					if err != nil {
						return err
					}
					if shadow {
						_, err = h.PurgeAccepted(o.key)
						return err
					}
					if _, err = h.RecordInfo(o.key); errors.Is(err, volume.ErrNotFound) {
						return nil
					}
					if err != nil {
						return err
					}
				}
			}
			if o.baseDigest != ([32]byte{}) {
				return h.RestoreDeltaSource(o.key, o.baseDigest, info, source, opts)
			}
			// The final private import reservation is adopted in ONE native
			// publication. Purge-then-restore exposed an avoidable empty interval
			// and discarded the old shadow on a failed replacement.
			return h.RestoreSeekable(o.key, info, source, opts)
		})
		r.consumed(t, store, reservedBefore)
		r.server.opMu.Unlock()
		if err != nil {
			return nil, err
		}
		snapshot.digest.Write([]byte{0})
		snapshot.digest.Write(o.header)
		snapshot.digest.Write(o.hash.Sum(nil))
		if !o.info.Deleted {
			if o.info.Length > math.MaxUint64-snapshot.logicalUsed {
				return nil, volume.ErrRange
			}
			snapshot.logicalUsed += o.info.Length
		}
		o.close()
		snapshot.object = nil
		return nil, nil
	case peerRangeReceipts:
		n := d.Count(64)
		if n == 0 || n > len(d.B)/rangeReceiptBytes {
			return nil, client.ErrProtocol
		}
		var records []volume.RequestRecord
		var raw [][]byte
		for i := 0; i < n; i++ {
			b := append([]byte{}, d.Take(rangeReceiptBytes)...)
			sub := client.Decoder{B: b}
			record := decodeRangeReceipt(&sub)
			if sub.Done() != nil || record.Key.Bucket != volume.ID(t.plan.Before.Bucket) || !t.plan.contains(record.Key.Object) || cut.owns(record.Key.Object) {
				return nil, client.ErrProtocol
			}
			records = append(records, record)
			raw = append(raw, b)
		}
		if d.Done() != nil {
			return nil, client.ErrProtocol
		}
		store, err := r.destination(t.plan)
		if err != nil {
			return nil, err
		}
		for _, record := range records {
			end, err := r.server.beginRebuildIO(r.server.ctx)
			if err != nil {
				return nil, err
			}
			err = func() error {
				defer end()
				r.server.opMu.Lock()
				defer r.server.opMu.Unlock()
				before := store.ImportReservedPhysical()
				allowance, err := r.allowance(t, force)
				if err != nil {
					return err
				}
				var generation uint64
				err = r.server.publishObjectLocally(r.server.ctx, store, record.Key, record.ID, func(h *volume.Handle) error {
					if err := h.RestoreRequestWithOptions(record, volume.Options{Accepted: true, InFlightAllowance: allowance, ImportShadow: true}); err != nil {
						return err
					}
					var e error
					generation, e = h.Generation()
					if e != nil {
						return &volume.PublicationError{Cause: e}
					}
					return nil
				})
				r.consumed(t, store, before)
				if err != nil {
					return err
				}
				snapshot.generation = max(snapshot.generation, generation)
				return nil
			}()
			if err != nil {
				return nil, err
			}
		}
		for _, b := range raw {
			snapshot.digest.Write([]byte{1})
			snapshot.digest.Write(b)
		}
		return nil, nil
	case peerRangeSnapshotEnd:
		digest := d.Take(32)
		quotaUsed := uint64(0)
		if schema >= 2 {
			quotaUsed = d.U64()
		}
		if d.Done() != nil || snapshot.object != nil || !bytes.Equal(digest, snapshot.digest.Sum(nil)) {
			return nil, client.ErrProtocol
		}
		if err := r.checkPhysicalActivation(t, quotaUsed); err != nil {
			return nil, err
		}
		if !snapshot.final {
			return append([]byte{}, digest...), nil
		}
		// Preflight while OLD serves writes. This acknowledgement confers no
		// authority. Final READY still checks the exact digest and credits.
		if snapshot.generation != 0 {
			store, err := r.destination(t.plan)
			if err != nil {
				return nil, err
			}
			if err := store.CheckpointThrough(snapshot.generation); err != nil {
				return nil, err
			}
			snapshot.generation = 0
		}
		if schema == 3 {
			r.mu.Lock()
			t.checkCut = true
			r.mu.Unlock()
			return append([]byte{}, digest...), nil
		}
		var sum [32]byte
		copy(sum[:], digest)
		logicalUsed, err := r.handoffLogicalUsage(r.server.ctx, t.plan, snapshot.logicalUsed)
		if err != nil {
			return nil, err
		}
		proof, err := r.readyWithForce(id, sum, false, force, logicalUsed, quotaUsed)
		if err != nil {
			return nil, err
		}
		return proof.MarshalBinary()
	}
	return nil, client.ErrProtocol
}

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
		if opcode == peerReplicaTopologyReady || opcode == peerReplicaTopologyCleanup {
			return r.server.replicaTopologyMessage(client.Message{Kind: client.Request, Opcode: opcode, Body: body}, r.node)
		}
		return r.server.rangePeerMessage(client.Message{Kind: client.Request, Opcode: opcode, Body: body}, r.node, r.server.boot)
	}
	return (peerControlParticipants{runtime: r.server.control}).call(ctx, node, opcode, body)
}

// sourceVolumes contains authoritative storage only; retained stale copies from
// an earlier handoff must never be re-exported over a newer range location.
func (r *rangeManager) sourceVolumes(p rangePlan) []*volume.Volume {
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
		if p.Source == p.Target && v.Identity().VolumeID == p.Volume {
			continue
		}
		if pin == (volume.ID{}) || v.Identity().VolumeID == pin {
			out = append(out, v)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Identity().VolumeID.String() < out[j].Identity().VolumeID.String() })
	return out
}

func (r *rangeManager) sendSnapshot(ctx context.Context, p rangePlan, final bool) ([32]byte, client.Proof, error) {
	return r.transferSnapshot(ctx, p, final, false)
}

func (r *rangeManager) transferSnapshot(ctx context.Context, p rangePlan, final, online bool) (_ [32]byte, _ client.Proof, retErr error) {
	phase := "target initialization"
	storeID := p.Volume
	var object volume.ObjectID
	defer func() {
		if retErr != nil {
			retErr = fmt.Errorf("snapshot %s volume=%s object=%x: %w", phase, storeID, object, retErr)
		}
	}()
	id := p.id()
	r.mu.Lock()
	prior := r.txns[id].cut
	r.mu.Unlock()
	if prior != nil {
		if err := r.sendCut(ctx, p, prior); err != nil {
			return [32]byte{}, client.Proof{}, err
		}
	}
	e := rangeMessage(peerRangeSnapshot, id)
	e.Bool(final)
	if final && !online && !p.ram() && p.Source != p.Target {
		r.mu.Lock()
		if r.txns[id].fenced {
			e.B[0] = 3
		}
		r.mu.Unlock()
	}
	reply, initErr := r.call(ctx, p.Target, peerRangeSnapshot, e.B)
	if initErr != nil {
		return [32]byte{}, client.Proof{}, initErr
	}
	empty := len(reply) == 1 && reply[0] == 1
	if !empty && len(reply) != 0 {
		d := client.Decoder{B: reply}
		var sum [32]byte
		copy(sum[:], d.Take(32))
		used, quota := d.U64(), d.U64()
		proof, err := client.DecodeProof(d.Take(56))
		if e.B[0] != 3 || d.Done() != nil || err != nil || proof.Node != p.Target || proof.RecordSequence == 0 || sum == ([32]byte{}) {
			return sum, client.Proof{}, client.ErrProtocol
		}
		r.mu.Lock()
		r.txns[id].pendingUsed, r.txns[id].pendingQuota = used, quota
		r.mu.Unlock()
		return sum, proof, nil
	}
	seeds := map[*volume.Volume]*rangeAccountingSeed{}
	{
		for _, v := range r.sourceVolumes(p) {
			phase, storeID = "source accounting observation", v.Identity().VolumeID
			seed, err := observeRangeAccounting(v, p, true)
			if err != nil {
				return [32]byte{}, client.Proof{}, err
			}
			seeds[v] = seed
			defer func(v *volume.Volume, seed *rangeAccountingSeed) {
				if !seed.retained {
					_ = v.ReleaseAccountingRange(seed.token)
				}
			}(v, seed)
		}
	}
	var capacityErr error
	learnOnFailure := false
	for _, seed := range seeds {
		learnOnFailure = learnOnFailure || seed.needed
	}
	// A measured single source has an unambiguous ordered cursor. Track
	// foreground publications from the start, including inserts into gaps.
	var live *rangeAccountingSeed
	// A physical debit can require durable source READY before the
	// destination is ready. Keep that transcript reproducible on retry.
	priority := online && len(seeds) == 1 && p.Source != p.Target && !p.ram() && !p.ReplicaAdd && !p.ReplicaRelocate && !p.ReplicaRemove && !p.ReplicaPromote
	keywise := false
	if priority {
		b, err := r.server.Bucket(volume.ID(p.Before.Bucket))
		if err != nil {
			return [32]byte{}, client.Proof{}, err
		}
		limits := quotaPolicy(b.storageDescription()).Limits
		priority = limits.Unlimited || limits.Accounting != "physical"
		d := b.storageDescription()
		keywise = limits.Unlimited && len(d.ClonePeers) == 0 && !r.server.requiresUserQuotaLogicalHandoff(d) && forceScopeContext(ctx) == nil
	}
	if priority {
		for v, seed := range seeds {
			if !seed.needed {
				if err := v.WatchRangeChanges(seed.token); err != nil {
					return [32]byte{}, client.Proof{}, err
				}
				live = seed
			}
		}
	}
	digest := sha256.New()
	var logicalUsed uint64
	if prior != nil {
		logicalUsed = prior.Used
	}
	if live != nil && keywise {
		r.mu.Lock()
		r.txns[id].directDelete = true
		r.mu.Unlock()
		for v := range seeds {
			if err := r.sendSnapshotReceipts(ctx, p, v, live, false, digest); err != nil {
				return [32]byte{}, client.Proof{}, err
			}
		}
	}
	selectSource := func(key volume.Key) (*volume.Volume, error) {
		v, err := r.selectSnapshotSource(p, key)
		if keywise && errors.Is(err, volume.ErrNotFound) {
			for store := range seeds {
				return store, nil
			}
		}
		return v, err
	}
	send := func(v *volume.Volume, key volume.Key, previous *uint64) error {
		header, hash, err := r.sendObject(ctx, p, v, key, previous, keywise, empty)
		if err != nil {
			return err
		}
		digest.Write([]byte{0})
		digest.Write(header)
		digest.Write(hash[:])
		d := client.Decoder{B: header}
		_, info := decodeRangeInfo(&d)
		if d.Done() != nil {
			return client.ErrProtocol
		}
		if previous != nil {
			if *previous > logicalUsed {
				return volume.ErrRange
			}
			logicalUsed -= *previous
		}
		if !info.Deleted {
			if info.Length > math.MaxUint64-logicalUsed {
				return volume.ErrRange
			}
			logicalUsed += info.Length
		}
		if live != nil {
			v.SentRangeObject(&live.token, key.Object, info.Length)
		}
		return nil
	}
	for _, v := range r.sourceVolumes(p) {
		ahead := make(map[volume.ObjectID]bool)
		var after *volume.ObjectID
		if prior != nil && !seeds[v].needed {
			after = &prior.Through
			for _, k := range prior.Ahead {
				ahead[k] = true
			}
		}
		for {
			phase, storeID = "source object inventory", v.Identity().VolumeID
			h, err := v.Open(false)
			if err != nil {
				return [32]byte{}, client.Proof{}, err
			}
			records, err := p.scanObjects(h, after, 128)
			if err == nil && seeds[v] != nil && seeds[v].needed {
				for _, record := range records {
					row, e := h.AccountingForObject(record.Key)
					if e != nil {
						err = e
						break
					}
					seeds[v].add(row)
				}
			}
			h.Close()
			if err != nil {
				return [32]byte{}, client.Proof{}, err
			}
			if len(records) == 0 {
				break
			}
			prioritized := false
			for index, record := range records {
				urgent := false
				if err := ctx.Err(); err != nil {
					return [32]byte{}, client.Proof{}, err
				}
				// Finish only this already-started metadata pass after a
				// capacity refusal. Never read/send further object payloads.
				if capacityErr != nil {
					continue
				}
				if err := r.server.waitForUserIO(ctx); err != nil {
					return [32]byte{}, client.Proof{}, err
				}
				if !p.contains(record.Key.Object) {
					continue
				}
				if prior.owns(record.Key.Object) {
					delete(ahead, record.Key.Object)
					continue
				}
				// Interleave at most one urgent key per inventory item. A
				// hot key cannot starve the cursor. Skip its later bulk copy.
				if live != nil {
					if len(ahead) < 256 {
						if hot, old, ok := v.NextRangeChange(live.token); ok {
							urgent = true
							key := volume.Key{Bucket: record.Key.Bucket, Object: hot}
							selected, err := selectSource(key)
							if err != nil {
								return [32]byte{}, client.Proof{}, err
							}
							if selected != v {
								return [32]byte{}, client.Proof{}, volume.ErrBusy
							}
							previous := &old
							if bytes.Compare(hot[:], record.Key.Object[:]) >= 0 && !ahead[hot] {
								previous = nil
								ahead[hot] = true
							}
							if err := send(v, key, previous); err != nil {
								return [32]byte{}, client.Proof{}, err
							}
						}
					}
				}
				if ahead[record.Key.Object] {
					delete(ahead, record.Key.Object)
				} else {
					phase, object = "source selection", record.Key.Object
					selected, err := selectSource(record.Key)
					if err != nil {
						return [32]byte{}, client.Proof{}, err
					}
					if selected != v {
						continue
					}
					phase = "object transfer"
					if err := send(v, record.Key, nil); err != nil {
						if statusOf(err) == 507 && learnOnFailure {
							capacityErr = err
							continue
						}
						return [32]byte{}, client.Proof{}, err
					}
				}
				if keywise && live != nil && (urgent && !prioritized || index == 127) && capacityErr == nil && v.AccountingRangeUnchanged(live.token) {
					prioritized = true
					last := record.Key.Object
					var sum [32]byte
					copy(sum[:], digest.Sum(nil))
					if _, err := r.snapshotEnd(ctx, p, sum, 0, 3); err != nil {
						return sum, client.Proof{}, err
					}
					c := &keyCut{Through: last, Used: logicalUsed}
					for k := range ahead {
						if bytes.Compare(k[:], last[:]) > 0 {
							c.Ahead = append(c.Ahead, k)
						}
					}
					if err := r.releaseKeys(ctx, p, v, live, c); err != nil && !errors.Is(err, volume.ErrBusy) {
						return sum, client.Proof{}, err
					}
				}
			}
			last := records[len(records)-1].Key.Object
			after = &last
		}
	}
	for _, v := range r.sourceVolumes(p) {
		if live != nil && keywise {
			continue
		}
		phase, storeID = "receipt transfer", v.Identity().VolumeID
		if err := r.sendSnapshotReceipts(ctx, p, v, seeds[v], capacityErr != nil, digest); err != nil {
			return [32]byte{}, client.Proof{}, err
		}
	}

	if p.Source == p.Target {
		local, err := r.destination(p)
		if err != nil {
			return [32]byte{}, client.Proof{}, err
		}
		phase, storeID = "local accounting observation", local.Identity().VolumeID
		seed, err := observeRangeAccounting(local, p, true)
		if err != nil {
			return [32]byte{}, client.Proof{}, err
		}
		seeds[local] = seed
		defer func() {
			if !seed.retained {
				_ = local.ReleaseAccountingRange(seed.token)
			}
		}()
		phase = "local inventory"
		n, err := r.sendLocalSnapshotInventory(ctx, p, local, seed, digest, capacityErr != nil)
		if err != nil {
			return [32]byte{}, client.Proof{}, err
		}
		if n > math.MaxUint64-logicalUsed {
			return [32]byte{}, client.Proof{}, volume.ErrRange
		}
		logicalUsed += n
	}
	for v, seed := range seeds {
		if seed.needed {
			phase, storeID = "accounting seed publication", v.Identity().VolumeID
			if err := v.SeedAccountingRange(seed.token, seed.totals); err != nil {
				if capacityErr != nil {
					return [32]byte{}, client.Proof{}, capacityErr
				}
				// Concurrent source writes are permitted during the bulk pass.
				// They invalidate its optional accounting observation; only
				// the later frozen pass can authorize ownership publication.
				if !final && errors.Is(err, volume.ErrBusy) {
					continue
				}
				return [32]byte{}, client.Proof{}, err
			}
			if capacityErr != nil {
				r.retainAccountingHint(p, v, seed)
			}
		}
	}
	if capacityErr != nil {
		return [32]byte{}, client.Proof{}, capacityErr
	}
	var sum [32]byte
	copy(sum[:], digest.Sum(nil))
	r.mu.Lock()
	ready, quotaUsed := r.txns[id].sourceReady.RecordSequence != 0, r.txns[id].quotaUsed
	r.mu.Unlock()
	var err error
	if !ready {
		phase = "physical footprint"
		if quotaUsed, err = r.physicalFootprint(p); err != nil {
			return sum, client.Proof{}, err
		}
	}
	if final {
		if online {
			// A target checkpoint can be slow. Refresh only keys published
			// during that wait, before asking OLD to relinquish authority.
			for {
				for v, seed := range seeds {
					if seed == live {
						continue
					}
					if err := v.WatchRangeChanges(seed.token); err != nil {
						return sum, client.Proof{}, err
					}
				}
				phase = "target checkpoint"
				if _, err := r.snapshotEnd(ctx, p, sum, quotaUsed, 3); err != nil {
					return sum, client.Proof{}, err
				}
				live = nil
				changed := false
				for v, seed := range seeds {
					keys, err := v.TakeRangeChanges(&seed.token)
					if err != nil {
						return sum, client.Proof{}, err
					}
					if len(keys) > 0 && !priority {
						return sum, client.Proof{}, volume.ErrBusy
					}
					for object, previous := range keys {
						key := volume.Key{Bucket: seed.token.Range.Bucket, Object: object}
						selected, err := selectSource(key)
						if err != nil {
							return sum, client.Proof{}, err
						}
						if selected != v {
							return sum, client.Proof{}, volume.ErrBusy
						}
						if err = send(v, key, &previous); err != nil {
							return sum, client.Proof{}, err
						}
						changed = true
					}
				}
				if !changed {
					break
				}
				copy(sum[:], digest.Sum(nil))
				if quotaUsed, err = r.physicalFootprint(p); err != nil {
					return sum, client.Proof{}, err
				}
			}
		}
		phase = "logical handoff proof"
		logicalUsed, err = r.handoffLogicalUsage(ctx, p, logicalUsed)
		if err != nil {
			return sum, client.Proof{}, err
		}
		if online {
			if keywise {
				end, toEnd, _ := client.RangeEnd(p.Moving.Start, p.Moving.PrefixBits)
				if toEnd {
					end = client.ObjectID{}
				}
				for i := len(end) - 1; i >= 0; i-- {
					end[i]--
					if end[i] != 255 {
						break
					}
				}
				c := &keyCut{Through: volume.ObjectID(end), Used: logicalUsed}
				r.mu.Lock()
				done := r.txns[id].cut.owns(c.Through) && r.txns[id].cut.Through == c.Through
				r.mu.Unlock()
				if !done {
					for v, seed := range seeds {
						if err := r.releaseKeys(ctx, p, v, seed, c); err != nil {
							return sum, client.Proof{}, err
						}
					}
				}
			}
			phase = "source inventory validation"
			if err := r.fenceSnapshot(id, seeds); err != nil {
				return sum, client.Proof{}, err
			}
		}
		// Relocation must include every abort through the last source write.
		if err := r.sendReplicaAbortHistory(ctx, p); err != nil {
			return sum, client.Proof{}, err
		}
		r.mu.Lock()
		r.txns[id].pendingQuota = quotaUsed
		r.txns[id].pendingUsed = logicalUsed
		r.mu.Unlock()
		if quotaUsed != 0 {
			if _, err := r.ready(id, sum, true, logicalUsed, quotaUsed); err != nil {
				return sum, client.Proof{}, err
			}
		}
	}
	phase = "target final proof"
	schema := byte(1)
	if quotaUsed != 0 {
		schema = 2
	}
	body, err := r.snapshotEnd(ctx, p, sum, quotaUsed, schema)
	if err == nil && !final && !bytes.Equal(body, sum[:]) {
		err = client.ErrProtocol
	}
	if err != nil || !final {
		return sum, client.Proof{}, err
	}
	proof, err := client.DecodeProof(body)
	return sum, proof, err
}

func (r *rangeManager) snapshotEnd(ctx context.Context, p rangePlan, sum [32]byte, quotaUsed uint64, schema byte) ([]byte, error) {
	e := rangeMessage(peerRangeSnapshotEnd, p.id())
	e.B[0] = schema
	e.B = append(e.B, sum[:]...)
	if schema >= 2 {
		e.U64(quotaUsed)
	}
	var body []byte
	var err error
	for {
		body, err = r.call(ctx, p.Target, peerRangeSnapshotEnd, e.B)
		if err == nil || statusOf(err) != 503 || !strings.Contains(err.Error(), "waiting for physical handoff growth credits") {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	if err == nil && schema == 3 && !bytes.Equal(body, sum[:]) {
		return nil, client.ErrProtocol
	}
	return body, err
}

func (r *rangeManager) sendObject(ctx context.Context, p rangePlan, v *volume.Volume, key volume.Key, replaced *uint64, direct, empty bool) ([]byte, [32]byte, error) {
	pool := r.server.memoryBudgetPool()
	_, limit := pool.Usage()
	credit, ok := pool.TryReserveFloor(nil, (5<<20)+(512<<10), min(limit/8, 1<<20))
	if !ok {
		return nil, [32]byte{}, fail(503, "range transfer memory budget busy; retry")
	}
	defer credit.Release()
	var info volume.Info
	var pin *volume.PinnedRead
	end, err := r.server.beginRebuildIO(ctx)
	if err != nil {
		return nil, [32]byte{}, err
	}
	h, err := v.Open(false)
	if err != nil {
		end()
		return nil, [32]byte{}, err
	}
	info, err = h.RecordInfo(key)
	if direct && errors.Is(err, volume.ErrNotFound) {
		// OLD is the sole authority. An observed absence invalidates
		// a staged value without reading or sending any object bytes.
		info, err = volume.Info{Deleted: true}, nil
	}
	if err == nil && !info.Deleted {
		pin, err = h.PinRead(key, 0, ^uint64(0))
		if err == nil {
			info = pin.Info()
		}
	}
	h.Close()
	end()
	if err != nil {
		return nil, [32]byte{}, err
	}
	if pin != nil {
		defer pin.Close()
	}
	header := client.Encoder{}
	encodeRangeInfo(&header, key, info)
	walk := r.server.rangeWalker(ctx, v, pin)
	var deltaBase [32]byte
	var deltaHashes [][32]byte
	if !empty || replaced != nil {
		digest := sha256.New()
		digest.Write(header.B)
		err := walk(func(offset uint64, data []byte) error {
			chunk := client.Encoder{}
			chunk.U64(offset)
			chunk.Blob(data)
			_, err := digest.Write(chunk.B)
			return err
		})
		if err != nil {
			return nil, [32]byte{}, err
		}

		probe := rangeMessage(peerRangeProbe, p.id())
		probe.B = append(probe.B, header.B...)
		probe.B = digest.Sum(probe.B)
		if replaced != nil {
			probe.B[0] = 3
			probe.U64(*replaced)
		}
		probeBody, err := r.call(ctx, p.Target, peerRangeProbe, probe.B)
		if err != nil {
			return nil, [32]byte{}, err
		}
		decoder := client.Decoder{B: probeBody}
		have := decoder.Bool()
		var prior [32]byte
		if have {
			copy(prior[:], decoder.Take(32))
		}
		if !have && len(decoder.B) != 0 {
			copy(deltaBase[:], decoder.Take(32))
			page, count := decoder.U32(), decoder.U32()
			if page != rangeDeltaPage || count == 0 || count > rangeDeltaMaxPages || uint64(count)*32 != uint64(len(decoder.B)) || info.Length == 0 || uint64(count) != (info.Length+rangeDeltaPage-1)/rangeDeltaPage {
				return nil, [32]byte{}, client.ErrProtocol
			}
			deltaHashes = make([][32]byte, int(count))
			for i := range deltaHashes {
				copy(deltaHashes[i][:], decoder.Take(32))
			}
		}
		if decoder.Done() != nil {
			return nil, [32]byte{}, client.ErrProtocol
		}
		if have {
			return header.B, prior, nil
		}
	}
	id := p.id()
	transfer := client.NewRequestID()
	hash := sha256.New()
	hash.Write(header.B)
	// Only a dense snapshot with exactly the probed shape can use page deltas.
	useDelta := deltaBase != ([32]byte{}) && !info.Deleted
	if useDelta {
		var allocated uint64
		for _, extent := range pin.Extents() {
			if !extent.Zero {
				allocated += extent.Length
			}
		}
		useDelta = allocated == info.Length
	}
	e := rangeMessage(peerRangeObject, id)
	if useDelta {
		binary.LittleEndian.PutUint16(e.B[:2], 2)
	}
	e.ID(transfer)
	e.B = append(e.B, header.B...)
	if useDelta {
		e.B = append(e.B, deltaBase[:]...)
	}
	if _, err := r.call(ctx, p.Target, peerRangeObject, e.B); err != nil {
		return nil, [32]byte{}, err
	}
	err = walk(func(offset uint64, payload []byte) error {
		unchanged := func(at, stop int) bool {
			pos := offset + uint64(at)
			return useDelta && pos%rangeDeltaPage == 0 && pos/rangeDeltaPage < uint64(len(deltaHashes)) && sha256.Sum256(payload[at:stop]) == deltaHashes[pos/rangeDeltaPage]
		}
		for at := 0; at < len(payload); {
			start := at
			stop := len(payload)
			if useDelta {
				stop = min(at+rangeDeltaPage, len(payload))
				if unchanged(at, stop) {
					at = stop
					continue
				}
				// Adjacent changed pages share one request, up to the normal
				// 1-MiB message bound; scattered updates keep their gaps.
				for stop < len(payload) {
					next := min(stop+rangeDeltaPage, len(payload))
					if unchanged(stop, next) {
						break
					}
					stop = next
				}
			}
			piece := payload[start:stop]
			pos := offset + uint64(start)
			at = stop
			chunk := client.Encoder{}
			chunk.U64(pos)
			chunk.Blob(piece)
			hash.Write(chunk.B)
			e := rangeMessage(peerRangeChunk, id)
			e.ID(transfer)
			e.B = append(e.B, chunk.B...)
			if _, err := r.call(ctx, p.Target, peerRangeChunk, e.B); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, [32]byte{}, err
	}

	var sum [32]byte
	copy(sum[:], hash.Sum(nil))
	e = rangeMessage(peerRangeObjectEnd, id)
	e.ID(transfer)
	if _, err := r.call(ctx, p.Target, peerRangeObjectEnd, e.B); err != nil {
		return nil, [32]byte{}, err
	}
	return header.B, sum, nil
}

// Compare actual bytes when reusing transfer progress. Equal lengths
// do not establish that a source object remained unchanged between snapshots.
func rangeObjectDigest(ctx context.Context, h *volume.Handle, key volume.Key, info volume.Info) ([32]byte, error) {
	e := client.Encoder{}
	encodeRangeInfo(&e, key, info)
	hash := sha256.New()
	hash.Write(e.B)
	var sum [32]byte
	if !info.Deleted {
		extents, err := h.Extents(key)
		if err != nil {
			return sum, err
		}
		for _, extent := range extents {
			if extent.Zero {
				continue
			}
			for offset, left := extent.Offset, extent.Length; left > 0; {
				if err := ctx.Err(); err != nil {
					return sum, err
				}
				length := min(left, 1<<20)
				data := make([]byte, int(length))
				n, err := h.ReadAt(key, data, offset)
				if err != nil && err != io.EOF {
					return sum, err
				}
				if uint64(n) != length {
					return sum, io.ErrUnexpectedEOF
				}
				chunk := client.Encoder{}
				chunk.U64(offset)
				chunk.Blob(data)
				hash.Write(chunk.B)
				offset += length
				left -= length
			}
		}
	}
	copy(sum[:], hash.Sum(nil))
	return sum, nil
}
