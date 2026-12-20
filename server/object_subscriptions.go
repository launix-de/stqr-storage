// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"sync"
	"sync/atomic"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/transfer"
	"github.com/launix-de/stqr-storage/volume"
)

// Payload retention is byte-bounded. A slow subscriber is told to resnapshot;
// a full socket queue retains a bounded, payload-free resnapshot notice without
// disconnecting unrelated object operations on that socket.
const maxSubscriptionJournalBytes = 64 << 20
const maxSubscriptionEntryBytes = 1 << 20
const maxSubscriptionJournalEvents = 16

type objectSubscription struct {
	ws                                    *wsSession
	id                                    client.ID
	key                                   volume.Key
	ranged                                bool
	invalidate                            bool
	share, exclusive, releasing, returned bool
	grant                                 uint64
	recall                                chan struct{}
	offset, length, cursor                uint64
	epoch                                 uint64
	runtime                               client.ID
	journal                               []subscriptionJournalEntry
	bytes                                 int
	memory                                *subscriptionMemoryCredit
}
type subscriptionJournalEntry struct {
	cursor uint64
	bytes  int
	update client.ObjectUpdate
	memory *memorybudget.Credit
}
type objectSubscriptionRegistry struct {
	mu              sync.Mutex
	objects         map[volume.Key]map[*objectSubscription]struct{}
	sessions        map[*wsSession]map[client.ID]*objectSubscription
	count, bytes    int
	resyncCount     atomic.Int64
	descriptorBytes atomic.Int64
	snapshotBytes   uint64
	mutations       map[volume.Key]int
	writers         map[volume.ID]map[volume.ObjectID]*objectSubscription
	cloneSource     *volume.ID
}

// Snapshot payloads are transient RAM, never temporary files or durable state.
// Reserve before allocating so concurrent large subscriptions cannot exhaust RAM.
// This shares the existing per-transfer staging ceiling across the node; exhaustion
// is temporary resource pressure (507), not an on-disk object size restriction.
func (r *objectSubscriptionRegistry) reserveSnapshot(n uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n > maxObjectStagingBytes-r.snapshotBytes {
		return fail(507, "subscription snapshot memory budget exhausted")
	}
	r.snapshotBytes += n
	return nil
}
func (r *objectSubscriptionRegistry) releaseSnapshot(n uint64) {
	r.mu.Lock()
	r.snapshotBytes -= n
	r.mu.Unlock()
}

func (r *objectSubscriptionRegistry) removeLocked(sub *objectSubscription) {
	if r.sessions[sub.ws][sub.id] != sub {
		return
	}
	if sub.exclusive {
		bucket := sub.key.Bucket
		delete(r.writers[bucket], sub.key.Object)
		if len(r.writers[bucket]) == 0 {
			delete(r.writers, bucket)
		}
	}
	if sub.recall != nil {
		close(sub.recall)
	}
	delete(r.sessions[sub.ws], sub.id)
	if len(r.sessions[sub.ws]) == 0 {
		delete(r.sessions, sub.ws)
	}
	delete(r.objects[sub.key], sub)
	if len(r.objects[sub.key]) == 0 {
		delete(r.objects, sub.key)
	}
	for _, entry := range sub.journal {
		if entry.memory != nil {
			entry.memory.Release()
		}
	}
	sub.journal = nil
	r.count--
	r.bytes -= sub.bytes
	sub.memory.release()
	sub.memory = nil
}
func (r *objectSubscriptionRegistry) closeSession(ws *wsSession) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ws.subscriptionResync.clear()
	for _, sub := range r.sessions[ws] {
		r.removeLocked(sub)
	}
}
func (r *objectSubscriptionRegistry) add(sub *objectSubscription) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.objects == nil {
		r.objects = map[volume.Key]map[*objectSubscription]struct{}{}
		r.sessions = map[*wsSession]map[client.ID]*objectSubscription{}
	}
	select {
	case <-sub.ws.done:
		return context.Canceled
	default:
	}
	if sub.ws.authorization == nil || sub.ws.authorization.invalid.Load() {
		return ErrBucketForbidden
	}
	if sub.exclusive && r.cloneSource != nil && *r.cloneSource == sub.key.Bucket {
		return fail(503, "clone in progress")
	}
	if sub.share && r.mutations[sub.key] != 0 {
		return fail(503, "mutation in progress")
	}
	// Ordinary subscriptions are frequent and can share one key. Scanning
	// all its readers on each registration makes empty watches quadratic.
	if r.writers[sub.key.Bucket][sub.key.Object] != nil {
		return fail(503, "share conflict")
	}
	if sub.exclusive {
		for other := range r.objects[sub.key] {
			if other.share {
				return fail(503, "share conflict")
			}
		}
	}
	if old := r.sessions[sub.ws][sub.id]; old != nil {
		return fail(409, "subscription ID is already active; unsubscribe before reusing it")
	}
	_, conflict, closed := sub.ws.subscriptionResync.registration(sub.id)
	if closed {
		return context.Canceled
	}
	if conflict {
		return fail(409, "subscription ID is awaiting resnapshot; unsubscribe before reusing it")
	}
	// Byte admission includes empty descriptors, indexes and deferred invalidations;
	// neither a zero-byte snapshot nor a drained journal makes a watch free.
	memory, err := r.reserveDescriptorLocked(sub.ws)
	if err != nil {
		return err
	}
	sub.memory = memory
	if sub.exclusive {
		bucket := sub.key.Bucket
		if r.writers == nil {
			r.writers = make(map[volume.ID]map[volume.ObjectID]*objectSubscription)
		}
		if r.writers[bucket] == nil {
			r.writers[bucket] = make(map[volume.ObjectID]*objectSubscription)
		}
		r.writers[bucket][sub.key.Object] = sub
	}
	if r.objects[sub.key] == nil {
		r.objects[sub.key] = map[*objectSubscription]struct{}{}
	}
	if r.sessions[sub.ws] == nil {
		r.sessions[sub.ws] = map[client.ID]*objectSubscription{}
	}
	r.objects[sub.key][sub] = struct{}{}
	r.sessions[sub.ws][sub.id] = sub
	r.count++
	return nil
}
func (r *objectSubscriptionRegistry) watched(key volume.Key) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.objects[key]) != 0
}
func (r *objectSubscriptionRegistry) sendLocked(sub *objectSubscription, u client.ObjectUpdate) bool {
	temporary, ok := sub.ws.reserveMemory(uint64(len(u.Data)) + 256)
	if !ok {
		return r.deferResyncLocked(sub, u)
	}
	defer temporary.Release()
	body, err := u.MarshalTransfer(sub.ws.rawTransfer.Load())
	if err != nil {
		sub.ws.close()
		return false
	}
	if sub.ws.durabilityCap.Load() {
		if mark, ok := sub.ws.server.acceptedMark(sub.key.Bucket); ok {
			if !sub.ws.tryQueueMessage(client.Message{Kind: client.Push, Opcode: client.DurabilityNotice, Body: mark.MarshalBinary()}) {
				return r.deferResyncLocked(sub, u)
			}
		}
	}
	if sub.ws.tryQueueMessage(client.Message{Kind: client.Push, Opcode: client.ObjectUpdateMessage, ID: client.NewRequestID(), Body: body}) {
		return true
	}
	return r.deferResyncLocked(sub, u)
}

// Called under the same explicit object guard that committed the mutation.
// Readers register under a matching shared guard, closing the snapshot/listen gap.
func (r *objectSubscriptionRegistry) publish(key volume.Key, info volume.Info, h *volume.Handle, volumes ...*volume.Volume) {
	var generation uint64
	if h != nil {
		generation, _ = h.Generation()
	}
	r.publishCaptured(key, info, generation, func(off, n uint64) ([]byte, error) {
		data, _, err := h.GetRange(key, off, n)
		return data, err
	}, volumes...)
}

// The caller retains its native write handle across capture and publication.
// Registration takes the corresponding read handle, preserving snapshot/listen
// ordering. The registry mutex protects RAM only: payload capture runs outside
// it, so UNSUBSCRIBE and ACK never wait for storage through this lock.
// Capture tickets bind the initial descriptor, cursor and placement. If another
// publisher wins while capture is pending, force resnapshot instead of sending
// an older replacement after that winner. Removal/re-registration is a different
// descriptor even when a barrier client deliberately reuses its subscription ID.
func (r *objectSubscriptionRegistry) publishCaptured(key volume.Key, info volume.Info, generation uint64, capture func(uint64, uint64) ([]byte, error), volumes ...*volume.Volume) {
	r.mu.Lock()
	var reserved uint64
	var captureCredits []*memorybudget.Credit
	defer func() {
		for _, credit := range captureCredits {
			credit.Release()
		}
	}()
	defer func() { r.snapshotBytes -= reserved; r.mu.Unlock() }()
	type ticket struct {
		sub           *objectSubscription
		cursor, epoch uint64
		runtime       client.ID
	}
	targets := make([]ticket, 0, len(r.objects[key]))
	for sub := range r.objects[key] {
		if sub.releasing {
			continue
		}
		targets = append(targets, ticket{sub, sub.cursor, sub.epoch, sub.runtime})
	}
	type window struct{ off, length uint64 }
	type snapshot struct {
		data []byte
		err  error
	}
	snapshots := map[window]snapshot{}
	for _, target := range targets {
		sub := target.sub
		if r.sessions[sub.ws][sub.id] != sub {
			continue
		}
		if sub.ws.authorization == nil || sub.ws.authorization.invalid.Load() {
			r.removeLocked(sub)
			sub.ws.close()
			continue
		}
		u := client.ObjectUpdate{Subscription: sub.id, Parts: 1, Change: client.UpdateReplace, NewLength: info.Length}
		if sub.invalidate {
			if sub.cursor == math.MaxUint64 {
				r.removeLocked(sub)
				sub.ws.close()
				continue
			}
			sub.cursor++
			u.Cursor = sub.cursor
			u.Change = client.UpdateInvalidated
			if len(volumes) > 0 {
				sub.ws.observeConnectionVolume(volumes[0], generation)
			}
			r.sendLocked(sub, u)
			r.removeLocked(sub)
			continue
		}
		off, n := uint64(0), info.Length
		if sub.ranged {
			off = sub.offset
			n = min(sub.length, info.Length-min(off, info.Length))
			u.Offset = off
		}
		stale := sub.cursor != target.cursor || sub.epoch != target.epoch || sub.runtime != target.runtime
		if info.Deleted {
			u.Change = client.UpdateDelete
			n = 0
		} else if stale || n > maxSubscriptionEntryBytes {
			u.Change = client.UpdateResyncRequired
			n = 0
		}
		cost := int(n) + 128
		if sub.cursor == math.MaxUint64 || len(sub.journal) >= maxSubscriptionJournalEvents || sub.bytes+cost > maxSubscriptionEntryBytes || r.retainedBytesLocked()+cost > maxSubscriptionJournalBytes {
			u.Change = client.UpdateResyncRequired
			n = 0
		}
		if len(sub.ws.responses) == cap(sub.ws.responses) {
			sub.cursor++
			u.Cursor = sub.cursor
			r.deferResyncLocked(sub, u)
			continue
		}
		var temporary uint64
		if n > 0 {
			w := window{off, n}
			snap, ok := snapshots[w]
			if !ok {
				if n > maxObjectStagingBytes-r.snapshotBytes {
					snap.err = fail(507, "subscription publication memory budget exhausted")
				} else if credit, ok := sub.ws.reserveMemory(n + (64 << 10)); !ok {
					snap.err = fail(503, "subscription capture memory budget busy; retry")
				} else {
					captureCredits = append(captureCredits, credit)
					// Reserve before allocation. Cached windows retain their reservation
					// until this publisher exits; uncached bytes transfer to journal credits.
					r.snapshotBytes += n
					reserved += n
					temporary = n
					r.mu.Unlock()
					snap.data, snap.err = capture(off, n)
					r.mu.Lock()
					if len(snapshots) < 4 {
						snapshots[w] = snap
						temporary = 0
					}
				}
			}
			if r.sessions[sub.ws][sub.id] != sub {
				r.snapshotBytes -= temporary
				reserved -= temporary
				continue
			}
			stale = sub.cursor != target.cursor || sub.epoch != target.epoch || sub.runtime != target.runtime
			if sub.ws.authorization == nil || sub.ws.authorization.invalid.Load() {
				r.snapshotBytes -= temporary
				reserved -= temporary
				r.removeLocked(sub)
				sub.ws.close()
				continue
			}
			if snap.err != nil || stale {
				u.Change = client.UpdateResyncRequired
			} else {
				u.Data = snap.data
			}
		}
		// ACKs and other publications may have changed credits during capture.
		cost = len(u.Data) + 128
		if sub.cursor == math.MaxUint64 || len(sub.journal) >= maxSubscriptionJournalEvents || sub.bytes+cost > maxSubscriptionEntryBytes || r.retainedBytesLocked()+cost > maxSubscriptionJournalBytes {
			u.Change = client.UpdateResyncRequired
			u.Data = nil
			cost = 128
		}
		journalCredit, admitted := sub.ws.reserveMemory(uint64(cost))
		if !admitted {
			u.Change = client.UpdateResyncRequired
			u.Data = nil
		}
		sub.cursor++
		u.Cursor = sub.cursor
		if len(volumes) > 0 {
			sub.ws.observeConnectionVolume(volumes[0], generation)
		}
		if !r.sendLocked(sub, u) || u.Change == client.UpdateResyncRequired {
			if journalCredit != nil {
				journalCredit.Release()
			}
			r.removeLocked(sub)
		} else {
			sub.journal = append(sub.journal, subscriptionJournalEntry{cursor: sub.cursor, bytes: cost, update: u, memory: journalCredit})
			sub.bytes += cost
			r.bytes += cost
		}
		r.snapshotBytes -= temporary
		reserved -= temporary
	}
}

// Both operations are connection-local RAM controls. This classification also
// excludes their no-reply messages from durability admission bookkeeping.
func isObjectSubscriptionControl(op uint16) bool {
	return op == client.ObjectUnsubscribe || op == client.SubscriptionAck
}

func (s *Server) executeObjectSubscription(m client.Message, ws *wsSession, p principal) ([]byte, int, error) {
	if ws == nil || ws.authorization == nil || ws.authorization.bucket == nil {
		return nil, 0, fail(400, "subscriptions require a bucket WebSocket")
	}
	r := &s.objectSubscriptions
	if m.Opcode != client.ObjectSubscribe && m.Opcode != client.ObjectInvalidate && m.Opcode != client.ObjectShare {
		d := client.Decoder{B: m.Body}
		id := d.ID()
		cursor := uint64(0)
		if m.Opcode == client.SubscriptionAck {
			cursor = d.U64()
		}
		if d.Done() != nil || id == (client.ID{}) {
			return nil, 0, fail(400, "invalid subscription control")
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if m.Opcode == client.ObjectUnsubscribe {
			ws.subscriptionResync.cancel(id)
		}
		sub := r.sessions[ws][id]
		if sub == nil {
			return nil, 200, nil
		}
		if m.Opcode == client.ObjectUnsubscribe {
			r.removeLocked(sub)
			return nil, 200, nil
		}
		if sub.share && !sub.exclusive && sub.recall != nil && cursor == sub.cursor {
			r.removeLocked(sub)
			return nil, 200, nil
		}
		if cursor > sub.cursor {
			return nil, 0, fail(400, "subscription ACK is ahead of publication")
		}
		i := 0
		for i < len(sub.journal) && sub.journal[i].cursor <= cursor {
			sub.bytes -= sub.journal[i].bytes
			r.bytes -= sub.journal[i].bytes
			if sub.journal[i].memory != nil {
				sub.journal[i].memory.Release()
			}
			i++
		}
		sub.journal = append([]subscriptionJournalEntry(nil), sub.journal[i:]...)
		return nil, 200, nil
	}
	if m.Kind != client.Request {
		return nil, 0, fail(400, "SUBSCRIBE requires a request")
	}
	op, d, err := s.parseObject(m, ws, p)
	if err != nil {
		return nil, 0, err
	}
	id, ranged, off, length := d.ID(), d.Bool(), d.U64(), d.U64()
	resume := uint64(0)
	if d.Bool() {
		resume = d.U64()
	}
	share := m.Opcode == client.ObjectShare
	exclusive := share && d.Bool()
	if share && (ranged || off != 0 || length != 0 || resume != 0) {
		return nil, 0, fail(400, "SHARE requires a whole object")
	}
	if d.Done() != nil || id == (client.ID{}) || length > math.MaxUint64-off || resume == math.MaxUint64 {
		return nil, 0, fail(400, "invalid SUBSCRIBE body")
	}
	if _, err = op.bucket.authorize(p, BucketRead); err != nil {
		return nil, 0, err
	}
	ctx := bindObjectRequest(ws.objectContext(m.ID), m)
	if exclusive {
		if _, err = op.bucket.authorize(p, BucketWrite); err != nil {
			return nil, 0, err
		}
		if !s.shareExclusiveAllowed() {
			return nil, 0, fail(501, "exclusive SHARE requires a single-node cluster")
		}
	}
	if err = r.recallShares(ctx, volume.Key{Bucket: op.bucket.ID(), Object: op.object}, exclusive, false); err != nil {
		return nil, 0, err
	}
	if share {
		resume = shareGeneration()
	}
	var release func()
	defer func() {
		if release != nil {
			release()
		}
	}()
	// Selection may wait for an object-key guard or node admission. Never hold
	// a range lease across it: a handoff fences under node admission before
	// waiting for those leases. Acquire the lease only after selection has
	// released its temporary guards and pinned the native snapshot instead.

	key := volume.Key{Bucket: op.bucket.ID(), Object: op.object}
	v, h, desc, prior, err := op.bucket.openSelectedRead(withMembershipRead(ctx), p, op.object)
	var inherited *cowSnapshot
	var localPin *volume.PinnedRead
	var registrationAdmission *objectAdmission
	var inheritedProof [32]byte
	defer func() {
		if registrationAdmission != nil {
			registrationAdmission.Close()
		}
	}()
	var info volume.Info
	if errors.Is(err, volume.ErrNotFound) && len(desc.ClonePeers) > 0 {
		topology, e := s.cowTopology()
		if e != nil {
			return nil, 0, e
		}
		inheritedProof, e = topology.proof(key.Bucket)
		if e != nil {
			return nil, 0, e
		}
		inherited, err = s.cowLogicalSnapshot(ctx, key.Bucket, key.Object, false)
		if err != nil {
			return nil, 0, err
		}
		defer inherited.close()
		if inherited == nil || inherited.Info.Deleted {
			return nil, 0, volume.ErrNotFound
		}
		info = inherited.Info
	} else {
		if err != nil {
			return nil, 0, op.bucket.absenceError(op.object, prior, err)
		}
		defer h.Close()
		// Do not wait for range state while pinning native bytes: range
		// administration may hold that state while changing Volume reservations.
		// Busy state/fences require a retry after this handle has been closed.
		// Subscriptions register only at the write owner, even though the shared
		// read selector also permits ordinary GET snapshots from replicas.
		if err = s.checkObjectBinding(ctx, key.Bucket, key.Object); err != nil {
			return nil, 0, err
		}
		localPin, err = h.PinRead(key, 0, math.MaxUint64)
		if err != nil {
			return nil, 0, err
		}
		defer localPin.Close()
		h.Close()
		registrationAdmission, err = acquireObjectAdmission(ctx, op.bucket, p, op.object, volume.ID{}, false, nil)
		if err != nil {
			return nil, 0, err
		}
		if _, err = op.bucket.authorize(p, BucketRead); err != nil {
			return nil, 0, err
		}
		if s.scopes != nil {
			release, err = s.scopes.guardSnapshot(key.Bucket, key.Object)
			if err != nil {
				return nil, 0, err
			}
		}
		if !localPin.Valid() {
			return nil, 0, fail(503, "object changed before subscription registration; retry")
		}
		info = localPin.Info()
		touchConnectionVolume(ctx, v, localPin.Generation())
	}
	offset, n := uint64(0), info.Length
	if ranged {
		offset, n = off, length
	}
	if offset > info.Length {
		return nil, 0, volume.ErrRange
	}
	n = min(n, info.Length-offset)
	credit, ok := ws.reserveMemory(n + objectDownloadHeader + (64 << 10))
	if !ok {
		return nil, 0, fail(503, "subscription snapshot memory budget busy; retry")
	}
	defer credit.Release()
	if err = r.reserveSnapshot(n); err != nil {
		return nil, 0, err
	}
	defer r.releaseSnapshot(n)
	// Pin and shared object guard protect the snapshot/registration cut; an
	// idle Handle does not retain the metadata mutex. No socket output happens
	// until the registration guard has been released.
	snapshot := bytes.NewBuffer(make([]byte, 0, int(n)))
	hash := transfer.New(ws.rawTransfer.Load())
	var copied uint64
	writer := &objectBudgetWriter{dst: bucketContextWriter{ctx: ctx, w: transfer.Writer(snapshot, hash)}, remaining: maxObjectStagingBytes}
	if localPin != nil {
		var count int64
		count, err = io.CopyN(writer, io.NewSectionReader(localPin, int64(offset), int64(n)), int64(n))
		copied = uint64(count)
	} else {
		if offset > info.Length {
			return nil, 0, volume.ErrRange
		}
		n = min(n, info.Length-offset)
		count, e := io.CopyN(writer, io.NewSectionReader(inherited.Data, int64(offset), int64(n)), int64(n))
		copied, err = uint64(count), e
	}
	if err != nil {
		return nil, 0, err
	}
	sub := &objectSubscription{share: share, exclusive: exclusive, grant: resume + 1, ws: ws, id: id, key: key, ranged: ranged, invalidate: m.Opcode == client.ObjectInvalidate, offset: off, length: length, cursor: resume + 1}
	if err = ctx.Err(); err != nil {
		return nil, 0, err
	}
	initialCursor := sub.cursor
	if inherited != nil {
		// Logical publications and first materializations use the same object
		// write stripe. If no local record exists at this barrier, the captured
		// topology proof and fallback still describe the
		// namespace's contents. A later materialization preserves these same bytes;
		// a later logical write is queued after this initial subscription cursor.
		registrationAdmission, err = acquireObjectAdmission(ctx, op.bucket, p, op.object, volume.ID{}, false, nil)
		if err != nil {
			return nil, 0, err
		}
		if _, err = op.bucket.authorize(p, BucketRead); err != nil {
			return nil, 0, err
		}
		topology, e := s.cowTopology()
		if e != nil {
			return nil, 0, e
		}
		proof, e := topology.proof(key.Bucket)
		if e != nil {
			return nil, 0, e
		}
		if proof != inheritedProof {
			return nil, 0, fail(503, "clone graph changed during subscription; retry")
		}
		// Inherited data has no local read handle to serialize registration
		// against materialization. Follow the mutation order: node admission,
		// then range lease. No range lease survives a wait for node admission.
		if s.scopes != nil {
			release, err = s.scopes.guardSnapshot(key.Bucket, key.Object)
		}
		if err == nil {
			err = s.checkObjectBinding(ctx, key.Bucket, key.Object)
		}
		if err == nil {
			membership := op.bucket.membershipProof(op.bucket.storageDescription(), key, volume.ID{})
			membership.bind(registrationAdmission)
			_, _, found, e := op.bucket.selectVolumeProofTry(op.bucket.storageDescription(), key, volume.ID{}, false, membership)
			if e != nil && !errors.Is(e, volume.ErrNotFound) {
				err = e
			} else if found {
				err = fail(503, "clone object materialized during subscription; retry snapshot")
			}
		}
		if err == nil {
			if patch, known := s.routingPatch(key.Bucket, key.Object); known {
				sub.epoch = patch.Entries[0].OwnerEpoch
				sub.runtime = patch.Entries[0].Runtime
			}
			err = r.add(sub)
		}
		if release != nil {
			release()
			release = nil
		}

		if err != nil {
			return nil, 0, err
		}
	} else {
		if patch, known := s.routingPatch(key.Bucket, key.Object); known {
			sub.epoch = patch.Entries[0].OwnerEpoch
			sub.runtime = patch.Entries[0].Runtime
		}
		if err = r.add(sub); err != nil {
			return nil, 0, err
		}
		h.Close()
	}
	if registrationAdmission != nil {
		registrationAdmission.Close()
		registrationAdmission = nil
	}
	// Only local snapshot I/O is inside the storage barrier, never network.
	if release != nil {
		release()
		release = nil
	}
	e := client.Encoder{}
	e.ID(id)
	e.U64(initialCursor)
	runtime := client.ID{}
	if desc.Policy.StorageStrategy == "ram" {
		runtime = sub.runtime
		if s.controller == nil {
			runtime = s.boot
		}
	}

	encodeObjectInfo(&e, info, runtime)
	digest := transfer.Finish(hash)
	if copied <= maxSubscriptionEntryBytes {
		encodeObjectTransfer(&e, 0, copied, digest, snapshot.Bytes())
	} else {
		err = ws.sendObjectStream(m.ID, snapshot, copied, digest)
		if err == nil {
			encodeObjectTransfer(&e, ws.streamTransferMode(), copied, digest, nil)
		}
	}

	if err != nil {
		r.mu.Lock()
		r.removeLocked(sub)
		r.mu.Unlock()
		return nil, 0, err
	}
	return e.B, 200, nil
}

// Ownership changes use the explicit resnapshot contract. Descriptors never
// silently remain attached to an old owner. Clients re-route their next snapshot.
func (s *Server) resyncMovedSubscriptions(image *placementImage) {
	r := &s.objectSubscriptions
	r.mu.Lock()
	defer r.mu.Unlock()
	view := s.currentSystem.Load()
	single := view != nil && len(view.manifest.Membership.Members) == 1
	for key, subs := range r.objects {
		entry, ok := image.lookup(client.ID(key.Bucket), client.ObjectID(key.Object))
		local := false
		if ok {
			for _, loc := range entry.Locations {
				if loc.Role == 0 && loc.Node == s.control.ledger.node {
					local = true
				}
			}
		}
		for sub := range subs {
			if local && entry.OwnerEpoch == sub.epoch && entry.Runtime == sub.runtime && (!sub.exclusive || len(entry.Locations) == 1 && single) {
				continue
			}
			sub.cursor++
			r.sendLocked(sub, client.ObjectUpdate{Subscription: sub.id, Cursor: sub.cursor, Parts: 1, Change: client.UpdateResyncRequired})
			r.removeLocked(sub)
		}
	}
}

func (r *objectSubscriptionRegistry) resyncWhere(match func(volume.Key) bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, subs := range r.objects {
		if !match(key) {
			continue
		}
		for sub := range subs {
			sub.cursor++
			r.sendLocked(sub, client.ObjectUpdate{Subscription: sub.id, Cursor: sub.cursor, Parts: 1, Change: client.UpdateResyncRequired})
			r.removeLocked(sub)
		}
	}
}

// Keep existing admin-session reply behavior, but terminate subscribed sockets
// immediately. add() checks the same revoked capability before registration,
// so a concurrent snapshot cannot install a listener after this barrier.
func (s *Server) endRevokedSubscriptions(ws *wsSession) {
	r := &s.objectSubscriptions
	r.mu.Lock()
	active := len(r.sessions[ws]) != 0 || ws.subscriptionResync.count() != 0
	r.mu.Unlock()
	if active {
		ws.close()
	}
}
