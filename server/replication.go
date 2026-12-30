// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"hash/maphash"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

const (
	peerReplicaForget          uint16 = 0x1099
	peerReplicaPrepare         uint16 = 0x101c
	peerReplicaReady           uint16 = 0x101d
	peerReplicaCommit          uint16 = 0x101e
	peerReplicaCommitted       uint16 = 0x101f
	peerReplicaAbort           uint16 = 0x1020
	peerReplicaChunk           uint16 = 0x1074
	peerReplicaTopologyReady   uint16 = 0x1075
	peerReplicaTopologyCleanup uint16 = 0x1076
)

type replicaManager struct {
	server      *Server
	call        func(context.Context, client.ID, uint16, []byte) ([]byte, error)
	mu          sync.Mutex
	uploads     map[volume.ID]*replicaUpload
	resolving   map[replicaResolution]struct{}
	wake        chan struct{}
	sequence    atomic.Uint64
	reserving   atomic.Int64
	seed        maphash.Seed
	boots       sync.Map // authenticated owner ID -> replicaBoot
	changedBoot atomic.Bool
	cold        [4096]atomic.Pointer[replicaBase]
	blocked     sync.Map // follower key -> request ID, never cleared by a timeout
}
type replicaResolution struct {
	store *volume.Volume
	id    volume.ID
}
type replicaHeader struct {
	Schema         uint16
	Volume         volume.ID
	Request        volume.RequestRecord
	Binding        volume.ReplicaBinding
	Opcode         uint8
	Offset, Length uint64
	Expected       []byte
	Options        volume.Options
	Snapshot       *volume.Info `json:",omitempty"`
	// OwnerOperation retains the original receipt while Opcode=PUT replaces data.
	OwnerOperation uint8        `json:",omitempty"`
	Base           *volume.Info `json:",omitempty"`
	Deferred       bool         `json:",omitempty"`
	Inline         bool         `json:",omitempty"`
}
type replicaUpload struct {
	mu      sync.Mutex // this transfer only; manager.mu is never held across payload I/O
	closed  bool
	actor   client.ID
	raw     []byte
	header  replicaHeader
	spool   *replicaSpool
	updated atomic.Int64
}

func (u *replicaUpload) closeLocked() {
	if u.closed {
		return
	}
	u.closed = true
	u.spool.Close()
}
func (u *replicaUpload) close() { u.mu.Lock(); defer u.mu.Unlock(); u.closeLocked() }
func (r *replicaManager) upload(id volume.ID) *replicaUpload {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.uploads[id]
}
func (r *replicaManager) retireUpload(id volume.ID, u *replicaUpload) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.uploads[id] == u {
		delete(r.uploads, id)
	}
}

// Replica bodies own final private native allocations. Sparse framing is
// decoded incrementally; neither holes nor a packed second payload are stored.
type replicaSpool struct {
	payload  *volume.PayloadReservation
	snapshot *replicaSnapshotPayload
	length   uint64
	credit   *memorybudget.Credit
	position int64
}

func (s *replicaSpool) Write(b []byte) (int, error) {
	var n int
	var err error
	if s.snapshot != nil {
		n, err = s.snapshot.Write(b)
	} else if s.payload != nil {
		n, err = s.payload.WriteAt(b, s.position)
	} else {
		return 0, volume.ErrRange
	}
	s.position += int64(n)
	return n, err
}
func (s *replicaSpool) ReadAt(b []byte, off int64) (int, error) {
	if s.payload == nil {
		return 0, volume.ErrRange
	}
	return s.payload.ReadAt(b, off)
}
func (s *replicaSpool) Read(b []byte) (int, error) {
	n, err := s.ReadAt(b, s.position)
	s.position += int64(n)
	return n, err
}
func (s *replicaSpool) Seek(off int64, whence int) (int64, error) {
	next := off
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		next += s.position
	case io.SeekEnd:
		next += int64(s.length)
	default:
		return 0, volume.ErrRange
	}
	if next < 0 {
		return 0, volume.ErrRange
	}
	s.position = next
	return next, nil
}
func (s *replicaSpool) Close() {
	if s.payload != nil {
		_ = s.payload.Abort()
	}
	if s.snapshot != nil {
		_ = s.snapshot.reservation.Abort()
	}
	if s.credit != nil {
		s.credit.Release()
	}
}

func newReplicaManager(s *Server) *replicaManager {
	return &replicaManager{server: s, seed: maphash.MakeSeed(), call: func(ctx context.Context, node client.ID, op uint16, body []byte) ([]byte, error) {
		return (peerControlParticipants{runtime: s.control}).call(ctx, node, op, body)
	}, uploads: make(map[volume.ID]*replicaUpload), resolving: make(map[replicaResolution]struct{}), wake: make(chan struct{}, 1)}
}
func (r *replicaManager) signal() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// A durable per-request decision, rather than a volume scan, schedules its own
// completion. The startup pending-index pass restores this volatile worklist.
func (r *replicaManager) resolveLater(store *volume.Volume, id volume.ID) {
	r.mu.Lock()
	r.resolving[replicaResolution{store, id}] = struct{}{}
	r.mu.Unlock()
	r.signal()
}

func (s *Server) initReplicas() error {
	r := s.replicas
	if r == nil {
		r = newReplicaManager(s)
	}
	for _, v := range s.quotaVolumes() {
		h, err := v.Open(false)
		if err != nil {
			return err
		}
		// The high-water mark shares the replica transaction. Pre-index
		// volumes used a small counter, so enter a fresh sequence domain once.
		high := v.Header().ReplicaSequence
		if high == 0 {
			high = 1 << 63
		}
		if high > r.sequence.Load() {
			r.sequence.Store(high)
		}
		err = h.ScanReplicaWork(func(x volume.ReplicaRecord) error {
			entry, ok := s.replicaEntry(x.Request.Key, &x.Binding)
			if !ok || s.control == nil || len(entry.Locations) <= 1 || entry.Locations[0].Node != s.control.ledger.node || replicaSetHash(x.Request.Key.Bucket, entry) != x.Binding.SetHash {
				return nil
			}
			if x.NeedsDelivery {
				s.recordAccepted(x.Request.Key.Bucket, v, v.Header().Generation)
				r.startDelivery(v, x, entry, v.Header().Generation, deliveryHeader(x))
				return nil
			}
			if x.State == volume.ReplicaPublished || x.State == volume.ReplicaDecided || x.State == volume.ReplicaAborted {
				r.resolveLater(v, x.Request.ID)
				return nil
			}
			if x.State != volume.ReplicaPrepared {
				return nil
			}
			// The scan invokes consumers outside native metadata/handle locks.
			// Settle each bounded-page item directly instead of retaining an
			// unbounded startup array of every orphaned operation on a volume.
			writer, err := v.Open(true)
			if err != nil {
				return err
			}
			err = writer.AbortReplicaPending(x.Request.ID, x.Binding, 409)
			writer.Close()
			if err == nil {
				r.resolveLater(v, x.Request.ID)
			}
			return err
		})
		h.Close()
		if err != nil {
			return err
		}

	}
	if s.replicas == nil {
		s.replicas = r
	}
	return nil
}

// Caller holds opMu. A handoff/control activation must not strand an earlier
// durable PREPARE or COMMIT under a different owner epoch or replica-set hash.
func (s *Server) checkPendingReplicas(include func(volume.Key) bool) error {
	for _, v := range s.quotaVolumes() {
		h, err := v.Open(false)
		if err != nil {
			return err
		}
		err = h.ScanPendingReplicas(func(x volume.ReplicaRecord) error {
			if include == nil || include(x.Request.Key) {
				return fail(503, "replica transaction must finish before placement change")
			}
			return nil
		})
		h.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

// Observations use the maintained per-bucket pending aggregate. Disk traversal
// is reserved for startup reconstruction, never a quota capacity/read request.
func (s *Server) pendingReplicaGrowth(bucket volume.ID) (uint64, error) {
	return s.pendingMutationGrowth(bucket), nil
}

func replicaSetHash(bucket volume.ID, entry client.RangeEntry) [32]byte {
	e := client.Encoder{}
	e.ID(client.ID(bucket))
	e.B = append(e.B, entry.Start[:]...)
	e.U16(entry.PrefixBits)
	e.U64(entry.OwnerEpoch)
	e.U64(entry.PolicyVersion)
	e.ID(entry.Runtime)
	for _, loc := range entry.Locations {
		e.ID(loc.Node)
		e.ID(loc.Volume)
		e.U8(loc.Role)
		e.U8(loc.Class)
	}
	return sha256.Sum256(e.B)
}
func replicaOpcode(op uint16) uint8 {
	switch op {
	case cowRestoreOpcode:
		return 7
	case 0x0102:
		return 1
	case 0x0103:
		return 2
	case 0x0104:
		return 3
	case 0x0105:
		return 4
	case 0x0106:
		return 5
	case 0x0108:
		return 6
	}
	return 0
}

func (b *Bucket) prepareReplicated(ctx context.Context, v *volume.Volume, key volume.Key, entry client.RangeEntry, opcode uint16, offset, length uint64, src io.Reader, expected []byte, opts volume.Options, guard *stripelock.Guard) (volume.Result, error) {
	h, err := tryObjectHandle(v, true, opts.Accepted, guard)
	if err != nil {
		return volume.Result{}, err
	}

	defer h.Close()
	prior, known, err := h.ReplicaStatus(opts.RequestID)
	if err != nil {
		return volume.Result{}, err
	}
	binding := volume.ReplicaBinding{Epoch: entry.OwnerEpoch, SetHash: replicaSetHash(key.Bucket, entry)}
	if known {
		binding.Sequence = prior.Binding.Sequence
	} else {
		binding.Sequence = b.server.replicas.sequence.Add(1)
	}
	var result volume.Result
	if opcode == cowRestoreOpcode {
		restore := ctx.Value(cowRestoreKey{}).(cowRestore)
		result, err = h.PrepareRestore(key, restore.info, cowExtentSource(src), opts, binding)
	} else {
		result, err = h.PrepareMutation(replicaOpcode(opcode), key, offset, length, src, expected, opts, binding)
	}
	if err != nil && known && prior.State == volume.ReplicaAborted && prior.AbortStatus >= 400 && errors.Is(err, volume.ErrPrecondition) {
		return result, fail(int(prior.AbortStatus), "replica write was aborted before commit")
	}
	var quotaFull *physicalQuotaFull
	if errors.As(err, &quotaFull) && quotaFull.Waiting {
		return result, fail(503, "waiting for physical replica growth credits")
	}
	// Keep typed admission errors intact for the caller's pre-publication
	// retry. An unresolved replica conflict already maps to 503 at the wire.
	return result, err
}

func (r *replicaManager) validate(header replicaHeader, actor client.ID) (*volume.Volume, error) {
	s := r.server
	if s.forceFrozen() {
		return nil, fail(503, "replica mutations are frozen for explicit exclusion")
	}
	entry, ok := s.replicaEntry(header.Request.Key, &header.Binding)
	// A newer binding can arrive while the committed diff is still in
	// flight. A permanent rejection here would abort an otherwise valid PUT.
	if ok && header.Binding.Epoch > entry.OwnerEpoch {
		return nil, fail(503, "replica placement update pending")
	}
	if !ok || len(entry.Locations) < 2 || entry.State == 4 || entry.State == 5 || entry.Locations[0].Node != actor || header.Binding.Epoch != entry.OwnerEpoch || header.Binding.SetHash != replicaSetHash(header.Request.Key.Bucket, entry) {
		return nil, fail(409, "replica authority changed")
	}
	local := false
	for _, loc := range entry.Locations {
		if loc.Role == 1 && loc.Node == s.control.ledger.node && loc.Volume == client.ID(header.Volume) {
			local = true
		}
	}
	if !local {
		return nil, fail(403, "node is outside required replica set")
	}
	s.mu.RLock()
	m := s.volumes[header.Volume.String()]
	s.mu.RUnlock()
	if m == nil {
		return nil, fail(503, "required replica volume unavailable")
	}
	if entry.Runtime != (client.ID{}) {
		return nil, fail(503, "RAM replica boot proof is not active")
	}
	return m.store, nil
}

func (s *Server) replicaPeerMessage(m client.Message, actor, boot client.ID) ([]byte, error) {
	for {
		body, err := s.replicaAuthorityAttempt(m, actor, boot)
		var wait *authorityWait
		if !errors.As(err, &wait) {
			return body, err
		}
		if err = wait.wait(s.ctx); err != nil {
			return nil, err
		}
	}
}
func (s *Server) replicaAuthorityAttempt(m client.Message, actor, boot client.ID) (reply []byte, err error) {
	if m.Kind != client.Request {
		return nil, fail(400, "replica transition requires a request")
	}
	if m.Opcode == peerReadCopy {
		return s.validateReadCopy(m.Body, actor)
	}
	if m.Opcode == peerReplicaSync {
		return nil, s.checkpointReplica(m.Body, actor)
	}
	if m.Opcode == peerReplicaTopologyReady || m.Opcode == peerReplicaTopologyCleanup {
		return nil, client.ErrProtocol
	}
	if s.replicas == nil {
		return nil, fail(503, "replication unavailable")
	}
	r := s.replicas
	d := client.Decoder{B: m.Body}
	wireHeader := d.Blob()
	if d.Err != nil {
		return nil, client.ErrProtocol
	}
	// JSON's decoded byte predicates need ownership in addition to the parser's
	// raw frame. Reserve BEFORE Unmarshal allocates those copies. A live upload
	// separately retains its own descriptor/predicate credit after this call.
	pool := s.memoryBudgetPool()
	_, limit := pool.Usage()
	decodeCredit, ok := pool.TryReserveFloor(nil, 2*uint64(len(wireHeader))+2048, min(limit/8, 1<<20))
	if !ok {
		return nil, fail(503, "replica header memory budget busy; retry")
	}
	defer decodeCredit.Release()
	var header replicaHeader
	if err := decodeReplicaHeader(wireHeader, &header); err != nil {
		return nil, client.ErrProtocol
	}
	changed := r.changedOwner(actor, s.recheckFollowers[header.Request.Key.Bucket])
	if changed != (client.ID{}) && changed != boot {
		return nil, errControlConflict
	}
	if header.Schema != 1 || header.Inline && m.Opcode != peerReplicaPrepare {
		return nil, client.ErrProtocol
	}
	if header.Options.RequestID != header.Request.ID || header.Request.ID == (volume.ID{}) || len(header.Expected) > 1<<20 {
		return nil, client.ErrProtocol
	}
	if header.Base != nil && header.OwnerOperation == 0 {
		return nil, client.ErrProtocol
	}
	if header.OwnerOperation != 0 {
		if (header.OwnerOperation != 3 && header.OwnerOperation != 6 && header.OwnerOperation != 2 && !(header.OwnerOperation == 4 && header.Snapshot != nil)) || header.Request.Result.Info.Deleted ||
			len(header.Expected) != 0 || header.Options.Compare != nil || header.Options.ExpectedLength != nil ||
			header.Options.CreateOnly || header.Options.WholeObject {
			return nil, client.ErrProtocol
		}
		if base := header.Base; base != nil {
			if header.Opcode != 2 || header.Snapshot != nil || header.Offset != header.Request.Result.Offset ||
				base.Deleted || base.Generation == 0 || header.Options.Generation != header.Request.Result.Info.Generation {
				return nil, client.ErrProtocol
			}
		} else if !header.Deferred && (header.Opcode != 1 || header.Snapshot == nil || *header.Snapshot != header.Request.Result.Info || header.Offset != 0) {
			return nil, client.ErrProtocol
		}
	}
	// Local work for a foreground replicated query; no peer wait occurs here.
	s.ioPriority.users.Add(1)
	defer s.ioPriority.users.Add(-1)
	v, err := r.validate(header, actor)
	if err != nil {
		return nil, err
	}
	if header.Deferred {
		if header.Inline || header.Snapshot != nil || !header.Options.Accepted || header.Request.Result.Info.Deleted || header.Length == 0 {
			return nil, client.ErrProtocol
		}
		if header.Base == nil && (header.Opcode != 1 || header.Offset != 0 || header.Request.Result.Offset != 0 || header.Length != header.Request.Result.Info.Length) {
			return nil, client.ErrProtocol
		}
	}
	if m.Opcode == peerReplicaPrepare && (header.Base != nil || header.Opcode == 2 || header.Opcode == 4) && !r.validBase(header.Request.Key, header.Binding.Epoch, changed) {
		return []byte{2}, nil
	}
	var inline []byte
	if m.Opcode == peerReplicaPrepare {
		if header.Inline {
			inline = d.Blob()
			if header.Snapshot != nil || (header.Opcode != 1 && header.Opcode != 2) || uint64(len(inline)) != header.Length || header.Length > replicaInlineLimit {
				return nil, client.ErrProtocol
			}
		}
		if d.Done() != nil {
			return nil, client.ErrProtocol
		}
		if !header.Inline {
			return r.beginUpload(v, actor, header, wireHeader)
		}
		m.Opcode = peerReplicaReady
	}
	// The last buffered chunk owns this same upload through publication.
	// Retain the transfer-local lock so a retry cannot swap the spool between
	// validation, the final write and sealing.
	var readyUpload *replicaUpload
	if m.Opcode == peerReplicaChunk || m.Opcode == peerReplicaReady && !header.Inline {
		readyUpload = r.upload(header.Request.ID)
		if readyUpload == nil {
			return nil, volume.ErrPrecondition
		}
		readyUpload.mu.Lock()
		defer readyUpload.mu.Unlock()
		if readyUpload.closed || readyUpload.actor != actor || !bytes.Equal(readyUpload.raw, wireHeader) {
			return nil, volume.ErrPrecondition
		}
	}
	if m.Opcode == peerReplicaChunk {
		if header.Opcode == 4 || header.Opcode == 5 {
			return nil, client.ErrProtocol
		}
		offset, data := d.U64(), d.Blob()
		if d.Done() != nil || len(data) > replicaInlineLimit || offset != uint64(readyUpload.spool.position) ||
			offset > header.Length || uint64(len(data)) > header.Length-offset {
			return nil, client.ErrProtocol
		}
		_, err = readyUpload.spool.Write(data)
		readyUpload.updated.Store(time.Now().UnixNano())
		if err != nil || !header.Deferred || uint64(readyUpload.spool.position) != header.Length {
			return nil, err
		}
		m.Opcode = peerReplicaReady
	}
	if d.Done() != nil {
		return nil, client.ErrProtocol
	}
	localOptions := header.Options
	if readyUpload != nil {
		defer func() { r.retireUpload(header.Request.ID, readyUpload); readyUpload.closeLocked() }()
		position, e := readyUpload.spool.Seek(0, io.SeekCurrent)
		if e != nil {
			return nil, e
		}
		payload := header.Opcode != 4 && header.Opcode != 5
		if payload && uint64(position) != header.Length {
			return nil, io.ErrUnexpectedEOF
		}
		if readyUpload.spool.snapshot != nil {
			if e = readyUpload.spool.snapshot.Seal(); e != nil {
				return nil, e
			}
			localOptions = localOptions.WithImportReservation(readyUpload.spool.snapshot.reservation)
		}
		if _, e = readyUpload.spool.Seek(0, io.SeekStart); e != nil {
			return nil, e
		}
		if readyUpload.spool.payload != nil {
			// Seal before entering the
			// node-wide administration cut or the upload registry mutex.
			if e = readyUpload.spool.payload.Seal(); e != nil {
				return nil, e
			}
			localOptions = localOptions.WithPayloadReservation(readyUpload.spool.payload)
		}
	}
	var retry objectAdmissionRetry
	for {
		body, err := s.publishReplicaLocal(m, header, actor, changed, v, readyUpload, inline, localOptions, &retry)
		if retry.include(err) {
			continue
		}
		var metadata *metadataAdmissionWait
		if errors.As(err, &metadata) {
			wait, e := s.waitUserMetadata(s.ctx, metadata.volume, header.Request.Key.Bucket)
			if e != nil {
				return nil, e
			}
			wait.Close()
			continue
		}
		var quota *quotaProtectionWait
		if errors.As(err, &quota) {
			if e := s.waitQuotaProtection(s.ctx, quota.volume); e != nil {
				return nil, e
			}
			continue
		}
		var authority *authorityWait
		if errors.As(err, &authority) {
			if e := authority.wait(s.ctx); e != nil {
				return nil, e
			}
			continue
		}
		if err == nil && (m.Opcode == peerReplicaCommit || m.Opcode == peerReplicaAbort || m.Opcode == peerReplicaReady && header.Deferred) {
			r.blocked.CompareAndDelete(header.Request.Key, header.Request.ID)
		}
		if header.Inline && errors.Is(err, errReplicaBase) {
			return []byte{2}, nil
		}
		if header.Inline && err == nil {
			return []byte{1}, nil
		}
		return body, err
	}
}

// A follower's local phase uses the same complete mask as ordinary writes.
// Upload sealing precedes this phase; all waits unwind native handles and the
// complete admission mask while retaining only immutable private input.
func (s *Server) publishReplicaLocal(m client.Message, header replicaHeader, actor, changed client.ID, v *volume.Volume, readyUpload *replicaUpload, inline []byte, localOptions volume.Options, retry *objectAdmissionRetry) (reply []byte, err error) {
	r := s.replicas

	b, e := s.Bucket(header.Request.Key.Bucket)
	if e != nil {
		return nil, e
	}
	admission, e := acquireObjectAdmission(s.ctx, b, principal{cowInternal: true, User: account{ID: actor.String()}}, header.Request.Key.Object, header.Request.ID, true, retry)
	if e != nil {
		return nil, e
	}
	defer admission.Close()
	current, e := r.validate(header, actor)
	if e != nil {
		return nil, e
	}
	if current != v {
		return nil, fail(503, "replica volume changed; retry")
	}
	if err = s.refreshQuotaProtectionForegroundLocked(v); err != nil {
		return nil, err
	}
	if err = s.checkObjectAuthorityReady(header.Request.Key); err != nil {
		return nil, err
	}
	var quotaTicket *mutationQuotaTicket
	if m.Opcode == peerReplicaReady || m.Opcode == peerReplicaCommit {
		quotaTicket, err = s.reservePhysicalQuotaTicket(v.Identity().VolumeID)
		if err != nil {
			return nil, err
		}
		localOptions.AdmissionTag = quotaTicket.tag
		defer func() { s.finishPhysicalQuotaTicket(quotaTicket, err) }()
	}
	h, err := tryObjectHandle(v, true, localOptions.Accepted || m.Opcode == peerReplicaForget, admission.guard)
	if err != nil {
		return nil, err
	}
	defer h.Close()
	switch m.Opcode {
	case peerReplicaForget:
		// Publication on every required copy has already completed. APPEND's
		// replay identity is deliberately never released through this path.
		if header.Opcode == 3 {
			return nil, ErrBucketForbidden
		}
		return nil, forgetPublished(h, header)
	case peerReplicaReady:
		u := readyUpload
		if prior, ok, e := h.ReplicaStatus(header.Request.ID); e != nil {
			return nil, e
		} else if ok {
			if prior.Binding != header.Binding || prior.Request != header.Request {
				return nil, volume.ErrRequestID
			}
			if prior.State == volume.ReplicaAborted {
				return nil, volume.ErrPrecondition
			}
			if header.Deferred {
				return nil, volume.ErrBusy
			}
			return nil, nil
		}
		info, e := h.RecordInfo(header.Request.Key)
		if e != nil && !errors.Is(e, volume.ErrNotFound) {
			return nil, e
		}
		var payload io.Reader
		if header.Inline {
			payload = bytes.NewBuffer(inline)
		} else {
			payload = u.spool
		}
		if header.Base != nil {
			if e != nil || info != *header.Base {
				if header.Inline {
					return nil, errReplicaBase
				}
				return nil, fail(503, "replica base changed")
			}
			_, err = h.PrepareReplicaRange(header.Request, header.OwnerOperation, header.Length, payload, localOptions, header.Binding)
		} else if (header.Inline || header.Deferred) && header.Opcode == 1 && header.Offset == 0 && header.Request.Result.Offset == 0 && header.Length == header.Request.Result.Info.Length {
			operation := header.Opcode
			if header.OwnerOperation != 0 {
				operation = header.OwnerOperation
			}
			_, err = h.PrepareReplicaReplacement(header.Request, operation, payload, localOptions, header.Binding)
		} else if header.OwnerOperation != 0 {
			_, err = h.PrepareReplicaPut(header.Request, header.OwnerOperation, u.spool.snapshot.reservation.Source(), localOptions, header.Binding)
		} else if header.Opcode == 7 {
			if header.Snapshot == nil {
				return nil, client.ErrProtocol
			}
			_, err = h.PrepareRestore(header.Request.Key, *header.Snapshot, u.spool.snapshot.reservation.Source(), localOptions, header.Binding)
		} else {
			_, err = h.PrepareMutation(header.Opcode, header.Request.Key, header.Offset, header.Length, payload, header.Expected, localOptions, header.Binding)
		}
		if err != nil {
			var quotaFull *physicalQuotaFull
			if errors.As(err, &quotaFull) && quotaFull.Waiting {
				return nil, fail(503, "waiting for physical replica growth credits")
			}
			return nil, err
		}
		if !header.Deferred {
			record, ok, err := h.ReplicaStatus(header.Request.ID)
			if err != nil {
				return nil, err
			}
			if !ok || record.Request != header.Request {
				_ = h.AbortReplica(header.Request.ID, header.Binding)
				return nil, volume.ErrPrecondition
			}
			return nil, nil
		}
		// Owner publication already decided this transfer. Keep the same
		// guard, handle and quota ticket, but drop the consumed reservation.
		localOptions = header.Options
		localOptions.AdmissionTag = quotaTicket.tag
		fallthrough
	case peerReplicaCommit:
		record, ok, e := h.ReplicaStatus(header.Request.ID)
		if e != nil {
			return nil, e
		}
		if !ok || record.Request != header.Request {
			return nil, volume.ErrPrecondition
		}
		if record.State == volume.ReplicaPublished {
			if record.Binding != header.Binding {
				return nil, volume.ErrPrecondition
			}
			return s.replicaMark(header.Request.Key.Bucket, v, h, localOptions.Accepted)
		}
		s.noteBucketUsagePublication(header.Request.Key.Bucket)
		result, err := h.ApplyReplicaCommit(header.Request.ID, header.Binding, localOptions)
		if err == nil && s.objectSubscriptions.watched(header.Request.Key) {
			if !record.IsSnapshot() {
				s.objectSubscriptions.publish(header.Request.Key, result.Info, h, v)
			}
		}
		if err != nil {
			return nil, err
		}
		r.rememberBase(header.Request.Key, header.Binding.Epoch, changed)
		return s.replicaMark(header.Request.Key.Bucket, v, h, localOptions.Accepted)
	case peerReplicaCommitted:
		record, ok, err := h.ReplicaStatus(header.Request.ID)
		if err != nil {
			return nil, err
		}
		if !ok || record.Binding != header.Binding || record.Request != header.Request {
			return nil, volume.ErrPrecondition
		}
		return []byte{byte(record.State)}, nil
	case peerReplicaAbort:
		return nil, h.AbortReplica(header.Request.ID, header.Binding)
	}
	return nil, client.ErrProtocol
}

// A different follower can request a full image after this peer has
// reserved its stream. Only the same authenticated mutation can replace it.
func imageReplacesDelta(old, next replicaHeader) bool {
	return next.Snapshot != nil && (old.OwnerOperation == next.OwnerOperation || old.Opcode == next.OwnerOperation) &&
		old.Request == next.Request && old.Binding == next.Binding && old.Volume == next.Volume
}

func (r *replicaManager) beginUpload(v *volume.Volume, actor client.ID, header replicaHeader, wireHeader []byte) ([]byte, error) {
	s := r.server
	h, err := v.Open(false)
	if err != nil {
		return nil, err
	}
	prior, ok, err := h.ReplicaStatus(header.Request.ID)
	if err == nil && !ok && header.Base != nil {
		info, lookupErr := h.RecordInfo(header.Request.Key)
		if errors.Is(lookupErr, volume.ErrNotFound) || lookupErr == nil && info != *header.Base {
			h.Close()
			return []byte{2}, nil
		}
		err = lookupErr
	}
	h.Close()
	if err != nil {
		return nil, err
	}
	if ok {
		if prior.Binding != header.Binding || prior.Request != header.Request {
			return nil, volume.ErrRequestID
		}
		if prior.State == volume.ReplicaAborted {
			return nil, volume.ErrPrecondition
		}
		if header.Deferred && prior.State != volume.ReplicaPublished {
			r.blocked.Store(header.Request.Key, header.Request.ID)
		}
		return []byte{1}, nil
	}
	r.mu.Lock()
	old := r.uploads[header.Request.ID]
	if old != nil && (old.actor != actor || !bytes.Equal(old.raw, wireHeader) && !imageReplacesDelta(old.header, header)) {
		r.mu.Unlock()
		return nil, volume.ErrRequestID
	}
	if old != nil {
		delete(r.uploads, header.Request.ID)
	}
	r.mu.Unlock()
	if old != nil {
		old.close()
	}
	spool, err := s.newReplicaPayload(v, header, len(wireHeader))
	if err != nil {
		return nil, err
	}
	u := &replicaUpload{actor: actor, header: header, spool: spool, raw: bytes.Clone(wireHeader)}
	u.updated.Store(time.Now().UnixNano())
	r.mu.Lock()
	if r.uploads == nil {
		r.uploads = make(map[volume.ID]*replicaUpload)
	}
	if r.uploads[header.Request.ID] != nil || s.ctx.Err() != nil {
		r.mu.Unlock()
		u.close()
		return nil, fail(503, "replica upload changed during admission; retry")
	}
	if header.Deferred {
		r.blocked.Store(header.Request.Key, header.Request.ID)
	}
	r.uploads[header.Request.ID] = u
	r.mu.Unlock()
	r.signal()
	return []byte{0}, nil
}

func replicaWire(h replicaHeader, compact bool) client.Encoder {
	wire := encodeReplicaHeader(h, compact)
	e := client.Encoder{}
	e.Blob(wire)
	return e
}

// Each follower sees a single prepare or a streamed prepare, then the owner's
// decision. Peers have distinct stores and use the same immutable binding.
// A phase joins every RPC before advancing or returning an error. In
// particular, no local success can race a follower still serving old bytes.
func replicaPhase(locations []client.Location, send func(int, client.Location) error) error {
	locations = requiredLocations(locations)
	if len(locations) == 2 && locations[0].Role == 0 && locations[1].Role == 1 {
		return send(1, locations[1])
	}
	var wg sync.WaitGroup
	failures := make([]error, len(locations))
	for i, loc := range locations {
		if loc.Role != 1 {
			continue
		}
		wg.Add(1)
		go func() { defer wg.Done(); failures[i] = send(i, loc) }()
	}
	wg.Wait()
	for _, err := range failures {
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *replicaManager) preparePeers(ctx context.Context, entry client.RangeEntry, header replicaHeader, src io.ReadSeeker) error {
	return r.sendPrepare(ctx, entry, header, src, false)
}
func (r *replicaManager) sendPrepare(ctx context.Context, entry client.RangeEntry, header replicaHeader, src io.ReadSeeker, reserved bool) error {
	entry.Locations = requiredLocations(entry.Locations)
	if header.Deferred {
		return r.sendDeferred(ctx, entry, header, src, reserved)
	}
	if header.Snapshot == nil && header.Length <= replicaInlineLimit && (header.Opcode == 1 || header.Opcode == 2) && r.supportsDeltas(entry) {
		return r.inlinePeers(ctx, entry, header, src)
	}
	// Read the shared stream once. Limit total in-flight payload across followers.
	followers := uint64(max(1, len(entry.Locations)-1))
	var chunkSize uint64
	if src != nil && header.Opcode != 4 && header.Opcode != 5 {
		chunkSize = min(header.Length, (1<<20)/followers)
	}
	credit, ok := r.server.reserveOperationMemory(ctx, (1+2*followers)*chunkSize+followers*(16<<10))
	if !ok {
		return client.ErrWouldBlock
	}
	defer credit.Release()
	pending := make([]bool, len(entry.Locations))
	var buf []byte
	var offset uint64
	phase := func(op uint16) error {
		return replicaPhase(entry.Locations, func(i int, loc client.Location) error {
			if op != peerReplicaPrepare && !pending[i] {
				return nil
			}
			h := header
			h.Volume = volume.ID(loc.Volume)
			e := replicaWire(h, false)
			if op == peerReplicaChunk {
				e.U64(offset)
				e.Blob(buf)
			}
			body, err := r.call(ctx, loc.Node, op, e.B)
			if err == nil && op == peerReplicaPrepare {
				if len(body) == 1 && body[0] == 2 {
					return errReplicaBase
				}
				if len(body) != 1 || body[0] > 1 {
					return client.ErrProtocol
				}
				pending[i] = body[0] == 0
			}
			return err
		})
	}
	if err := phase(peerReplicaPrepare); err != nil {
		return err
	}
	if chunkSize > 0 && slices.Contains(pending, true) {
		if _, err := src.Seek(0, io.SeekStart); err != nil {
			return err
		}
		buf = make([]byte, chunkSize)
		for offset < header.Length {
			buf = buf[:min(chunkSize, header.Length-offset)]
			if _, err := io.ReadFull(src, buf); err != nil {
				return err
			}
			if err := phase(peerReplicaChunk); err != nil {
				return err
			}
			offset += uint64(len(buf))
		}
	}
	return phase(peerReplicaReady)
}
func (r *replicaManager) commitPeers(ctx context.Context, entry client.RangeEntry, header replicaHeader) error {
	return r.decisionPeers(ctx, entry, header, peerReplicaCommit)
}
func (r *replicaManager) decisionPeers(ctx context.Context, entry client.RangeEntry, header replicaHeader, opcode uint16) error {
	compact := r.supports(entry, client.CapabilityReplicaBinary)
	return replicaPhase(entry.Locations, func(_ int, loc client.Location) error {
		h := header
		h.Volume = volume.ID(loc.Volume)
		raw, err := r.call(ctx, loc.Node, opcode, replicaWire(h, compact).B)
		if err == nil && opcode == peerReplicaCommit && h.Options.Accepted {
			return r.server.noteReplica(ctx, h.Request.Key.Bucket, loc, raw)
		}
		return err
	})
}

func (r *replicaManager) abortPrepared(ctx context.Context, v *volume.Volume, entry client.RangeEntry, record volume.ReplicaRecord, status uint16) error {
	s := r.server
	err := r.withLocalAdmission(ctx, v, record, func(h *volume.Handle) error {
		return h.AbortReplicaPending(record.Request.ID, record.Binding, status)
	})
	if err != nil {
		return err
	}
	header := replicaHeader{Request: record.Request, Binding: record.Binding, Options: volume.Options{RequestID: record.Request.ID}}
	if err = r.decisionPeers(ctx, entry, header, peerReplicaAbort); err != nil {
		r.resolveLater(v, record.Request.ID)
		return fail(503, "abort is waiting for required replicas: "+err.Error())
	}
	err = r.withLocalAdmission(ctx, v, record, func(h *volume.Handle) error {
		return h.FinishReplicaAbort(record.Request.ID, record.Binding)
	})
	if err != nil {
		r.resolveLater(v, record.Request.ID)
		return err
	}
	s.finishPendingMutationQuota(record.Request.ID, record.Request.Key, volume.Info{}, volume.ErrPrecondition)

	return fail(int(status), "replica preparation rejected; write was aborted before commit")
}

// resolveOne looks up exactly the scheduled request. A completed foreground
// write may have removed its pending key before this delayed retry begins.
func (r *replicaManager) resolveOne(key replicaResolution) bool {
	s := r.server
	h, err := key.store.Open(false)
	if err != nil {
		return false
	}
	record, known, err := h.ReplicaStatus(key.id)
	if err == nil && known && record.State == volume.ReplicaPublished {
		_, pending, e := h.PendingReplicaStatus(key.id)
		if e != nil || pending {
			h.Close()
			return false
		}
	}
	h.Close()
	if err != nil {
		return false
	}
	if !known || record.State == volume.ReplicaPrepared || record.State == volume.ReplicaPublished && record.IsAppend() {
		return true
	}
	entry, ok := s.replicaEntry(record.Request.Key, &record.Binding)
	if !ok || len(entry.Locations) < 2 || entry.Locations[0].Node != s.control.ledger.node || replicaSetHash(record.Request.Key.Bucket, entry) != record.Binding.SetHash {
		// Once a new placement owns the object the old set must never issue
		// FORGET against it. Unfinished decisions still need resolution.
		return ok && record.State == volume.ReplicaPublished
	}
	ctx, cancel := context.WithTimeout(s.ctx, 2*time.Second)
	header := replicaHeader{Request: record.Request, Binding: record.Binding, Options: volume.Options{RequestID: record.Request.ID}}
	// Retain the owner's replay result until every follower has acknowledged
	// FORGET. A dropped reply leaves only idempotent cleanup to retry.
	if record.State == volume.ReplicaPublished {
		defer cancel()
		if r.decisionPeers(ctx, entry, header, peerReplicaForget) != nil {
			return false
		}
		return r.withLocalAdmission(ctx, key.store, record, func(h *volume.Handle) error { return forgetPublished(h, header) }) == nil
	}
	if record.State == volume.ReplicaAborted {
		err = r.decisionPeers(ctx, entry, header, peerReplicaAbort)
	} else {
		err = r.commitPeers(ctx, entry, header)
	}
	cancel()
	if err != nil {
		return false
	}
	return r.finishDecidedLocally(s.ctx, key.store, record) == nil && (record.State == volume.ReplicaAborted || record.IsAppend())
}

// Upload expiry and durable per-write completion are event driven. No idle
// timer enumerates a volume or its pending-replica index.
func (r *replicaManager) start() {
	s := r.server
	s.workers.Add(1)
	go func() {
		defer s.workers.Done()
		defer func() {
			r.mu.Lock()
			uploads := r.uploads
			r.uploads = nil
			r.mu.Unlock()
			for _, u := range uploads {
				u.close()
			}
		}()
		for {
			r.mu.Lock()
			active := len(r.uploads) != 0 || len(r.resolving) != 0
			r.mu.Unlock()
			if !active {
				select {
				case <-s.ctx.Done():
					return
				case <-r.wake:
					continue
				}
			}
			select {
			case <-s.ctx.Done():
				return
			case <-time.After(time.Second):
			}
			r.mu.Lock()
			var expired []*replicaUpload
			for id, u := range r.uploads {
				if time.Since(time.Unix(0, u.updated.Load())) > time.Minute {
					expired = append(expired, u)
					delete(r.uploads, id)
				}
			}
			var due []replicaResolution
			for key := range r.resolving {
				due = append(due, key)
			}
			r.mu.Unlock()
			for _, u := range expired {
				u.close()
			}
			for _, key := range due {
				if s.ctx.Err() != nil || s.forceFrozen() {
					break
				}
				if r.resolveOne(key) {
					r.mu.Lock()
					delete(r.resolving, key)
					r.mu.Unlock()
				}
			}
		}
	}()
}

func forgetPublished(h *volume.Handle, header replicaHeader) error {
	record, ok, e := h.ReplicaStatus(header.Request.ID)
	if e != nil {
		return e
	}
	if !ok {
		return nil
	}
	if record.IsAppend() {
		return ErrBucketForbidden
	}
	if record.State != volume.ReplicaPublished || record.Binding != header.Binding || record.Request != header.Request {
		return volume.ErrPrecondition
	}
	_, e = h.ForgetRequestsAccepted([]volume.ID{header.Request.ID})
	return e
}

// Older peers retain the streaming transfer. The inline limit only selects
// framing; it never splits an operation or changes its acknowledgement.
const replicaInlineLimit = 1 << 20

var errReplicaBase = errors.New("replica needs owner image")

func (r *replicaManager) supportsDeltas(entry client.RangeEntry) bool {
	return r.supports(entry, client.CapabilityReplicaDelta)
}
func (r *replicaManager) supports(entry client.RangeEntry, cap uint64) bool {
	s := r.server
	s.peerStatsMu.RLock()
	defer s.peerStatsMu.RUnlock()
	for _, loc := range requiredLocations(entry.Locations) {
		if loc.Role != 1 {
			continue
		}
		o := s.peerStats[loc.Node]
		if o == nil || !o.online || o.connection == nil || o.connection.Capabilities&cap != cap {
			return false
		}
	}
	return true
}

// Prepare the complete mutation in one peer call. Followers can still reject
// admission before the owner makes the publication decision.
func (r *replicaManager) inlinePeers(ctx context.Context, entry client.RangeEntry, header replicaHeader, src io.ReadSeeker) error {
	credit, ok := r.server.reserveOperationMemory(ctx, uint64(len(entry.Locations)-1)*(header.Length+16<<10)+header.Length)
	if !ok {
		return client.ErrWouldBlock
	}
	defer credit.Release()
	if _, err := src.Seek(0, io.SeekStart); err != nil {
		return err
	}
	// The multi-follower case shares an immutable read, never a seek cursor.
	var shared []byte
	if len(entry.Locations) > 2 {
		shared = make([]byte, header.Length)
		if _, err := io.ReadFull(src, shared); err != nil {
			return err
		}
	}
	header.Inline = true
	compact := r.supports(entry, client.CapabilityReplicaBinary)
	return replicaPhase(entry.Locations, func(_ int, loc client.Location) error {
		h := header
		h.Volume = volume.ID(loc.Volume)
		raw := encodeReplicaHeader(h, compact)
		e := client.Encoder{B: make([]byte, 20, 40+len(raw)+int(h.Length))}
		e.Blob(raw)
		e.V(h.Length)
		n := len(e.B)
		e.B = e.B[:n+int(h.Length)]
		if shared != nil {
			copy(e.B[n:], shared)
		} else if _, err := io.ReadFull(src, e.B[n:]); err != nil {
			return err
		}
		reply, err := r.call(&replicaFrame{ctx, e.B}, loc.Node, peerReplicaPrepare, e.B[20:])
		if err != nil {
			return err
		}
		if len(reply) == 1 && reply[0] == 2 {
			return errReplicaBase
		}
		if len(reply) != 1 || reply[0] != 1 {
			return client.ErrProtocol
		}
		return nil
	})
}

func (r *replicaManager) prepareImage(ctx context.Context, entry client.RangeEntry, h *replicaHeader, pin *volume.PinnedRead) error {
	metadata, ok := r.server.reserveOperationMemory(ctx, pin.ExtentCount()*128+1024)
	if !ok {
		return client.ErrWouldBlock
	}
	defer metadata.Release()
	stream, err := newCowStream(&cowSnapshot{Info: pin.Info(), Extents: pin.Extents(), Data: pin})
	if err != nil {
		return err
	}
	h.Base = nil
	h.Opcode, h.Offset, h.Length = 1, 0, uint64(stream.length)
	info := h.Request.Result.Info
	h.Snapshot = &info
	return r.preparePeers(ctx, entry, *h, stream)
}
