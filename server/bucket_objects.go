// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Bucket object operations own authorization, lifecycle and admission.
// The transport only decodes/encodes. Committed ranges select the authoritative
// node and optional pinned volume; local records/tombstones/receipts resolve
// unrestricted local placement. Required replicas use the staged ALL path;
// transport failures never elect a replacement writer.
func (b *Bucket) authorize(p principal, permission BucketPermissions) (BucketDescription, error) {
	if p.cowInternal {
		d := b.storageDescription()
		if d.DeletionComplete {
			return d, ErrBucketNotFound
		}
		return d, nil
	}
	d := b.storageDescription()
	if p.connection != nil {
		auth := p.connection
		required := permission
		if auth.frontendPermission != 0 {
			required = auth.frontendPermission
		} else if p.frontendPermission != 0 {
			// Only server-created principals may grant this private operation.
			// Keep the original socket identity for maintenance and revocation.
			required = p.frontendPermission
		}
		if auth.invalid.Load() || auth.bucket != b || auth.permissions&required == 0 {
			return d, ErrBucketForbidden
		}
		if d.DeletionComplete || d.State == BucketDeleting {
			return d, ErrBucketNotFound
		}
		return d, nil
	}
	if b.server == nil {
		return d, fail(503, "bucket is not attached to a server")
	}
	if d.DeletionComplete || d.State == BucketDeleting {
		return d, ErrBucketNotFound
	}
	if b.ID() == systemBucket {
		return d, ErrBucketForbidden
	}
	if p.frontendPermission != 0 {
		permission = p.frontendPermission
	}
	user, err := b.server.findAccount(p.User.Name)
	if err != nil || user.ID != p.User.ID || user.Disabled || (user.Role != "ADMIN" && user.Role != "USER") || !sameAccountCredential(user, p.User) {
		return d, ErrBucketForbidden
	}
	id, err := bucketID(user.ID)
	if err != nil {
		return d, ErrBucketForbidden
	}
	info, err := b.Info(id, user.Role == "ADMIN")
	if err != nil {
		return d, err
	}
	if info.Permissions&permission == 0 {
		return d, ErrBucketForbidden
	}
	return d, nil
}

// authorizeObjectMetadata admits names and lengths to append-only producers.
// A concrete permission is returned for owner-side inventory revalidation;
// payload paths continue to require READ. Prefer READ to preserve maintenance
// lease semantics for existing readers. Never hide a lifecycle/availability error.
func (b *Bucket) authorizeObjectMetadata(p principal) (BucketDescription, BucketPermissions, error) {
	d, err := b.authorize(p, BucketRead)
	if err == nil || !errors.Is(err, ErrBucketForbidden) {
		return d, BucketRead, err
	}
	d, err = b.authorize(p, BucketAppend)
	return d, BucketAppend, err
}

func (b *Bucket) allVolumes() []*volume.Volume {
	p := b.storageDescription().Policy
	return b.withPinnedVolumes(b.server.placementVolumesAt(p.PlacementGroup, p.PlacementMaskVersion))
}

// A committed handoff can pin a desired-mask destination before every group
// has completed the PG transition. Reads and retries follow that authority,
// rather than losing the copy behind the still-effective old PG filter.
func (b *Bucket) withPinnedVolumes(all []*volume.Volume) []*volume.Volume {
	s := b.server
	image := s.placement.Load()
	if s.controller == nil || s.control == nil || image == nil {
		return all
	}
	ids := image.pins[placementNodeKey{client.ID(b.ID()), s.control.ledger.node}]
	if len(ids) == 0 {
		return all
	}
	seen := make(map[volume.ID]bool, len(all))
	for _, store := range all {
		seen[store.Identity().VolumeID] = true
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, id := range ids {
		if seen[volume.ID(id)] {
			continue
		}
		managed := s.volumes[id.String()]
		if managed != nil && !managed.config.System && !managed.config.RecoveryOnly {
			all = append(all, managed.store)
		}
	}
	return all
}

func (b *Bucket) volumesFor(d BucketDescription) []*volume.Volume {
	all := b.server.placementVolumesAt(d.Policy.PlacementGroup, d.Policy.PlacementMaskVersion)
	if len(d.LocalVolumes) == 0 {
		return b.withPinnedVolumes(all)
	}
	allowed := map[string]bool{}
	for _, id := range d.LocalVolumes {
		allowed[id] = true
	}
	out := []*volume.Volume{}
	for _, v := range all {
		if allowed[v.Identity().VolumeID.String()] {
			out = append(out, v)
		}
	}
	return b.withPinnedVolumes(out)
}
func bucketClass(policy BucketPolicy) volume.Class {
	switch policy.StorageStrategy {
	case "ssd":
		return volume.SSD
	case "ram":
		return volume.RAM
	}
	return volume.HDD
}
func bucketLocalPolicy(p BucketPolicy) error {
	return nil
}
func (b *Bucket) selectVolume(d BucketDescription, key volume.Key, request volume.ID, create bool) (*volume.Volume, volume.Info, bool, error) {
	return b.selectVolumeProof(d, key, request, create, nil)
}
func (b *Bucket) selectVolumeProof(d BucketDescription, key volume.Key, request volume.ID, create bool, proof *cohortMembershipProof) (*volume.Volume, volume.Info, bool, error) {
	return b.selectVolumeProofMode(d, key, request, create, proof, false, nil)
}
func (b *Bucket) selectVolumeProofTry(d BucketDescription, key volume.Key, request volume.ID, create bool, proof *cohortMembershipProof) (*volume.Volume, volume.Info, bool, error) {
	return b.selectVolumeProofMode(d, key, request, create, proof, true, nil)
}
func (b *Bucket) selectMutationVolumeProofTry(d BucketDescription, key volume.Key, request volume.ID, proof *cohortMembershipProof, reserved *volume.Volume) (*volume.Volume, volume.Info, bool, error) {
	return b.selectVolumeProofMode(d, key, request, true, proof, true, reserved)
}
func (b *Bucket) selectVolumeProofMode(d BucketDescription, key volume.Key, request volume.ID, create bool, proof *cohortMembershipProof, nonblocking bool, reserved *volume.Volume) (outVolume *volume.Volume, outInfo volume.Info, outFound bool, outErr error) {
	// Try-open handles may encounter a later short metadata collision during
	// receipt/shadow/generation lookup. Return it to the outer admission owner,
	// which releases its complete mask before waiting and selecting again.
	defer func() {
		var busy *volume.AdmissionBusyError
		if errors.As(outErr, &busy) {
			outErr = &metadataAdmissionWait{busy.Volume()}
		}
	}()
	if proof != nil && !proof.protected(b, key, request) {
		if proof.guard != nil {
			return nil, volume.Info{}, false, fail(503, "membership admission changed; retry")
		}
		// An unguarded hint can choose an optimization, never prove absence.
		// Fall back to the full native probe rather than fabricating NotFound.
		proof = nil
	}
	openRead := func(v *volume.Volume) (*volume.Handle, error) {
		if proof != nil && proof.guard != nil {
			h, ok, err := v.TryOpenGuarded(false, proof.guard)
			if err == nil && !ok {
				err = &metadataAdmissionWait{v}
			}
			return h, err
		}
		if nonblocking {
			return tryUsageRead(v)
		}
		return v.Open(false)
	}
	var class volume.Class
	var volumes []*volume.Volume
	if proof == nil {
		d, class, volumes = b.probeCohort(d, key)
	} else {
		d, class, volumes = proof.description, proof.class, proof.volumes
	}
	var selected *volume.Volume
	var latest volume.Info
	found := false
	for _, v := range volumes {
		if proof != nil && proof.absent[v] {
			if proof.negativeRead != nil {
				h, err := openRead(v)
				if err != nil {
					return nil, latest, false, err
				}
				generation, err := h.Generation()
				if err == nil {
					proof.negativeRead(v, generation)
				}
				h.Close()
				if err != nil {
					return nil, latest, false, err
				}
			}
			continue
		}
		h, err := openRead(v)
		if err != nil {
			return nil, latest, false, err
		}
		if request != (volume.ID{}) && (proof == nil || v.MayContainRequest(request)) {
			result, ok, e := h.OperationStatus(request)
			if e != nil {
				h.Close()
				return nil, latest, false, e
			}
			if ok {
				if proof != nil {
					proof.receiptFound = true
				}
				h.Close()
				return v, result.Info, true, nil
			}
		}
		if request != (volume.ID{}) && (proof == nil || v.MayContainReplica(request)) {
			prepared, known, e := h.ReplicaStatus(request)
			if e != nil {
				h.Close()
				return nil, latest, false, e
			}
			if known {
				if proof != nil {
					proof.replicaFound = true
				}
				if prepared.Request.Key != key {
					h.Close()
					return nil, latest, false, volume.ErrRequestID
				}
				current, e := h.RecordInfo(key)
				h.Close()
				if errors.Is(e, volume.ErrNotFound) {
					return v, volume.Info{}, false, nil
				}
				return v, current, e == nil, e
			}
		}
		info, err := h.RecordInfo(key)
		if err == nil && b.server.controller != nil && b.server.keyOwner(key.Bucket, key.Object) == nil {
			if entry, ok := b.server.placement.Load().lookup(client.ID(key.Bucket), client.ObjectID(key.Object)); ok && len(entry.Locations) == 1 && entry.Locations[0].Volume == (client.ID{}) {
				shadow, e := h.ImportShadow(key)
				if e != nil {
					err = e
				} else if shadow {
					err = volume.ErrNotFound
				}
			}
		}
		if errors.Is(err, volume.ErrNotFound) && proof != nil && proof.negativeRead != nil {
			generation, generationErr := h.Generation()
			if generationErr != nil {
				h.Close()
				return nil, latest, false, generationErr
			}
			proof.negativeRead(v, generation)
		}
		h.Close()
		if err == nil {
			if found && selected != v {
				return nil, latest, false, fail(503, "ambiguous physical copies without an authoritative volume pin")
			}
			if !found {
				selected = v
				latest = info
				found = true
			}
		} else if !errors.Is(err, volume.ErrNotFound) {
			return nil, latest, false, err
		}
	}
	if found {
		if !class.Allows(selected.Identity().Class) {
			return nil, latest, false, fail(503, "bucket placement does not satisfy its effective storage class")
		}
		return selected, latest, true, nil
	}
	if !create {
		return nil, latest, false, volume.ErrNotFound
	}
	if reserved != nil {
		eligible := false
		for _, v := range volumes {
			eligible = eligible || v == reserved
		}
		b.server.mu.RLock()
		managed := b.server.volumes[reserved.Identity().VolumeID.String()]
		current := managed != nil && managed.store == reserved && (b.server.controller == nil || managed.config.State == "active")
		b.server.mu.RUnlock()
		if !eligible || !current || !class.Allows(reserved.Identity().Class) {
			return nil, latest, false, fail(503, "payload reservation placement changed; retry")
		}
		var state volume.State
		if nonblocking {
			_, observed, err := reserved.TryCapacityStats()
			if errors.Is(err, volume.ErrBusy) {
				return nil, latest, false, &metadataAdmissionWait{reserved}
			}
			if err != nil {
				return nil, latest, false, err
			}
			state = observed
		} else {
			state = reserved.State()
		}
		if state != volume.Active {
			return nil, latest, false, fail(503, "payload reservation volume is not active; retry")
		}
		return reserved, latest, false, nil
	}
	return b.plannedCreateVolume(d, key, volumes, nonblocking)
}

func (b *Bucket) Get(ctx context.Context, p principal, id volume.ObjectID) ([]byte, volume.Info, error) {
	return b.GetRange(ctx, p, id, 0, math.MaxUint64)
}
func (b *Bucket) getRange(ctx context.Context, p principal, id volume.ObjectID, offset, length uint64) ([]byte, volume.Info, error) {
	pin, err := b.pinRead(ctx, p, id, offset, length, nil)
	if err != nil {
		return nil, volume.Info{}, err
	}
	defer pin.Close()
	if pin.length > uint64(volume.MaxBufferedRead) {
		return nil, pin.info, volume.ErrRange
	}
	if err := b.server.retainBufferedReply(ctx, nil, 2*pin.length+64); err != nil {
		return nil, pin.info, err
	}
	var out bytes.Buffer
	out.Grow(int(pin.length))
	_, err = pin.WriteTo(bucketContextWriter{ctx: ctx, w: &out})
	return out.Bytes(), pin.info, err
}

// CopyTo owns a pinned read state while invoking the caller. Network waits
// retain only byte lifetime, never a volume metadata mutex or a payload spool.
func (b *Bucket) CopyTo(ctx context.Context, p principal, id volume.ObjectID, offset, length uint64, dst io.Writer) (volume.Info, uint64, error) {
	return b.copyToChecked(ctx, p, id, offset, length, dst, nil)
}

// Conditions and bytes come from the same pinned object state.
func (b *Bucket) copyToCheckedUnmetered(ctx context.Context, p principal, id volume.ObjectID, offset, length uint64, dst io.Writer, condition *volume.Options) (volume.Info, uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return volume.Info{}, 0, err
	}
	pin, err := b.pinRead(ctx, p, id, offset, length, condition)
	if err != nil {
		return volume.Info{}, 0, err
	}
	b.server.ioPriority.users.Add(1)
	defer b.server.ioPriority.users.Add(-1)
	defer pin.Close()
	n, err := pin.WriteTo(bucketContextWriter{ctx: ctx, w: dst})
	return pin.info, uint64(n), err
}

type bucketContextWriter struct {
	ctx context.Context
	w   io.Writer
}

func (w bucketContextWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.w.Write(p)
}

type bucketContextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r bucketContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}
func (b *Bucket) Stat(ctx context.Context, p principal, id volume.ObjectID) (volume.Info, error) {
	if err := ctx.Err(); err != nil {
		return volume.Info{}, err
	}
	_, permission, err := b.authorizeObjectMetadata(p)
	if err != nil {
		return volume.Info{}, err
	}
	pin, d, info, err := b.pinLocalReadPermission(ctx, p, id, 0, 0, nil, permission)
	if pin != nil {
		pin.Close()
	}
	if errors.Is(err, volume.ErrNotFound) && !info.Deleted && len(d.ClonePeers) > 0 {
		snapshot, e := b.server.cowLogicalSnapshot(ctx, b.ID(), id, true)
		if e != nil {
			return volume.Info{}, e
		}
		defer snapshot.close()
		if snapshot == nil || snapshot.Info.Deleted {
			return volume.Info{}, volume.ErrNotFound
		}
		return snapshot.Info, nil
	}
	if info.Deleted && err == nil {
		err = volume.ErrNotFound
	}
	return info, b.absenceError(id, info, err)
}

// A byte predicate answers whether stored bytes equal caller-chosen bytes. CAS
// always compares; any other mutation compares when it carries one. Without READ
// an APPEND- or DELETE-only grant could read objects through 412 vs success.
func mutationComparesContent(opcode uint16, opt volume.Options) bool {
	return opcode == 0x0108 || opt.Compare != nil
}

// Retain the immutable inline slice across rewinds for the duration of a call.
type inlineMutationReader struct {
	*bytes.Reader
	data []byte
}

func (b *Bucket) mutateUnmetered(ctx context.Context, p principal, id volume.ObjectID, opcode uint16, offset, length uint64, src io.Reader, expected []byte, opt volume.Options) (volume.Result, error) {
	// This is a cooperative local-work budget, never a timer-driven unlock in
	// the middle of an atomic storage transaction. Caller IO was staged first.
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if buffer, ok := src.(*bytes.Buffer); ok {
		src = inlineMutationReader{bytes.NewReader(buffer.Bytes()), buffer.Bytes()}
	}
	var rewind func() error
	if seeker, ok := src.(io.ReadSeeker); ok {
		start, e := seeker.Seek(0, io.SeekCurrent)
		if e != nil {
			return volume.Result{}, e
		}
		rewind = func() error { _, e := seeker.Seek(start, io.SeekStart); return e }
	}
	var required objectAdmissionRetry
	ctx = context.WithValue(ctx, objectAdmissionRetryKey{}, &required)
	for {
		result, err := b.mutateAttempt(ctx, p, id, opcode, offset, length, src, expected, opt)
		// Retry certificates describe one native call, not the complete attempt.
		// A later metadata/cleanup failure must never replay an earlier published
		// operation merely because its later metadata read could not proceed.
		var publication interface{ MayHavePublished() bool }
		if errors.As(err, &publication) && publication.MayHavePublished() {
			return result, err
		}
		if required.include(err) {
			// Native discovery may occur after it read an immutable source.
			// Replay only a source whose starting position we actually own;
			// a nonseekable caller gets a definite prepublication retry error.
			if src != nil && length != 0 {
				if rewind == nil {
					return result, err
				}
				if e := rewind(); e != nil {
					return result, e
				}
			}
			continue
		}
		var restart *objectAdmissionRestart
		if errors.As(err, &restart) {
			continue
		}
		var rangeWait *rangeSnapshotWait
		if errors.As(err, &rangeWait) {
			// Range admission is checked before consuming input or publishing.
			// Attempt defers have dropped every stripe and native/range guard.
			if waitErr := rangeWait.wait(ctx); waitErr != nil {
				return result, waitErr
			}
			continue
		}
		var ledgerWait *quotaLedgerWait
		if errors.As(err, &ledgerWait) {
			if errors.Is(err, volume.ErrRecovery) {
				return result, err
			}
			// Native quota admission runs after payload consumption, but before
			// publication. Retry only an owned, rewindable source, after the
			// entire native/object admission and quota ticket have unwound.
			if src != nil && length != 0 {
				if rewind == nil {
					return result, err
				}
				if e := rewind(); e != nil {
					return result, e
				}
			}
			if e := ledgerWait.wait(ctx); e != nil {
				return result, e
			}
			continue
		}
		var nativeBusy *volume.AdmissionBusyError
		var mayPublish interface{ MayHavePublished() bool }
		if errors.As(err, &nativeBusy) && !errors.Is(err, volume.ErrRecovery) &&
			!(errors.As(err, &mayPublish) && mayPublish.MayHavePublished()) {
			if src != nil && length != 0 {
				if rewind == nil {
					return result, err
				}
				if e := rewind(); e != nil {
					return result, e
				}
			}
			if waitErr := b.server.waitQuotaProtection(ctx, nativeBusy.Volume()); waitErr != nil {
				return result, waitErr
			}
			continue
		}
		var usage *usageAdmissionWait
		if errors.As(err, &usage) {
			if waitErr := usage.wait(ctx); waitErr != nil {
				return result, waitErr
			}
			continue
		}
		var exclusive *exclusiveMutationRetry
		if errors.As(err, &exclusive) {
			// A prefix bucket's scalar can be cold after restart. Admission has
			// unwound without consuming input. Sample maintained counters
			// outside the reservation lock, then recheck the full budget.
			if exclusive.cold != nil {
				if e := exclusive.warm(ctx); e != nil {
					return result, e
				}
				continue
			}
			return result, fail(503, "quota usage is not ready; retry")
		}
		var authority *authorityWait
		if errors.As(err, &authority) {
			if err = authority.wait(ctx); err != nil {
				return volume.Result{}, err
			}
			continue
		}
		var published *publishedCheckpoint
		if errors.As(err, &published) {
			// The object is already published. Complete its durable response
			// outside node admission, without replaying the mutation/payload.
			return result, published.volume.CheckpointThrough(published.generation)
		}
		var quotaWait *quotaProtectionWait
		if errors.As(err, &quotaWait) {
			if err = b.server.waitQuotaProtection(ctx, quotaWait.volume); err != nil {
				return volume.Result{}, err
			}
			continue
		}
		var admission *metadataAdmissionWait
		if errors.As(err, &admission) {
			if err = ctx.Err(); err != nil {
				return volume.Result{}, err
			}
			h, waitErr := b.server.waitUserMetadata(ctx, admission.volume, b.ID())
			if waitErr != nil {
				return volume.Result{}, waitErr
			}
			h.Close()
			continue
		}
		var wait *acceptedCheckpoint
		if !errors.As(err, &wait) {
			return result, err
		}
		if err = ctx.Err(); err != nil {
			return volume.Result{}, err
		}
		if err = wait.volume.CheckpointThrough(wait.generation); err != nil {
			return volume.Result{}, err
		}
	}
}
func (b *Bucket) mutateAttempt(ctx context.Context, p principal, id volume.ObjectID, opcode uint16, offset, length uint64, src io.Reader, expected []byte, opt volume.Options) (volume.Result, error) {
	if b.server == nil {
		return volume.Result{}, fail(503, "bucket not attached")
	}
	s := b.server
	if s.storageWarming.Load() {
		return volume.Result{}, s.storageUnavailable()
	}
	if s.metadataPreview {
		return volume.Result{}, fail(503, "metadata preview cannot mutate user objects")
	}
	if !p.cowInternal {
		permission := BucketWrite
		if opcode == 0x0104 {
			permission = BucketAppend
		}
		if opcode == 0x0106 {
			permission = BucketDelete
		}
		if _, err := b.authorize(p, permission); err != nil {
			return volume.Result{}, err
		}
		// Byte comparisons are a content-read oracle, even on an empty APPEND.
		// Check before COW preparation can inspect or materialize the contents.
		if mutationComparesContent(opcode, opt) {
			if _, err := b.authorize(p, BucketRead); err != nil {
				return volume.Result{}, err
			}
		}
	}
	cowProof, cowLinked, cowErr := s.cowPrepareWrite(ctx, b, id, p, opt.Accepted)
	if cowErr != nil {
		return volume.Result{}, cowErr
	}
	required, _ := ctx.Value(objectAdmissionRetryKey{}).(*objectAdmissionRetry)
	admission, admissionErr := acquireObjectAdmission(ctx, b, p, id, opt.RequestID, true, required)
	if admissionErr != nil {
		return volume.Result{}, admissionErr
	}
	defer func() { admission.Close() }()
	publicationGuard := admission.guard
	var preparedBinding *volume.ReplicaBinding
	var preparedStore *volume.Volume
	releaseReplicaWaitGuards := func() { admission.Close(); publicationGuard = nil }
	reacquireReplicaPublicationGuards := func() error {
		var e error
		// The native prepare is an authorized semantic operation. Account
		// revocation blocks new admission, but cannot undo its distributed
		// decision. Reacquire identities without rebinding a fresh actor.
		certified := p
		certified.cowInternal = true
		admission, e = acquireObjectAdmission(ctx, b, certified, id, opt.RequestID, true, required)
		if e != nil {
			return e
		}
		publicationGuard = admission.guard
		entry, known := s.replicaEntry(volume.Key{Bucket: b.ID(), Object: id}, nil)
		if !known || len(entry.Locations) == 0 || entry.Locations[0].Node != s.control.ledger.node || preparedBinding != nil && (entry.OwnerEpoch != preparedBinding.Epoch || replicaSetHash(b.ID(), entry) != preparedBinding.SetHash) {
			releaseReplicaWaitGuards()
			return fail(503, "prepared operation ownership changed; retry")
		}
		if e = s.checkObjectAuthorityReady(volume.Key{Bucket: b.ID(), Object: id}); e != nil {
			releaseReplicaWaitGuards()
			return e
		}
		if preparedStore != nil {
			s.mu.RLock()
			managed := s.volumes[preparedStore.Identity().VolumeID.String()]
			available := managed != nil && managed.store == preparedStore
			s.mu.RUnlock()
			if !available {
				releaseReplicaWaitGuards()
				return fail(503, "prepared operation volume is unavailable; retry")
			}
		}
		if b.storageDescription().DeletionComplete {
			releaseReplicaWaitGuards()
			return fail(503, "prepared namespace is no longer active")
		}
		return nil
	}
	trackLogical := !p.cowInternal
	// Account/bucket publication takes its matching identity W stripes.
	physicalOnly := parallelUsageUnbounded(b, p)
	if trackLogical {
		if !physicalOnly && b.storageDescription().PrefixOwnerID == "" {
			_, e := b.observedLogicalUsage()
			if e != nil {
				return volume.Result{}, e
			}
		}
		if err := b.beginParallelUsage(physicalOnly); err != nil {
			return volume.Result{}, err
		}
		defer b.endParallelUsage()
	}
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed || s.shortStopping.Load() {
		return volume.Result{}, fail(503, "server is stopping")
	}
	if err := ctx.Err(); err != nil {
		return volume.Result{}, err
	}
	permission := BucketWrite
	if opcode == 0x0104 {
		permission = BucketAppend
	}
	if opcode == 0x0106 {
		permission = BucketDelete
	}
	d, err := b.authorize(p, permission)
	if err != nil {
		return volume.Result{}, err
	}
	// Native byte comparisons require READ as well as WRITE. Revalidate after
	// taking the mutation lock; private frontend grants retain their S3 grant.
	if mutationComparesContent(opcode, opt) {
		if _, err := b.authorize(p, BucketRead); err != nil {
			return volume.Result{}, err
		}
	}
	if !p.cowInternal {
		opt.Generation = s.logicalGeneration(d)
		if cowLinked {
			g, e := s.cowTopology()
			if e != nil {
				return volume.Result{}, e
			}
			current, e := g.proof(b.ID())
			if e != nil {
				return volume.Result{}, e
			}
			if current != cowProof {
				return volume.Result{}, &objectAdmissionRestart{}
			}
		} else if len(d.ClonePeers) > 0 {
			return volume.Result{}, &objectAdmissionRestart{}
		}
	}
	if opcode == cowRestoreOpcode {
		restore, ok := ctx.Value(cowRestoreKey{}).(cowRestore)
		if !p.cowInternal || !ok {
			return volume.Result{}, ErrBucketForbidden
		}
		if err := s.cowValidateRestore(b.ID(), restore); err != nil {
			return volume.Result{}, err
		}
	}
	// A former owner can redirect even while its local volume headers
	// are changing. Only local publication requires a ready authority cut.
	if err := s.checkObjectOwner(b.ID(), id); err != nil {
		return volume.Result{}, err
	}
	if err := s.checkObjectAuthorityReady(volume.Key{Bucket: b.ID(), Object: id}); err != nil {
		return volume.Result{}, err
	}
	if err := s.checkObjectBinding(ctx, b.ID(), id); err != nil {
		return volume.Result{}, err
	}
	if s.clusterPaused() || s.controlBusy(client.ID(b.ID()), s.controlClaimWrites) {
		return volume.Result{}, fail(503, "cluster transition in progress")
	}
	var mutationRelease func()
	if s.scopes != nil {
		release, err := s.scopes.guardMutationHandoff(b.ID(), id, opcode, opt.RequestID)
		if err != nil {
			return volume.Result{}, err
		}
		mutationRelease = release
		defer func() {
			if mutationRelease != nil {
				mutationRelease()
			}
		}()
	}
	requestSpace := func(needed uint64, failed volume.ID) (bool, error) {
		if publicationGuard != nil {
			publicationGuard.Close()
			publicationGuard = nil
		}
		// A helper must not wait on its own range lease, object lock, or
		// foreground I/O counter while executing the already planned move.
		if mutationRelease != nil {
			mutationRelease()
			mutationRelease = nil
		}
		releaseReplicaWaitGuards()

		return s.scopes.requestSpace(b.ID(), id, needed, failed), nil
	}
	if s.controller == nil {
		err = bucketLocalPolicy(d.Policy)
		if d.Policy.Redundancy.Mode == "replication" && (d.Policy.PlacementMode == "everywhere" || d.Policy.Redundancy.Replicas > 1) {
			return volume.Result{}, fail(501, "replication requires the cluster controller")
		}
	}
	if err != nil {
		return volume.Result{}, err
	}
	if opt.RequestID == (volume.ID{}) {
		return volume.Result{}, fail(400, "mutation request ID is required")
	}
	key := volume.Key{Bucket: b.ID(), Object: id}
	// A local key can switch volumes until guardSnapshot admits the write.
	owner, err := s.objectOwnerVolume(key.Bucket, key.Object)
	if err != nil {
		return volume.Result{}, err
	}
	var membership *cohortMembershipProof
	if owner == nil {
		membership = b.membershipProof(b.storageDescription(), key, opt.RequestID)
	} else {
		membership = newMembershipProof(b.storageDescription(), key, opt.RequestID, owner.Identity().Class, []*volume.Volume{owner})
	}
	membership.bind(admission)
	v, old, exists, err := b.selectMutationVolumeProofTry(d, key, opt.RequestID, membership, opt.PayloadVolume())
	if err != nil {
		if errors.Is(err, volume.ErrFull) && s.scopes != nil {
			failed := volume.ID{}
			if v != nil {
				failed = v.Identity().VolumeID
			}
			if waiting, helpErr := requestSpace(addCapacity(length, 64<<10), failed); waiting {
				if helpErr != nil {
					return volume.Result{}, helpErr
				}
				return volume.Result{}, fail(503, "retry after range capacity handoff")
			}
		}
		return volume.Result{}, err
	}
	if pv := opt.PayloadVolume(); pv != nil && pv != v {
		return volume.Result{}, fail(503, "payload reservation placement changed; retry")
	}
	opt = b.payloadQuotaOptions(v, key, opt)
	if opcode == cowRestoreOpcode && exists {
		return volume.Result{Info: old}, nil
	}
	payloadLength := length
	if opcode == 0x0105 || opcode == 0x0106 {
		payloadLength = 0
	}
	if generation, pending := v.PendingCheckpoint(opt.Accepted || payloadLength <= 1<<20, payloadLength); pending {
		if generation == 0 {
			// Waiting for an already requested fence never starts a new checkpoint.
			return volume.Result{}, &acceptedCheckpoint{v, 0}
		}
		if !opt.Accepted && !v.IsDurableThrough(generation) {
			return volume.Result{}, &acceptedCheckpoint{v, generation}
		}
	}
	// Accepted operations must proceed through bounded unsynced writeback, or
	// return backpressure. Buffer pressure is never permission to request Sync.
	// Independent destinations are not durability dependencies. The connection
	// and bucket fences already track every touched volume; only an explicit
	// fence or an explicitly durable mutation may flush them.
	if !exists && opcode != 0x0102 && opcode != 0x0106 && b.lostRange(id) {
		return volume.Result{}, fail(410, "partial mutation cannot recreate a lost object")
	}
	var replicatedEntry client.RangeEntry
	if s.controller != nil {
		entry, known := s.replicaEntry(volume.Key{Bucket: b.ID(), Object: id}, nil)
		if p := s.keyOwner(b.ID(), id); p != nil && !p.ReplicaRelocate {
			patch, ok := s.objectPatch(b.ID(), id)
			known = ok
			if ok {
				entry = patch.Entries[0]
			}
		}
		if known && d.DesiredPolicy != nil {
			if entry.PolicyVersion == d.DesiredPolicy.Version {
				d.Policy = *d.DesiredPolicy
			}
		}
		if known && hasReadCopy(entry.Locations) {
			s.dirtyReadCopy(key, entry)
		}
		if known && len(requiredLocations(entry.Locations)) > 1 {
			replicatedEntry = entry
		}
		if err := s.requireCommittedCopies(d, entry, known); err != nil {
			return volume.Result{}, err
		}
		if known && len(entry.Locations) > 1 && d.Policy.StorageStrategy == "ram" {
			return volume.Result{}, fail(501, "RAM replica runtime restore is not implemented")
		}
	}
	if !trackLogical && d.PrefixOwnerID != "" {
		if !b.usage.mu.TryLock() {
			return volume.Result{}, fail(503, "prefix logical usage is busy")
		}
		b.usage.activeAdmissions++
		b.usage.mu.Unlock()
		defer b.endParallelUsage()
	}
	if !trackLogical {
		if err := s.refreshQuotaProtectionForegroundLocked(v); err != nil {
			return volume.Result{}, err
		}

	}
	// APPEND needs a replay result because retrying it could apply twice.
	// Other mutations keep their normal durability and atomicity guarantees
	// without a persistent per-request result record.
	retainResult := opcode == 0x0104
	// Selection already checked this request under the same admission.
	// The volume still validates the full fingerprint before replay.
	replicated := len(replicatedEntry.Locations) > 1
	repeated := (retainResult || replicated) && membership.receiptFound || replicated && membership.replicaFound
	var snapshotInfo *volume.Info
	if opcode == cowRestoreOpcode {
		restore := ctx.Value(cowRestoreKey{}).(cowRestore)
		ctx = context.WithValue(ctx, cowRestoreKey{}, restore)
		snapshotInfo = &restore.info
	}

	var primary io.Reader
	if len(replicatedEntry.Locations) > 1 {
		// Network input already owns a final native reservation. Local input
		// must remain immutable for this call. Rewind that exact source for
		// followers instead of copying the primary payload into an OS spool.
		if src == nil || opcode == 0x0105 || opcode == 0x0106 {
			src = bytes.NewReader(nil)
		}
		if buffer, ok := src.(*bytes.Buffer); ok {
			src = bytes.NewReader(buffer.Bytes())
		}
		seeker, ok := src.(io.ReadSeeker)
		if !ok {
			return volume.Result{}, fail(503, "replica payload source is not replayable")
		}
		start, e := seeker.Seek(0, io.SeekCurrent)
		if e != nil {
			return volume.Result{}, e
		}
		if start < 0 {
			return volume.Result{}, volume.ErrRange
		}
		replayLength := length
		if opcode == 0x0105 || opcode == 0x0106 {
			replayLength = 0
		}
		if replayLength > math.MaxInt64 {
			return volume.Result{}, volume.ErrRange
		}
		// With one follower the owner can consume the inline frame directly.
		// Keep the replay cursor independent for retries and synchronous delivery.
		// With more followers the parallel digest competed with fanout in benchmarks.
		if inline, ok := src.(inlineMutationReader); ok && len(replicatedEntry.Locations) == 2 && opcode == 0x102 && start == 0 && length >= 128<<10 && uint64(len(inline.data)) == length {
			primary = bytes.NewBuffer(inline.data)
		}
		if reader, ok := src.(io.ReaderAt); ok {
			src = io.NewSectionReader(reader, start, int64(replayLength))
		} else {
			src = &relativeReplayReader{ReadSeeker: seeker, base: start, length: int64(replayLength)}
		}
	}

	var ticket *mutationQuotaTicket
	quotaOld := old.Length
	if old.Deleted {
		quotaOld = 0
	}
	retained := false
	if len(replicatedEntry.Locations) > 1 {
		ticket, err = s.pendingMutationQuota(opt.RequestID, key)
		if err != nil {
			return volume.Result{}, err
		}
		retained = ticket != nil
	}
	if ticket == nil {
		if p.cowInternal {
			ticket, err = s.reservePhysicalQuotaTicket(v.Identity().VolumeID)
		} else {
			kind := mutationLogicalQuota
			if physicalOnly {
				kind = mutationPhysicalOnlyQuota
			}
			ticket, err = s.reserveMutationQuota(b, d, v.Identity().VolumeID, key, opcode, offset, length, old, repeated, opt, kind)
		}
		if err != nil {
			return volume.Result{}, err
		}
	}
	opt.AdmissionTag = ticket.tag
	// Prepared native records retain their ticket over guard-free network gaps.
	// Before prepare, any exit simply abandons this attempt's local reservation.
	var result volume.Result
	quotaOutcome := error(volume.ErrBusy)
	defer func() {
		if ticket == nil || retained {
			return
		}
		if ticket.bucket == nil {
			s.finishPhysicalQuotaTicket(ticket, quotaOutcome)
		} else {
			next := result.Info.Length
			if opcode == 0x0106 || result.Info.Deleted {
				next = 0
			}
			s.finishMutationQuota(ticket, quotaOld, next, repeated, quotaOutcome, err)
		}
	}()
	if len(replicatedEntry.Locations) > 1 {
		var e error
		if primary == nil {
			primary = src
		}
		result, e = b.prepareReplicated(ctx, v, key, replicatedEntry, opcode, offset, length, primary, expected, opt, publicationGuard)
		if e != nil {
			quotaOutcome = e
			if mutationQuotaAmbiguous(e) {
				// Until native absence/abort is proved, uncertainty is not
				// permission to donate this already admitted logical growth.
				if keepErr := s.retainPendingMutationQuota(opt.RequestID, key, quotaOld, ticket); keepErr == nil {
					retained = true
				}
			}
			// A durability failure may follow a successful native prepare.
			// Its logical reservation must survive the uncertain reply too.
			if inspect, inspectErr := tryObjectHandle(v, false, false, publicationGuard); inspectErr == nil {
				record, known, recordErr := inspect.ReplicaStatus(opt.RequestID)
				inspect.Close()
				if recordErr == nil && known && record.Request.Key == key && record.State != volume.ReplicaAborted && record.State != volume.ReplicaPublished {
					if keepErr := s.retainPendingMutationQuota(opt.RequestID, key, record.PreviousLength, ticket); keepErr == nil {
						retained = true
					}
				}
			}
			return result, e
		}
		if !repeated && !retained {
			if keepErr := s.retainPendingMutationQuota(opt.RequestID, key, quotaOld, ticket); keepErr != nil {
				return result, keepErr
			}
			retained = true
		}
		h, e := tryObjectHandle(v, false, false, publicationGuard)
		if e != nil {
			return result, e
		}
		record, ok, e := h.ReplicaStatus(opt.RequestID)
		h.Close()
		if e != nil {
			return result, e
		}
		if !ok {
			if repeated {
				return result, nil
			}
			return result, volume.ErrRecovery
		}
		binding := record.Binding
		preparedBinding = &binding
		preparedStore = v
		header := replicaHeader{Volume: v.Identity().VolumeID, Request: record.Request, Binding: record.Binding, Opcode: replicaOpcode(opcode), Offset: offset, Length: length, Expected: expected, Options: opt, Snapshot: snapshotInfo}

		// Small inline writes cost less than reserving a separate stream.
		whole := opcode == 0x0102 || opcode == 0x0108 && opt.WholeObject || opcode == 0x0104 && record.Request.Result.Offset == 0
		delta := (opcode == 0x0103 || opcode == 0x0104 || opcode == 0x0108) && exists && !old.Deleted && old.Generation != 0
		baseKnown := s.replicas.validBase(key, record.Binding.Epoch, client.ID{})
		deferCopy := record.State == volume.ReplicaPrepared && opt.Accepted && length >= 64<<10 &&
			len(d.ClonePeers) == 0 && (whole || delta && baseKnown) && s.replicas.supports(replicatedEntry, client.CapabilityReplicaDelivery)
		var transferPin *volume.PinnedRead
		if !deferCopy && (opcode == 0x0104 || opcode == 0x0108 || !baseKnown && (opcode == 0x0103 || opcode == 0x0105)) && record.State == volume.ReplicaPrepared {
			pin, pinErr := v.PinReplicaRead(key, opt.RequestID, publicationGuard)
			if pinErr != nil {
				return result, pinErr
			}
			defer pin.Close()
			transferPin = pin
			header.resolveResult(opcode)
			if baseKnown && exists && !old.Deleted && old.Generation != 0 && !opt.WholeObject && length > 0 && s.replicas.supportsDeltas(replicatedEntry) {
				header.Base = &old
				header.Opcode, header.Offset = 2, record.Request.Result.Offset
				src = io.NewSectionReader(pin, int64(header.Offset), int64(length))
			}
		}
		releaseResult := !retainResult
		if record.State == volume.ReplicaPublished {
			if opt.Accepted {
				generation := v.Header().Generation
				s.recordAccepted(b.ID(), v, generation)
				touchConnectionVolume(ctx, v, generation)
			}
			quotaOutcome = nil
			if retained {
				s.finishPendingMutationQuota(opt.RequestID, key, record.Request.Result.Info, nil)
			}
			if releaseResult {
				s.replicas.resolveLater(v, opt.RequestID)
			}
			return result, nil
		}
		if !retained {
			if e = s.retainPendingMutationQuota(opt.RequestID, key, record.PreviousLength, ticket); e != nil {
				return result, e
			}
			retained = true
		}
		if mutationRelease != nil {
			mutationRelease()
			mutationRelease = nil
		}
		releaseReplicaWaitGuards()

		// The native PREPARED/pending-key record prevents a different operation
		// overtaking this one. Its private payload is pinned by the source owner.
		// Waiting for peer ACKs needs neither object/request guards nor opMu.

		if record.State == volume.ReplicaPrepared {
			if deferCopy {
				s.replicas.reserving.Add(1)
				defer s.replicas.reserving.Add(-1)
				header = deliveryHeader(record)
				if !whole {
					header.Base = &old
					header.Opcode, header.Offset, header.Length = 2, record.Request.Result.Offset, length
				}
				e = s.replicas.preparePeers(ctx, replicatedEntry, header, nil)
				if errors.Is(e, errReplicaBase) {
					// The follower cannot use the range. Repair from the exact prepared image.
					deferCopy = false
					header.Deferred = false
					pin, err := v.PinReadForDelivery(key, opt.RequestID)
					if err != nil {
						return result, err
					}
					e = s.replicas.prepareImage(ctx, replicatedEntry, &header, pin)
					pin.Close()
				}
			} else if transferPin == nil || header.Base != nil {
				e = s.replicas.preparePeers(ctx, replicatedEntry, header, src.(io.ReadSeeker))
			}
			if transferPin == nil && errors.Is(e, errReplicaBase) && (opcode == 0x0103 || opcode == 0x0105) {
				transferPin, e = v.PinReadForDelivery(key, opt.RequestID)
				if e == nil {
					header.resolveResult(opcode)
				}
			}
			if transferPin != nil && (header.Base == nil || errors.Is(e, errReplicaBase)) {
				e = s.replicas.prepareImage(ctx, replicatedEntry, &header, transferPin)
			}
			// The stream is exhausted. A retained slice of the old allocation
			// could otherwise make our own in-place publication wait on this pin.
			transferPin.Close()
			if e != nil {
				if status := statusOf(e); status == 507 || status == 412 || status == 409 {
					return result, s.replicas.abortPrepared(ctx, v, replicatedEntry, record, uint16(status))
				}
				return result, fail(503, "waiting for required replicas: "+e.Error())
			}
			if err := reacquireReplicaPublicationGuards(); err != nil {
				return result, err
			}
			if s.forceFrozen() {
				releaseReplicaWaitGuards()
				return result, fail(503, "replica decision is frozen for explicit exclusion")
			}
			h, e = tryObjectHandle(v, true, opt.Accepted, publicationGuard)
			if e == nil && deferCopy {
				if prior, ok, err := h.ReplicaStatus(opt.RequestID); err != nil || !ok || prior.Binding != record.Binding || prior.Request != record.Request {
					h.Close()
					if err != nil {
						return result, err
					}
					return result, volume.ErrPrecondition
				} else if prior.State == volume.ReplicaPublished {
					h.Close()
					touchConnectionVolume(ctx, v, v.Header().Generation)
					return prior.Request.Result, nil
				}
				result, e = h.PublishForDelivery(opt.RequestID, record.Binding, opt)
				if e == nil {
					generation := v.Header().Generation
					s.replicas.startDelivery(v, record, replicatedEntry, generation, header)
					s.recordAccepted(b.ID(), v, generation)
					touchConnectionVolume(ctx, v, generation)
					s.noteBucketUsagePublication(key.Bucket)
					if s.objectSubscriptions.watched(key) {
						s.objectSubscriptions.publish(key, result.Info, h, v)
					}
				}
				h.Close()
				if e == nil {
					s.finishPendingMutationQuota(opt.RequestID, key, result.Info, nil)
				}
				return result, e
			}
			if e == nil {
				e = h.DecideReplicaWithOptions(opt.RequestID, record.Binding, opt)
				h.Close()
			}
			releaseReplicaWaitGuards()
			if e != nil {
				return result, e
			}
		}
		// Only a decision left unfinished by the foreground request needs recovery.
		published := false
		defer func() {
			if !published {
				s.replicas.resolveLater(v, opt.RequestID)
			}
		}()
		if e = s.replicas.commitPeers(ctx, replicatedEntry, header); e != nil {
			return result, fail(503, "commit is waiting for required replicas: "+e.Error())
		}
		if err := reacquireReplicaPublicationGuards(); err != nil {
			return result, err
		}

		if s.forceFrozen() {
			return result, fail(503, "replica publication is frozen for explicit exclusion")
		}
		h, e = tryObjectHandle(v, true, opt.Accepted, publicationGuard)
		if e != nil {
			return result, e
		}
		defer h.Close()
		current, _, statusErr := h.ReplicaStatus(opt.RequestID)
		if statusErr != nil {
			return result, statusErr
		}
		s.noteBucketUsagePublication(key.Bucket)
		result, e = h.PublishPrimaryReplica(opt.RequestID, record.Binding, opt)
		if e == nil {
			published = true
			s.replicas.rememberBase(key, record.Binding.Epoch, client.ID{})
			if opt.Accepted {
				generation, err := h.Generation()
				if err != nil {
					return result, &volume.PublicationError{Cause: err}
				}
				s.recordAccepted(b.ID(), v, generation)
				touchConnectionVolume(ctx, v, generation)
			}
			if !p.cowInternal && current.State != volume.ReplicaPublished && s.objectSubscriptions.watched(key) {
				s.objectSubscriptions.publish(key, result.Info, h, v)
			}
			h.Close()
			settled := s.finishPendingMutationQuota(opt.RequestID, key, result.Info, nil)
			if !settled && current.State != volume.ReplicaPublished && !s.applyUserQuotaReplicaPublication(b, current, result.Info) {
				b.usage.mu.Lock()
				b.usage.invalidate()
				b.usage.mu.Unlock()
			}
		}
		if e == nil && releaseResult {
			s.replicas.resolveLater(v, opt.RequestID)
		}
		return result, e
	}
	durableAck := !opt.Accepted && payloadLength <= 1<<20
	if durableAck {
		opt.Accepted = true
	}
	// Quota inspection, native publication and subscription registration share
	// one object cut. Handle no longer retains the volume mutex between calls.
	// APPEND carries its retry identity through this publication cut.
	var publishedGeneration uint64
	var h *volume.Handle
	var acquired bool
	if opt.Accepted {
		h, acquired, err = v.TryOpenBufferedGuarded(publicationGuard)
	} else {
		h, acquired, err = v.TryOpenGuarded(true, publicationGuard)
	}
	if err != nil {
		return volume.Result{}, err
	}
	if !acquired {
		return volume.Result{}, &metadataAdmissionWait{v}
	}

	closeMutationHandle := func() { h.Close() }
	defer closeMutationHandle()
	if inline, ok := src.(inlineMutationReader); ok && (opcode == 0x102 || opcode == 0x103 || opcode == 0x104 || opcode == 0x108) && length <= volume.BlockSize && uint64(len(inline.data)) == length && inline.Len() == len(inline.data) {
		if e := ctx.Err(); e != nil {
			return volume.Result{}, e
		}
		// Give each attempt its own cursor. The frame stays pinned until return.
		src = bytes.NewBuffer(inline.data)
	} else if src != nil {
		if seeker, ok := src.(io.ReadSeeker); ok {
			src = bucketContextReadSeeker{bucketContextReader{ctx: ctx, r: src}, seeker}
		} else {
			src = bucketContextReader{ctx: ctx, r: src}
		}
	}
	if !retainResult {
		opt.RequestID = volume.ID{} // WAL/atomicity remain; no historical result entry
	}
	defer func() {
		if err == nil && s.quotas != nil {
			s.quotas.fulfilled(b.ID(), id)
		}
	}()
	switch opcode {
	case cowRestoreOpcode:
		restore := ctx.Value(cowRestoreKey{}).(cowRestore)
		err = h.Restore(key, restore.info, cowExtentSource(src), opt)
		result.Info = restore.info
	case 0x0102:
		result.Info, err = h.PutReader(key, src, length, opt)
	case 0x0103:
		result.Info, err = h.PutRangeReader(key, offset, src, length, opt)
	case 0x0104:
		result, err = h.AppendReader(key, src, length, opt)
	case 0x0105:
		result.Info, err = h.Trunc(key, length, opt)
	case 0x0106:
		if !p.cowInternal && len(d.ClonePeers) == 0 && !b.lostRange(id) && !s.retainHandoffDelete(b.ID(), id) {
			err = h.DeleteUnshared(key, opt)
		} else {
			err = h.Delete(key, opt)
		}
		result.Info.Deleted = true
	case 0x0108:
		result.Info, err = h.CASReader(key, offset, expected, src, length, opt)
	default:
		err = volume.ErrUnsupported
	}
	quotaOutcome = err
	if err == nil && opt.Accepted {
		generation, gerr := h.Generation()
		if gerr != nil {
			return result, &volume.PublicationError{Cause: gerr}
		}
		s.recordAccepted(b.ID(), v, generation)
		touchConnectionVolume(ctx, v, generation)
		publishedGeneration = generation
	}
	if err == nil && !p.cowInternal && !repeated && s.objectSubscriptions.watched(key) {
		s.objectSubscriptions.publish(key, result.Info, h, v)
	}
	closeMutationHandle()
	var quotaFull *physicalQuotaFull
	if errors.As(err, &quotaFull) {
		if quotaFull.Waiting {
			return result, fail(503, "waiting for physical bucket growth credits")
		}
		return result, err
	}
	if errors.Is(err, volume.ErrFull) && !errors.Is(err, volume.ErrRecovery) && !repeated && s.scopes != nil {
		needed := addCapacity(length, 64<<10)
		if opcode == 0x0105 || opcode == 0x0106 {
			needed = 64 << 10
		}
		if waiting, helpErr := requestSpace(needed, v.Identity().VolumeID); waiting {
			if helpErr != nil {
				return result, helpErr
			}
			return result, fail(503, "retry after range capacity handoff")
		}
	}
	if err == nil && durableAck {
		return result, &publishedCheckpoint{v, publishedGeneration}
	}
	return result, err
}

func (b *Bucket) Put(ctx context.Context, p principal, id volume.ObjectID, data []byte, opt volume.Options) (volume.Info, error) {
	return b.PutReader(ctx, p, id, bytes.NewBuffer(data), uint64(len(data)), opt)
}
func (b *Bucket) PutReader(ctx context.Context, p principal, id volume.ObjectID, src io.Reader, length uint64, opt volume.Options) (volume.Info, error) {
	r, err := b.mutate(ctx, p, id, 0x0102, 0, length, src, nil, opt)
	return r.Info, err
}
func (b *Bucket) PutRange(ctx context.Context, p principal, id volume.ObjectID, offset uint64, data []byte, opt volume.Options) (volume.Info, error) {
	r, err := b.mutate(ctx, p, id, 0x0103, offset, uint64(len(data)), bytes.NewBuffer(data), nil, opt)
	return r.Info, err
}
func (b *Bucket) Append(ctx context.Context, p principal, id volume.ObjectID, data []byte, opt volume.Options) (volume.Result, error) {
	return b.AppendReader(ctx, p, id, bytes.NewBuffer(data), uint64(len(data)), opt)
}
func (b *Bucket) AppendReader(ctx context.Context, p principal, id volume.ObjectID, src io.Reader, length uint64, opt volume.Options) (volume.Result, error) {
	return b.mutate(ctx, p, id, 0x0104, 0, length, src, nil, opt)
}
func (b *Bucket) CAS(ctx context.Context, p principal, id volume.ObjectID, offset uint64, expected, replacement []byte, opt volume.Options) (volume.Info, error) {
	r, err := b.mutate(ctx, p, id, 0x0108, offset, uint64(len(replacement)), bytes.NewBuffer(replacement), expected, opt)
	return r.Info, err
}
func (b *Bucket) Trunc(ctx context.Context, p principal, id volume.ObjectID, length uint64, opt volume.Options) (volume.Info, error) {
	r, err := b.mutate(ctx, p, id, 0x0105, 0, length, nil, nil, opt)
	return r.Info, err
}

func (b *Bucket) Delete(ctx context.Context, p principal, id volume.ObjectID, opt volume.Options) error {
	_, err := b.mutate(ctx, p, id, 0x0106, 0, 0, nil, nil, opt)
	if err == nil && b.server.scopes != nil && !p.cowInternal {
		_, scoped := b.server.scopes.scopeBuckets.Load(client.ID(b.ID()))
		if view := b.server.currentSystem.Load(); scoped || view != nil && view.next != nil && view.next.bounds[client.ID(b.ID())][1] > 0 {
			return b.server.scopes.finishDelete(ctx, b.ID(), id)
		}
	}
	return err
}

type bucketContextReadSeeker struct {
	bucketContextReader
	seeker io.Seeker
}

func (r bucketContextReadSeeker) Seek(offset int64, whence int) (int64, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.seeker.Seek(offset, whence)
}

func (b *Bucket) PutRangeReader(ctx context.Context, p principal, id volume.ObjectID, offset uint64, src io.Reader, length uint64, opt volume.Options) (volume.Info, error) {
	r, err := b.mutate(ctx, p, id, 0x0103, offset, length, src, nil, opt)
	return r.Info, err
}
