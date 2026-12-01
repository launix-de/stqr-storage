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

// Bucket object operations own authorization, lifecycle, codec and admission.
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
	b.mu.RLock()
	maintenance := b.maintenance
	b.mu.RUnlock()
	if p.connection != nil && p.connection.lease.Load() != nil && !b.leaseAllows(p.connection) {
		return BucketDescription{}, ErrBucketForbidden
	}
	if maintenance != nil && (p.connection != maintenance && !b.leaseAllows(p.connection) || permission != BucketRead && permission != BucketDelete && permission != BucketWrite) {
		return BucketDescription{}, fail(503, "bucket is under exclusive maintenance")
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
	if err != nil || user.ID != p.User.ID || user.Disabled || (user.Role != "ADMIN" && user.Role != "USER") || !constantEqual(user.PasswordHash, p.User.PasswordHash) {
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
func (b *Bucket) localVolumes() []*volume.Volume { return b.volumesFor(b.storageDescription()) }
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
func bucketCodec(policy BucketPolicy) volume.Compression {
	switch policy.Compression {
	case "gzip":
		return volume.Gzip
	case "lz4":
		return volume.LZ4
	case "xz":
		return volume.XZ
	}
	return volume.Raw
}
func bucketLocalPolicy(p BucketPolicy) error {
	return nil
}
func (b *Bucket) selectVolume(d BucketDescription, key volume.Key, request volume.ID, create bool) (*volume.Volume, volume.Info, bool, error) {
	return b.selectVolumeProof(d, key, request, create, nil)
}
func (b *Bucket) selectVolumeProof(d BucketDescription, key volume.Key, request volume.ID, create bool, proof *cohortMembershipProof) (*volume.Volume, volume.Info, bool, error) {
	return b.selectVolumeProofMode(d, key, request, create, proof, false)
}
func (b *Bucket) selectVolumeProofTry(d BucketDescription, key volume.Key, request volume.ID, create bool, proof *cohortMembershipProof) (*volume.Volume, volume.Info, bool, error) {
	return b.selectVolumeProofMode(d, key, request, create, proof, true)
}
func (b *Bucket) selectVolumeProofMode(d BucketDescription, key volume.Key, request volume.ID, create bool, proof *cohortMembershipProof, nonblocking bool) (*volume.Volume, volume.Info, bool, error) {
	openRead := func(v *volume.Volume) (*volume.Handle, error) {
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
	// Keep ALL eligible stores for new-create capacity ranking. A negative key
	// proof suppresses only the existing-object/receipt probe, never capacity.
	candidates := volumes[:0]
	for _, v := range volumes {
		candidates = append(candidates, v)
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
		if request != (volume.ID{}) {
			result, ok, e := h.OperationStatus(request)
			if e != nil {
				h.Close()
				return nil, latest, false, e
			}
			if ok {
				h.Close()
				return v, result.Info, true, nil
			}
			prepared, known, e := h.ReplicaStatus(request)
			if e != nil {
				h.Close()
				return nil, latest, false, e
			}
			if known {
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
		if err == nil && b.server.controller != nil {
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
	var target *volume.Volume
	var bestFree uint64
	for _, v := range candidates {
		allocatable := true
		if b.server.controller != nil {
			b.server.mu.RLock()
			managed := b.server.volumes[v.Identity().VolumeID.String()]
			allocatable = managed != nil && managed.config.State == "active"
			b.server.mu.RUnlock()
		}
		if !allocatable || !class.Allows(v.Identity().Class) {
			continue
		}
		var stats volume.Stats
		var state volume.State
		var capacityErr error
		if nonblocking {
			stats, state, capacityErr = v.TryCapacityStats()
		} else {
			stats = v.Stats()
			state = v.State()
		}
		if errors.Is(capacityErr, volume.ErrBusy) {
			return nil, latest, false, &metadataAdmissionWait{v}
		}
		if capacityErr != nil {
			return nil, latest, false, capacityErr
		}
		if state == volume.Active {
			free := stats.AdmissionFreePhysical
			if target == nil || free > bestFree {
				target, bestFree = v, free
			}
		}
	}
	if target == nil {
		return nil, latest, false, volume.ErrFull
	}
	return target, latest, false, nil
}

// logicalUsage counts each locally authoritative live object once, regardless
// of interrupted copies or staged incoming handoffs. Pagination bounds memory
// even when the index cache cannot hold the bucket's complete object set.
// Callers serialize quota decisions with the local mutation/admin lock.
func (b *Bucket) scanLogicalUsage() (uint64, error) {
	// Only explicit bootstrap/admin callers reach this function. Refresh a
	// changed ownership predicate before consulting its maintained counters;
	// normal observedLogicalUsage must never start that reconstruction.
	for _, v := range b.server.quotaVolumes() {
		if err := b.server.refreshQuotaOwnership(v); err != nil {
			return 0, err
		}
	}
	if used, exact, err := b.pinnedLogicalUsage(); exact || err != nil {
		return used, err
	}
	return b.scanLogicalObjectUsage()
}

func (b *Bucket) scanLogicalObjectUsage() (uint64, error) {
	return b.scanLogicalObjectUsageContext(context.Background())
}
func (b *Bucket) scanLogicalObjectUsageContext(ctx context.Context) (uint64, error) {
	var total uint64
	description := b.Describe()
	var after *volume.ObjectID
	for {
		records, next, more, err := b.scan(ctx, description, after, 128)
		if err != nil {
			return 0, err
		}
		for _, record := range records {
			if math.MaxUint64-total < record.Info.Length {
				return 0, volume.ErrRange
			}
			total += record.Info.Length
		}
		if !more {
			return total, nil
		}
		after = &next
		// Yield between bounded pages, allowing queued foreground work to run.
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}
func (b *Bucket) Get(ctx context.Context, p principal, id volume.ObjectID) ([]byte, volume.Info, error) {
	return b.GetRange(ctx, p, id, 0, math.MaxUint64)
}
func (b *Bucket) getRange(ctx context.Context, p principal, id volume.ObjectID, offset, length uint64) ([]byte, volume.Info, error) {
	if err := ctx.Err(); err != nil {
		return nil, volume.Info{}, err
	}
	v, h, d, prior, err := b.openSelectedRead(ctx, p, id)
	if err != nil {
		if errors.Is(err, volume.ErrNotFound) && len(d.ClonePeers) > 0 {
			var data bytes.Buffer
			info, _, e := b.cowCopyTo(withoutMembershipRead(ctx), id, offset, min(length, uint64(volume.MaxBufferedRead)+1), &data, nil)
			if data.Len() > volume.MaxBufferedRead {
				return nil, info, volume.ErrRange
			}
			return data.Bytes(), info, e
		}
		return nil, volume.Info{}, b.absenceError(id, prior, err)
	}
	b.server.ioPriority.users.Add(1)
	defer b.server.ioPriority.users.Add(-1)
	defer h.Close()
	if err := b.server.checkObjectBinding(ctx, b.ID(), id, true); err != nil {
		return nil, volume.Info{}, err
	}
	data, info, err := h.GetRange(volume.Key{Bucket: b.ID(), Object: id}, offset, length)
	if err == nil {
		generation, _ := h.Generation()
		touchConnectionVolume(ctx, v, generation)
	}
	return data, info, err
}

// CopyTo captures a bounded local snapshot before invoking the caller writer.
// A stalled client cannot hold a volume handle through network backpressure.
func (b *Bucket) CopyTo(ctx context.Context, p principal, id volume.ObjectID, offset, length uint64, dst io.Writer) (volume.Info, uint64, error) {
	file, err := s3Temp("stqr-bucket-read-*")
	if err != nil {
		return volume.Info{}, 0, err
	}
	defer file.Close()
	info, n, err := b.copyToChecked(ctx, p, id, offset, length, &objectBudgetWriter{dst: file, remaining: maxObjectStagingBytes}, nil)
	if err != nil {
		return info, 0, err
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return info, 0, err
	}
	copied, err := io.CopyN(bucketContextWriter{ctx: ctx, w: dst}, file, int64(n))
	return info, uint64(copied), err
}

// Check while holding the same native read handle that copies the data.
func (b *Bucket) copyToCheckedUnmetered(ctx context.Context, p principal, id volume.ObjectID, offset, length uint64, dst io.Writer, condition *volume.Options) (volume.Info, uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return volume.Info{}, 0, err
	}
	key := volume.Key{Bucket: b.ID(), Object: id}
	v, h, d, prior, err := b.openSelectedRead(ctx, p, id)
	if err != nil {
		if errors.Is(err, volume.ErrNotFound) && len(d.ClonePeers) > 0 {
			return b.cowCopyTo(withoutMembershipRead(ctx), id, offset, length, dst, condition)
		}
		return volume.Info{}, 0, b.absenceError(id, prior, err)
	}
	b.server.ioPriority.users.Add(1)
	defer b.server.ioPriority.users.Add(-1)
	defer h.Close()
	if err := b.server.checkObjectBinding(ctx, b.ID(), id, true); err != nil {
		return volume.Info{}, 0, err
	}
	info, err := h.Stat(key)
	if err != nil {
		return info, 0, err
	}
	if g, e := h.Generation(); e == nil {
		touchConnectionVolume(ctx, v, g)
	}
	if condition != nil {
		if err := h.Check(key, *condition); err != nil {
			return info, 0, err
		}
	}
	n, err := h.CopyTo(key, offset, length, bucketContextWriter{ctx: ctx, w: dst})
	return info, n, err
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
	v, h, d, info, err := b.openSelectedReadPermission(ctx, p, id, permission)
	if err == nil && v != nil {
		info, err = h.Stat(volume.Key{Bucket: b.ID(), Object: id})
		if err == nil {
			generation, _ := h.Generation()
			touchConnectionVolume(ctx, v, generation)
		}
		h.Close()
	}
	if errors.Is(err, volume.ErrNotFound) && len(d.ClonePeers) > 0 {
		snapshot, e := b.server.cowLogicalSnapshot(withoutMembershipRead(ctx), b.ID(), id, true)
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
func (b *Bucket) mutateUnmetered(ctx context.Context, p principal, id volume.ObjectID, opcode uint16, offset, length uint64, src io.Reader, expected []byte, opt volume.Options) (volume.Result, error) {
	// This is a cooperative local-work budget, never a timer-driven unlock in
	// the middle of an atomic storage transaction. Caller IO was staged first.
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		result, err := b.mutateAttempt(ctx, p, id, opcode, offset, length, src, expected, opt)
		var exclusive *exclusiveMutationRetry
		if errors.As(err, &exclusive) {
			ctx = context.WithValue(ctx, exclusiveMutationKey{}, true)
			continue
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
			h, waitErr := b.server.waitUserMetadata(ctx, admission.volume)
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
	if bucketLocalReferenceRoot(id) && !referencePrincipalSupported(p) {
		return volume.Result{}, ErrBucketForbidden
	}
	if bucketLocalReferenceRoot(id) && !p.cowInternal && p.referenceAuth == nil {
		_, stamp, err := s.referenceAccountSnapshot(p)
		if err != nil {
			return volume.Result{}, err
		}
		p.referenceAuth = stamp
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
	var replicaRelease func()
	if s.replicas != nil {
		replicaRelease = s.replicas.lock(volume.Key{Bucket: b.ID(), Object: id})
		defer func() {
			if replicaRelease != nil {
				replicaRelease()
			}
		}()
	}
	// Only buffered publication keeps the quota slot under one uninterrupted
	// Volume write handle. Large legacy durable mutations can release that
	// lock inside their WAL fence and retain the exclusive fallback instead.
	requestRelease, requestErr := s.lockRequestID(ctx, opt.RequestID)
	if requestErr != nil {
		return volume.Result{}, requestErr
	}
	defer func() {
		if requestRelease != nil {
			requestRelease()
		}
	}()
	physicalOnly := opt.Accepted && parallelUsageUnbounded(b, p, id)
	parallel := (!parallelReferenceCoordination(b, p, id) || physicalOnly) && !parallelForcedExclusive(ctx) && (opt.Accepted || length <= 1<<20 && opcode != cowRestoreOpcode) && s.parallelMutationCandidate(b, p, id)
	lockObjectIO, unlockObjectIO := s.lockUserObjectIO, s.unlockUserObjectIO
	if parallel {
		lockObjectIO, unlockObjectIO = s.lockParallelUserObjectIO, s.unlockParallelUserObjectIO
	}
	lockObjectIO()
	opLocked := true
	defer func() {
		if opLocked {
			unlockObjectIO()
		}
	}()
	// Account deletion/publication takes exclusive node admission. Revalidate
	// reference actor continuity and any pruning absence proof while this exact
	// R/W admission remains held through the ordinary Volume CAS publication.
	if err := s.validateReferenceMutation(ctx, p, id, b); err != nil {
		return volume.Result{}, err
	}
	var membership *cohortMembershipProof
	if parallel {
		// Policy may have changed while acquiring admission. The physical-only
		// exception must be classified again under the lifetime barrier.
		physicalOnly = opt.Accepted && parallelUsageUnbounded(b, p, id)
		membership = b.membershipProof(b.storageDescription(), volume.Key{Bucket: b.ID(), Object: id}, opt.RequestID)
	}
	if parallel {
		if !s.parallelMutationReadyProof(b, p, id, membership) || !b.beginParallelUsage(physicalOnly) {
			return volume.Result{}, &exclusiveMutationRetry{}
		}
		defer b.endParallelUsage()
	}
	if b.underMaintenance() {
		if view := s.currentSystem.Load(); view != nil && len(view.manifest.Membership.Members) > 1 && s.leaseRecord(b) == nil {
			return volume.Result{}, fail(501, "exclusive maintenance cannot mutate after multi-node admission")
		}
	}
	if l := s.leaseRecord(b); l != nil && !l.Released && l.ReadOnly && !b.cowMaintenanceAllowed(ctx, p) {
		return volume.Result{}, ErrBucketForbidden
	}
	if b.underMaintenance() && p.connection != nil && p.connection.leaseReadOnly.Load() {
		return volume.Result{}, ErrBucketForbidden
	}
	if b.underMaintenance() && !b.cowMaintenanceAllowed(ctx, p) && opcode != 0x0108 && opcode != 0x0106 && (p.connection == nil || !p.connection.offlineCopy && !p.connection.objectLease.Load()) {
		return volume.Result{}, fail(409, "restricted maintenance permits only CAS and DELETE")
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
	// A deleting directed source must not acquire a late preimage behind its
	// rebase inventory cursor. Existing-record confirmations return before this
	// create-if-absent mutation path. Recheck under mutation admission so a
	// request prepared before the deletion intent cannot bypass the boundary.
	if opcode == cowRestoreOpcode && d.State == BucketDeleting {
		if _, rebase := s.cowDeletionRebasePlan(d); rebase {
			return volume.Result{}, fail(503, "COW deletion source cannot acquire new preimages")
		}
	}
	// Native byte comparisons require READ as well as WRITE. Revalidate after
	// taking the mutation lock; private frontend grants retain their S3 grant.
	if mutationComparesContent(opcode, opt) {
		if _, err := b.authorize(p, BucketRead); err != nil {
			return volume.Result{}, err
		}
	}
	if !p.cowInternal && !bucketLocalReferenceRoot(id) {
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
				return volume.Result{}, fail(503, "clone graph changed before mutation")
			}
		} else if len(d.ClonePeers) > 0 {
			return volume.Result{}, fail(503, "clone connection appeared before mutation")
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
	if err := s.checkObjectOwner(b.ID(), id); err != nil {
		return volume.Result{}, err
	}
	if err := s.checkObjectBinding(ctx, b.ID(), id); err != nil {
		return volume.Result{}, err
	}
	if s.scopes != nil && s.scopes.codecFence(b.ID(), id) {
		return volume.Result{}, fail(503, "PG codec generation is committing")
	}
	if s.bucketFrozen(b.ID()) {
		return volume.Result{}, fail(503, "bucket quota/policy change is in progress")
	}
	var mutationRelease func()
	if s.scopes != nil {
		release, err := s.scopes.guard(b.ID(), id)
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
		// A helper must not wait on its own range lease, object lock, or
		// foreground I/O counter while executing the already planned move.
		if mutationRelease != nil {
			mutationRelease()
			mutationRelease = nil
		}
		if opLocked {
			unlockObjectIO()
			opLocked = false
		}
		if requestRelease != nil {
			requestRelease()
			requestRelease = nil
		}
		if replicaRelease != nil {
			replicaRelease()
			replicaRelease = nil
		}
		if helped, err := s.scopes.stealSpace(ctx, b.ID(), failed); helped {
			return true, err
		}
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
	if s.controller == nil && d.DesiredPolicy != nil && bucketCodec(d.Policy) != bucketCodec(*d.DesiredPolicy) {
		return volume.Result{}, fail(503, "bucket codec conversion is in progress")
	}
	if opt.RequestID == (volume.ID{}) {
		return volume.Result{}, fail(400, "mutation request ID is required")
	}
	key := volume.Key{Bucket: b.ID(), Object: id}
	create := true
	if parallel && len(membership.volumes) > 1 {
		create = false
	}
	v, old, exists, err := b.selectVolumeProofTry(d, key, opt.RequestID, create, membership)
	if parallel && len(membership.volumes) > 1 && (errors.Is(err, volume.ErrNotFound) || err == nil && (!exists || len(membership.possible) != 1 || v != membership.possible[0])) {
		return volume.Result{}, &exclusiveMutationRetry{}
	}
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
		entry, known := s.placement.Load().lookup(client.ID(b.ID()), client.ObjectID(id))
		if known && d.DesiredPolicy != nil {
			if entry.PolicyVersion == d.DesiredPolicy.Version {
				d.Policy = *d.DesiredPolicy
			} else if s.requiredReplicas(*d.DesiredPolicy, s.currentSystem.Load().manifest.Membership) == 1 && bucketCodec(d.Policy) != bucketCodec(*d.DesiredPolicy) {
				return volume.Result{}, fail(503, "bucket codec conversion is in progress")
			}
		}
		if known && len(entry.Locations) > 1 {
			replicatedEntry = entry
		}
		// The committed map is the active write set. Missing target replicas
		// remain rebuild work; every mapped copy still participates in the
		// existing ALL-ACK protocol and the mapped primary remains mandatory.
		if known && len(entry.Locations) > 1 && d.Policy.StorageStrategy == "ram" {
			return volume.Result{}, fail(501, "RAM replica runtime restore is not implemented")
		}
	}
	// Persist the first local placement before acknowledging any object bytes.
	if len(d.LocalVolumes) == 0 && s.controller == nil {
		beforePin := d
		d.LocalVolumes = []string{v.Identity().VolumeID.String()}
		saved, e := s.buckets.Save(d, d.Revision)
		if e != nil {
			return volume.Result{}, e
		}
		d = saved.Describe()
		if err := b.rebindLogicalUsageAfterInitialPin(beforePin, d); err != nil {
			return volume.Result{}, err
		}
	}
	if !parallel && d.PrefixOwnerID != "" {
		// Cold bootstrap may hold usage.mu across an unavailable ancestor.
		// Never wait for it under node admission, and exclude bootstrap from
		// every admitted publisher, including legacy replica publication.
		if !b.usage.mu.TryLock() {
			return volume.Result{}, fail(503, "prefix logical usage bootstrap is busy")
		}
		if b.usage.bootstrapActive {
			b.usage.mu.Unlock()
			return volume.Result{}, fail(503, "prefix logical usage bootstrap is active")
		}
		b.usage.activeAdmissions++
		b.usage.mu.Unlock()
		defer b.endParallelUsage()
	}
	if !parallel {
		if err := s.refreshQuotaProtectionForegroundLocked(v); err != nil {
			return volume.Result{}, err
		}
		if err := s.ensureObjectAuthorityLocked(volume.Key{Bucket: b.ID(), Object: id}); err != nil {
			return volume.Result{}, err
		}
		if err := s.prepareParallelMutation(b, p, id); err != nil {
			return volume.Result{}, err
		}
	}
	// Cooperative clients keep filesystem lifetime outside the engine. Only
	// APPEND needs a durable replay result after a completed ordinary write.
	// Legacy clients retain their previous retry contract during upgrade.
	retainResult := opcode == 0x0104 || p.connection == nil || !p.connection.objectReferences.Load() || p.connection.frontendPermission != 0
	if id == volume.ObjectID(client.ObjectReferenceRootID()) {
		retainResult = false
	}
	// Inspect retry presence before applying current admission. The volume still
	// validates the complete original fingerprint; status alone is not a success.
	h, err := v.Open(false)
	if err != nil {
		return volume.Result{}, err
	}
	var retry volume.Result
	repeated := false
	if retainResult || len(replicatedEntry.Locations) > 1 {
		retry, repeated, err = h.OperationStatus(opt.RequestID)
	}
	if err == nil && len(replicatedEntry.Locations) > 1 && !repeated {
		prepared, exists, e := h.ReplicaStatus(opt.RequestID)
		if e != nil {
			err = e
		} else if exists {
			retry = prepared.Request.Result
			repeated = true
		}
	}
	h.Close()
	if err != nil {
		return volume.Result{}, err
	}
	codec := bucketCodec(d.Policy)
	if repeated {
		codec = retry.Info.Compression
	}
	opt.Compression = &codec
	var snapshotInfo *volume.Info
	if opcode == cowRestoreOpcode {
		restore := ctx.Value(cowRestoreKey{}).(cowRestore)
		restore.info.Compression = codec
		ctx = context.WithValue(ctx, cowRestoreKey{}, restore)
		snapshotInfo = &restore.info
	}

	if len(replicatedEntry.Locations) > 1 {
		// Capture an incoming stream once. The primary and every follower hash
		// the identical original operation; retries retain its APPEND offset.
		spool, e := newReplicaSpool(v.Identity().Class == volume.RAM)
		if e != nil {
			return volume.Result{}, e
		}
		defer spool.Close()
		if opcode != 0x0105 && opcode != 0x0106 && length > 0 {
			if _, e = io.CopyN(spool, bucketContextReader{ctx: ctx, r: src}, int64(length)); e != nil {
				return volume.Result{}, e
			}
		}
		if _, e = spool.Seek(0, io.SeekStart); e != nil {
			return volume.Result{}, e
		}
		src = spool
	}
	if !parallel && !p.cowInternal && !repeated && d.PrefixOwnerID != "" {
		next, e := nextMutationLength(opcode, offset, length, old, opt)
		if e != nil {
			return volume.Result{}, e
		}
		prior := old.Length
		if old.Deleted {
			prior = 0
		}
		if e = s.admitUserQuota(d, id, prior, next); e != nil {
			return volume.Result{}, e
		}
	}
	if !parallel && !p.cowInternal && !repeated && !d.Policy.Limits.Unlimited && d.Policy.Limits.Accounting == "logical" {
		oldLength := old.Length
		if old.Deleted {
			oldLength = 0
		}
		next := oldLength
		switch opcode {
		case cowRestoreOpcode:
			next = ctx.Value(cowRestoreKey{}).(cowRestore).info.Length
		case 0x0102:
			next = length
		case 0x0103:
			if length > math.MaxUint64-offset {
				return volume.Result{}, volume.ErrRange
			}
			next = max(next, offset+length)
		case 0x0104:
			if length > math.MaxUint64-next {
				return volume.Result{}, volume.ErrRange
			}
			next += length
		case 0x0105:
			next = length
		case 0x0106:
			next = 0
		case 0x0108:
			if opt.WholeObject {
				next = length
			} else {
				if length > math.MaxUint64-offset {
					return volume.Result{}, volume.ErrRange
				}
				next = max(next, offset+length)
			}
		}
		var usage uint64
		var e error
		if d.PrefixOwnerID != "" {
			usage, e = b.observedCOWLogicalUsage()
		} else {
			usage, e = b.observedLogicalUsage()
		}
		if e != nil {
			return volume.Result{}, e
		}
		if s.controller != nil {
			pending, e := s.pendingReplicaGrowth(b.ID())
			if e != nil {
				return volume.Result{}, e
			}
			usage = addCapacity(usage, pending)
		}
		limit := d.Policy.Limits.Absolute
		if s.controller != nil {
			limit, e = s.quotaAllowance(client.ID(b.ID()))
			if e != nil {
				return volume.Result{}, e
			}
		}
		if next > oldLength && (usage > limit || next-oldLength > limit-usage) {
			// Local committed usage is a lower bound on global usage. Once even
			// that lower bound cannot fit, borrowing can never make the write legal.
			if usage >= d.Policy.Limits.Absolute || next-oldLength > d.Policy.Limits.Absolute-usage {
				return volume.Result{}, &prepublicationQuotaFull{}
			}
			if s.quotas != nil && s.quotas.request(b.ID(), id, next-oldLength) {
				return volume.Result{}, fail(503, "waiting for bucket growth credits")
			}
			return volume.Result{}, &prepublicationQuotaFull{}
		}
	}
	if len(replicatedEntry.Locations) > 1 {
		result, e := b.prepareReplicated(ctx, v, key, replicatedEntry, opcode, offset, length, src, expected, opt)
		if e != nil {
			return result, e
		}
		h, e := v.Open(false)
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
		header := replicaHeader{Volume: v.Identity().VolumeID, Request: record.Request, Binding: record.Binding, Opcode: replicaOpcode(opcode), Offset: offset, Length: length, Expected: expected, Options: opt, Snapshot: snapshotInfo}
		releaseResult := !retainResult && s.referenceCapableReplicas(replicatedEntry)
		if record.State == volume.ReplicaPublished {
			if !releaseResult {
				return result, nil
			}
			if mutationRelease != nil {
				mutationRelease()
				mutationRelease = nil
			}
			unlockObjectIO()
			opLocked = false
			return result, b.releaseCompletedResult(ctx, v, replicatedEntry, header)
		}
		if mutationRelease != nil {
			mutationRelease()
			mutationRelease = nil
		}
		unlockObjectIO()
		opLocked = false
		if record.State == volume.ReplicaPrepared {
			if e = s.replicas.preparePeers(ctx, replicatedEntry, header, src.(io.ReadSeeker)); e != nil {
				if status := statusOf(e); status == 507 || status == 412 || status == 409 {
					return result, s.replicas.abortPrepared(ctx, v, replicatedEntry, record, uint16(status))
				}
				return result, fail(503, "waiting for required replicas: "+e.Error())
			}
			lockObjectIO()
			if s.forceFrozen() {
				unlockObjectIO()
				return result, fail(503, "replica decision is frozen for explicit exclusion")
			}
			h, e = v.Open(true)
			if e == nil {
				e = h.DecideReplica(opt.RequestID, record.Binding)
				h.Close()
			}
			unlockObjectIO()
			if e != nil {
				return result, e
			}
		}
		if e = s.replicas.commitPeers(ctx, replicatedEntry, header); e != nil {
			return result, fail(503, "commit is waiting for required replicas: "+e.Error())
		}
		lockObjectIO()
		opLocked = true
		if s.forceFrozen() {
			return result, fail(503, "replica publication is frozen for explicit exclusion")
		}
		h, e = v.Open(true)
		if e != nil {
			return result, e
		}
		defer h.Close()
		current, _, statusErr := h.ReplicaStatus(opt.RequestID)
		if statusErr != nil {
			return result, statusErr
		}
		s.noteBucketUsagePublication(key.Bucket)
		result, e = h.PublishReplica(opt.RequestID, record.Binding)
		if e == nil {
			if !p.cowInternal && current.State != volume.ReplicaPublished && s.objectSubscriptions.watched(key) {
				s.objectSubscriptions.publish(key, result.Info, h, v)
			}
			h.Close()
			if !s.applyUserQuotaReplicaPublication(b, current, result.Info) {
				b.usage.mu.Lock()
				b.usage.invalidate()
				b.usage.mu.Unlock()
			}
		}
		if e == nil && releaseResult {
			unlockObjectIO()
			opLocked = false
			e = b.releaseCompletedResult(ctx, v, replicatedEntry, header)
		}
		return result, e
	}
	durableAck := !opt.Accepted && payloadLength <= 1<<20
	if durableAck {
		opt.Accepted = true
	}
	var publishedGeneration uint64
	usageLocked := false
	if !parallel && d.PrefixOwnerID == "" {
		if !b.usage.mu.TryLock() {
			return volume.Result{}, fail(503, "bucket logical usage is busy")
		}
		usageLocked = true
		if b.usage.bootstrapActive {
			b.usage.mu.Unlock()
			return volume.Result{}, fail(503, "bucket logical usage bootstrap is active")
		}
	}
	defer func() {
		if usageLocked {
			b.usage.mu.Unlock()
		}
	}()
	var acquired bool
	if opt.Accepted {
		h, acquired, err = v.TryOpenBuffered()
	} else {
		h, acquired, err = v.TryOpen(true)
	}
	if err != nil {
		return volume.Result{}, err
	}
	if !acquired {
		// Retry after only the contended metadata lock, outside node admission.
		// CheckpointThrough(0) would additionally wait for physical I/O, even
		// when this accepted mutation can use the live fence's next overlay.
		return volume.Result{}, &metadataAdmissionWait{v}
	}
	var result volume.Result
	var ticket *mutationQuotaTicket
	quotaOutcome := error(volume.ErrRecovery)
	quotaOld := old.Length
	if old.Deleted {
		quotaOld = 0
	}
	closeMutationHandle := func() {
		if ticket != nil {
			next := result.Info.Length
			if opcode == 0x0106 || result.Info.Deleted {
				next = 0
			}
			s.finishMutationQuota(ticket, quotaOld, next, repeated, quotaOutcome, err)
			ticket = nil
		}
		h.Close()
	}
	defer closeMutationHandle()
	if parallel {
		// Re-read under the selected volume's write lock. A previous same-object
		// publisher may have completed since placement/precondition inspection.
		current, e := h.RecordInfo(key)
		if errors.Is(e, volume.ErrNotFound) {
			current = volume.Info{Deleted: true}
		} else if e != nil {
			return volume.Result{}, e
		}
		old = current
		quotaOld = old.Length
		if old.Deleted {
			quotaOld = 0
		}
		kind := mutationLogicalQuota
		if physicalOnly {
			kind = mutationPhysicalOnlyQuota
		}
		ticket, err = s.reserveMutationQuota(b, d, v.Identity().VolumeID, key, opcode, offset, length, old, repeated, opt, kind)
		if err != nil {
			return volume.Result{}, err
		}
	}
	if src != nil {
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
		err = h.Delete(key, opt)
	case 0x0108:
		result.Info, err = h.CASReader(key, offset, expected, src, length, opt)
	default:
		err = volume.ErrUnsupported
	}
	quotaOutcome = err
	mutationPublished := err == nil
	notify := mutationPublished && !p.cowInternal && !repeated && s.objectSubscriptions.watched(key)
	var notification volume.Info
	var notificationErr error
	if notify {
		// Capture DELETE metadata before optional physical index reclamation.
		notification, notificationErr = h.RecordInfo(key)
	}
	if err == nil && opcode == 0x0106 && !retainResult && !p.cowInternal && len(d.ClonePeers) == 0 && !b.lostRange(id) {
		moving := false
		if s.scopes != nil {
			s.scopes.mu.Lock()
			// Completed migration history is not a deletion dependency. Use
			// the replay-maintained active bucket index, as ordinary I/O does.
			for _, txn := range s.scopes.activeBucketLocked(b.ID()) {
				if s.scopes.active(txn) && txn.plan.Before.Bucket == client.ID(b.ID()) && txn.plan.contains(id) {
					moving = true
					break
				}
			}
			s.scopes.mu.Unlock()
		}
		// No copy/clone can still need this deletion marker. The node's
		// admission lock prevents a new handoff from starting in this gap.
		if !moving {
			if opt.Accepted {
				_, err = h.PurgeAccepted(key)
			} else {
				err = h.Purge(key)
			}
		}
	}
	if mutationPublished && opt.Accepted {
		// Include accepted tombstone reclamation in the same connection fence;
		// recording the generation before housekeeping could ACK an older cut.
		generation, gerr := h.Generation()
		if gerr != nil {
			return result, gerr
		}
		s.recordAccepted(b.ID(), v, generation)
		touchConnectionVolume(ctx, v, generation)
		publishedGeneration = generation
	}
	if notify {
		// Publish only after the receipt includes the final cleanup generation.
		if notificationErr == nil {
			s.objectSubscriptions.publish(key, notification, h, v)
		} else {
			s.objectSubscriptions.resyncWhere(func(k volume.Key) bool { return k == key })
		}
	}
	// Clear quota slots while still holding the write handle, before another
	// publisher on this volume can install its own ticket.
	closeMutationHandle()
	oldLength, newLength := old.Length, result.Info.Length
	if old.Deleted {
		oldLength = 0
	}
	if opcode == 0x0106 || result.Info.Deleted {
		newLength = 0
	}
	if !parallel && !p.cowInternal {
		if !usageLocked {
			b.usage.mu.Lock()
		}
		b.updateUsage(oldLength, newLength, repeated, err)
		if !usageLocked {
			b.usage.mu.Unlock()
		}
	}
	if usageLocked {
		b.usage.mu.Unlock()
		usageLocked = false
	}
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
	return b.PutReader(ctx, p, id, bytes.NewReader(data), uint64(len(data)), opt)
}
func (b *Bucket) PutReader(ctx context.Context, p principal, id volume.ObjectID, src io.Reader, length uint64, opt volume.Options) (volume.Info, error) {
	r, err := b.mutate(ctx, p, id, 0x0102, 0, length, src, nil, opt)
	return r.Info, err
}
func (b *Bucket) PutRange(ctx context.Context, p principal, id volume.ObjectID, offset uint64, data []byte, opt volume.Options) (volume.Info, error) {
	r, err := b.mutate(ctx, p, id, 0x0103, offset, uint64(len(data)), bytes.NewReader(data), nil, opt)
	return r.Info, err
}
func (b *Bucket) Append(ctx context.Context, p principal, id volume.ObjectID, data []byte, opt volume.Options) (volume.Result, error) {
	return b.AppendReader(ctx, p, id, bytes.NewReader(data), uint64(len(data)), opt)
}
func (b *Bucket) AppendReader(ctx context.Context, p principal, id volume.ObjectID, src io.Reader, length uint64, opt volume.Options) (volume.Result, error) {
	return b.mutate(ctx, p, id, 0x0104, 0, length, src, nil, opt)
}
func (b *Bucket) CAS(ctx context.Context, p principal, id volume.ObjectID, offset uint64, expected, replacement []byte, opt volume.Options) (volume.Info, error) {
	r, err := b.mutate(ctx, p, id, 0x0108, offset, uint64(len(replacement)), bytes.NewReader(replacement), expected, opt)
	return r.Info, err
}
func (b *Bucket) Trunc(ctx context.Context, p principal, id volume.ObjectID, length uint64, opt volume.Options) (volume.Info, error) {
	r, err := b.mutate(ctx, p, id, 0x0105, 0, length, nil, nil, opt)
	return r.Info, err
}
func (b *Bucket) Delete(ctx context.Context, p principal, id volume.ObjectID, opt volume.Options) error {
	_, err := b.mutate(ctx, p, id, 0x0106, 0, 0, nil, nil, opt)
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
