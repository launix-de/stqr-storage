// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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
	if reserved != nil {
		// A private final allocation is already funded on this volume. Its own
		// claim lowers AdmissionFreePhysical, so ranking again can otherwise
		// alternate owners forever. Existing objects/receipts above still win.
		// Preference grants no placement authority: require the exact current
		// cohort and managed instance, class and active state. A later native
		// publication still validates the reservation and metadata/quota budget.
		eligible := false
		for _, v := range candidates {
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
	if buffer, ok := src.(*bytes.Buffer); ok {
		src = bytes.NewReader(buffer.Bytes())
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
		entry, known := s.placement.Load().lookup(client.ID(b.ID()), client.ObjectID(id))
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
	physicalOnly := parallelUsageUnbounded(b, p, id)
	// Account/bucket publication takes its matching identity W stripes.
	// Revalidate actor continuity and pruning absence under this exact mask.
	if err := s.validateReferenceMutation(ctx, p, id, b, publicationGuard); err != nil {
		return volume.Result{}, err
	}
	membership := b.membershipProof(b.storageDescription(), volume.Key{Bucket: b.ID(), Object: id}, opt.RequestID)
	membership.bind(admission)
	if trackLogical {
		physicalOnly = parallelUsageUnbounded(b, p, id)
		if !physicalOnly {
			var e error
			if b.storageDescription().PrefixOwnerID != "" {
				_, e = b.observedCOWLogicalUsage()
			} else {
				_, e = b.observedLogicalUsage()
			}
			if e != nil {
				return volume.Result{}, e
			}
		}
		if err := b.beginParallelUsage(physicalOnly); err != nil {
			return volume.Result{}, err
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
	if err := s.checkObjectAuthorityReady(volume.Key{Bucket: b.ID(), Object: id}); err != nil {
		return volume.Result{}, err
	}
	if err := s.checkObjectOwner(b.ID(), id); err != nil {
		return volume.Result{}, err
	}
	if err := s.checkObjectBinding(ctx, b.ID(), id); err != nil {
		return volume.Result{}, err
	}
	if s.scopes != nil {
		fenced, err := s.scopes.tryCodecFence(b.ID(), id)
		if err != nil {
			return volume.Result{}, err
		}
		if fenced {
			return volume.Result{}, fail(503, "PG codec generation is committing")
		}
	}
	if s.bucketFrozen(b.ID()) {
		return volume.Result{}, fail(503, "bucket quota/policy change is in progress")
	}
	var mutationRelease func()
	if s.scopes != nil {
		release, err := s.scopes.guardSnapshot(b.ID(), id)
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
		if mutationRelease != nil {
			mutationRelease()
			mutationRelease = nil
		}
		releaseReplicaWaitGuards()
		d.LocalVolumes = []string{v.Identity().VolumeID.String()}
		saved, e := s.buckets.Save(d, d.Revision)
		if errors.Is(e, ErrBucketConflict) {
			// Another first write (or admin edit) won the metadata cut after
			// we dropped admission. No object bytes were published here.
			// Replan against the current pin/ACL instead of failing healthy
			// concurrent creates or overwriting the winner's placement.
			return volume.Result{}, &objectAdmissionRestart{}
		}
		if e != nil {
			return volume.Result{}, fmt.Errorf("initial placement publication: %w", e)
		}
		d = saved.Describe()
		// Keep the exact pre/post publication cut while waiting: restarting the
		// outer mutation here would lose the already committed initial pin.
		for {
			err := b.rebindLogicalUsageAfterInitialPin(beforePin, d)
			var wait *usageAdmissionWait
			if !errors.As(err, &wait) {
				if err != nil {
					return volume.Result{}, err
				}
				break
			}
			if err = wait.wait(ctx); err != nil {
				return volume.Result{}, err
			}
		}
		return volume.Result{}, &objectAdmissionRestart{}
	}
	if !trackLogical && d.PrefixOwnerID != "" {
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
	if !trackLogical {
		if err := s.refreshQuotaProtectionForegroundLocked(v); err != nil {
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
	h, err := tryObjectHandle(v, false, false, publicationGuard)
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
		result, e = b.prepareReplicated(ctx, v, key, replicatedEntry, opcode, offset, length, src, expected, opt, publicationGuard)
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

		if (opcode == 0x0104 || opcode == 0x0108) && record.State == volume.ReplicaPrepared {
			pin, pinErr := v.PinReplicaRead(key, opt.RequestID, publicationGuard)
			if pinErr != nil {
				return result, pinErr
			}
			defer pin.Close()
			metadata, ok := s.reserveOperationMemory(ctx, pin.ExtentCount()*128+1024)
			if !ok {
				return result, client.ErrWouldBlock
			}
			defer metadata.Release()
			stream, streamErr := newCowStream(&cowSnapshot{Info: pin.Info(), Extents: pin.Extents(), Data: pin})
			if streamErr != nil {
				return result, streamErr
			}
			header.Opcode, header.OwnerOperation = 1, replicaOpcode(opcode)
			header.Offset, header.Length = 0, uint64(stream.length)
			info := record.Request.Result.Info
			header.Snapshot = &info
			header.Expected = nil
			header.Options.ExpectedLength, header.Options.Compare = nil, nil
			header.Options.CompareOffset, header.Options.CreateOnly, header.Options.WholeObject = 0, false, false
			src = stream
		}
		releaseResult := !retainResult && s.referenceCapableReplicas(replicatedEntry)
		if record.State == volume.ReplicaPublished {
			quotaOutcome = nil
			if retained {
				s.finishPendingMutationQuota(opt.RequestID, key, record.Request.Result.Info, nil)
			}
			if !releaseResult {
				return result, nil
			}
			if mutationRelease != nil {
				mutationRelease()
				mutationRelease = nil
			}
			releaseReplicaWaitGuards()
			return result, b.releaseCompletedResult(ctx, v, replicatedEntry, header)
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
			if e = s.replicas.preparePeers(ctx, replicatedEntry, header, src.(io.ReadSeeker)); e != nil {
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
			h, e = tryObjectHandle(v, true, false, publicationGuard)
			if e == nil {
				e = h.DecideReplica(opt.RequestID, record.Binding)
				h.Close()
			}
			releaseReplicaWaitGuards()
			if e != nil {
				return result, e
			}
		}
		if e = s.replicas.commitPeers(ctx, replicatedEntry, header); e != nil {
			return result, fail(503, "commit is waiting for required replicas: "+e.Error())
		}
		if err := reacquireReplicaPublicationGuards(); err != nil {
			return result, err
		}

		if s.forceFrozen() {
			return result, fail(503, "replica publication is frozen for explicit exclusion")
		}
		h, e = tryObjectHandle(v, true, false, publicationGuard)
		if e != nil {
			return result, e
		}
		defer h.Close()
		current, _, statusErr := h.ReplicaStatus(opt.RequestID)
		if statusErr != nil {
			return result, statusErr
		}
		s.noteBucketUsagePublication(key.Bucket)
		result, e = h.PublishReplicaWithOptions(opt.RequestID, record.Binding, opt)
		if e == nil {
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
			h.Close()
			releaseReplicaWaitGuards()
			e = b.releaseCompletedResult(ctx, v, replicatedEntry, header)
		}
		return result, e
	}
	durableAck := !opt.Accepted && payloadLength <= 1<<20
	if durableAck {
		opt.Accepted = true
	}
	// Quota inspection, native publication and subscription registration share
	// one object cut. Handle no longer retains the volume mutex between calls.
	// Include the retry identity in this ONE set to deduplicate stripe collisions.
	var publishedGeneration uint64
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
			if !s.scopes.mu.TryLock() {
				// DELETE is already published: do not wait under its stripes or
				// replay it. Retaining the tombstone is safe optional housekeeping.
				moving = true
			} else {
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
		}
		// The current object/range admission excludes a competing snapshot
		// until this local deletion completes. Unknown movement retains the marker.
		if !moving {
			if opt.Accepted {
				_, err = h.PurgeAcceptedWithOptions(key, opt)
			} else {
				err = h.PurgeWithOptions(key, opt)
			}
		}
	}
	if mutationPublished && opt.Accepted {
		// Include accepted tombstone reclamation in the same connection fence;
		// recording the generation before housekeeping could ACK an older cut.
		generation, gerr := h.Generation()
		if gerr != nil {
			return result, &volume.PublicationError{Cause: gerr}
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
	// Settle this exact operation after all native publication/cleanup callbacks;
	// other operations may already own distinct tickets on the same volume.
	closeMutationHandle()
	if mutationPublished && err != nil {
		// Optional tombstone reclamation may fail after DELETE succeeded. Its
		// prepublication retry certificate cannot undo the earlier publication.
		return result, &volume.PublicationError{Cause: err}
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
