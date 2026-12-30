// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"fmt"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
)

// Volume is a local STQR store, backed by one file, raw device, or RAM device.
//
// Software contract:
//   - A volume belongs exclusively to one node. Callers must not share its
//     backing bytes with other processes/nodes. File constructors additionally
//     hold an exclusive OS lock; mounted Linux block devices are rejected.
//   - The private RWMutex protects metadata lookup, allocation and publication,
//     not a handle's idle lifetime or a consumer's data transfer. The single
//     process-wide stripe pool orders keyed operations; guarded APIs propagate
//     explicit capabilities instead of recursively acquiring the same stripe.
//     Operations commit independently; use PinRead for a stable multi-read cut.
//     Neither Volume nor Handle may be copied or reentered from callbacks.
//   - Linux files/devices use read-only, demand-paged mmap; private RAM devices
//     borrow their existing sparse pages. No eager preload or complete object
//     directory is required. Metadata caches remain bounded.
//     Unsupported backends retain bounded positioned reads.
//   - Borrowed read slices are read-only and valid only inside WithReadView's
//     callback. Explicit read pins retain mapping/immutable overlay lifetimes;
//     Grow, Rescan, Shrink and Close cannot unmap an active read pin. An
//     independently resized/truncated backing device violates exclusive ownership.
//   - Checkpoint I/O runs against a pinned, immutable accepted-write buffer
//     outside the metadata lock. Readers may continue; subsequent in-place
//     writers use a separate bounded overlay until the WAL space is reusable.
//   - Durable mutations/explicit Sync use ordered payload and redo WAL fences.
//     Accepted mutations never Sync, including on size/pressure/error paths.
//     They use final private addresses or bounded RAM and backpressure. Close
//     may retain an unsynced recovery witness but adds no durability guarantee.
//     RAM has the same visibility/atomicity, but no disk spill/restart durability.
//   - After an ambiguous I/O/flush failure the instance is fenced until reopened.
//     A retry with the same nonzero RequestID recovers its original result.
//
// Cluster placement, authentication, quotas across volumes, and UI are outside
// this package. They may reserve physical capacity and manage the lifecycle.
type Volume struct {
	addresses    atomic.Pointer[reservationWindow]
	checkedIndex *atomic.Bool
	// HDD allocation hints under mu. They confer no ownership and are
	// deliberately discarded on reopen. Every allocation checks the free tree.
	payloadNext, payloadEnd     uint64
	publishedRead               atomic.Pointer[publishedRead]
	receiptTreePresent          atomic.Bool
	readFailure                 atomic.Pointer[readFailure]
	lookupEpochs                readEpochs
	immutableMetadata           bool
	canonicalMetadataGeneration uint64
	nativeReserve               nativeReserveBook

	cacheCredit *memorybudget.Credit
	cacheBudget uint64

	operationGuard       *stripelock.Guard
	operationParentGuard *stripelock.Guard

	memoryBudget atomic.Pointer[memorybudget.Pool]

	pinnedLayers []*immutablePages

	readPins *readPins
	payloads *readPins

	retainedPageLimit int

	accountProgress            *accountingWarmProgress
	rangeBucketUsageGeneration uint64
	rangeBucketUsage           map[ID]BucketStorage
	rangeAccounting            *accountingRangeIndex
	rangeAccountingScope       uint64
	rangeAccountingLeases      map[uint64]accountingRangeLease
	identity                   atomic.Pointer[Identity]
	keyMembership              atomic.Pointer[keyMembership]
	keyMembershipEpoch         atomic.Uint64
	keyMembershipBuild         sync.Mutex
	deferred                   *deferredGroup
	fence                      *writeFence
	stageStore                 *dirtyStore
	durableGeneration          uint64
	restoredWriteback          WritebackFact
	writebackAccounting        []byte

	mu                 sync.RWMutex
	compacting         bool
	metadataLease      *metadataLease
	preparing          bool
	checkpointing      bool
	prepareCond        *sync.Cond
	accountWarm        sync.Mutex
	accountManaged     atomic.Bool
	accountReady       atomic.Bool
	accountEpoch       uint64
	accountCachePath   string
	accountUpgrade     *struct{ before, after [32]byte }
	accountOwnerKey    [32]byte
	accountOwnerKnown  bool
	accountMu          sync.Mutex
	accounting         map[ID]bucketAllocation
	owned              map[ID]bucketAllocation
	ownerStamp         any
	ownerFilter        func(Key, bool) bool
	admission          Admission
	compactAdmission   bool
	observer           func(StorageSnapshot)
	lowSpace           func()
	lowSpaceThreshold  uint64
	overlay            *transaction
	dev                VolumeIO
	sb                 Superblock
	cache              *objectCache
	nodes              *nodeCache
	failed             error
	closed             bool
	closing            bool
	maintenance        uint64
	mappingMaintenance uint64
	name               string
	state              State
	guaranteed         uint64
	inFlightReserved   uint64
	onClose            func()
	limit              uint64
}

type State uint8

const (
	Pending State = iota
	Active
	Draining
	Detached
	Failed
)

// New opens filename, creating and formatting it if absent or unformatted.
// sizeBytes is only needed for a new/empty file and is always bytes, not UI text.
// class applies on format; a valid existing header supplies its own size/class.
// A damaged journal under a valid header is never reformatted. A recognizable
// damaged header is rejected, rather than destroying previously owned storage.
// For RAM/RAMCache filename is a label and no filesystem file is created.
// The node owns the returned Volume exclusively until Close.
func New(filename string, sizeBytes int64, class Class) (*Volume, error) {
	if !class.valid() {
		return nil, ErrRange
	}
	if class == RAM || class == RAMCache {
		n, e := alignedSize(sizeBytes)
		if e != nil {
			return nil, e
		}
		m, e := NewMemory(n)
		if e != nil {
			return nil, e
		}
		v, e := Format(m, FormatOptions{Class: class})
		if e != nil {
			m.Close()
			return nil, e
		}
		v.name = filename
		return v, nil
	}
	d, e := OpenFile(filename)
	if errors.Is(e, os.ErrNotExist) {
		n, err := alignedSize(sizeBytes)
		if err != nil {
			return nil, err
		}
		sizeBytes = n
		d, e = CreateFile(filename, sizeBytes)
	}
	if e != nil {
		return nil, e
	}
	if d.size < MinVolumeSize && sizeBytes > 0 {
		prefix := make([]byte, 4)
		_, _ = d.file.ReadAt(prefix, 0)
		if string(prefix) == "STQR" {
			d.Close()
			return nil, ErrCorrupt
		}
		st, err := d.file.Stat()
		if err != nil || !st.Mode().IsRegular() {
			d.Close()
			if err != nil {
				return nil, err
			}
			return nil, ErrRange
		}
		n, err := alignedSize(sizeBytes)
		if err == nil {
			err = d.file.Truncate(n)
		}
		if err == nil {
			err = d.file.Sync()
		}
		if err != nil {
			d.Close()
			return nil, err
		}
		if err = d.remap(n); err != nil {
			d.Close()
			return nil, err
		}
	}
	v, e := Open(d, OpenOptions{})
	if errors.Is(e, ErrUnformatted) {
		v, e = Format(d, FormatOptions{Class: class})
	}
	if e != nil {
		d.Close()
		return nil, e
	}
	return v, nil
}

// NewRAM creates a bounded, volatile volume. Every call starts empty.
func NewRAM(sizeBytes int64) (*Volume, error) { return New("", sizeBytes, RAM) }

func Format(dev VolumeIO, o FormatOptions) (*Volume, error) {
	if a, ok := dev.(interface{ Alignment() uint32 }); ok {
		n := a.Alignment()
		if n == 0 || n > PageSize || PageSize%n != 0 {
			return nil, ErrUnsupported
		}
	}
	size, e := dev.Size()
	if e != nil {
		return nil, e
	}
	if size < MinVolumeSize || !o.Class.valid() {
		return nil, ErrRange
	}
	if o.VolumeID == (ID{}) {
		o.VolumeID, e = NewID()
		if e != nil {
			return nil, e
		}
	}
	s := Superblock{Identity: Identity{o.ClusterID, o.NodeID, o.VolumeID, o.Class, uint64(size)}, Format: FormatVersion, Generation: 1, ObjectRoot: treeStart, FreeRoot: treeStart + PageSize, FreeBytes: uint64(size) - dataStart, MetadataBytes: 6 * PageSize}
	b, e := s.MarshalBinary()
	if e != nil {
		return nil, e
	}
	if e = writeFullAt(dev, make([]byte, dataStart), 0); e != nil {
		return nil, e
	}
	for i := 0; i < 2; i++ {
		if e = writeFullAt(dev, b, uint64(i*PageSize)); e != nil {
			return nil, e
		}
	}
	if e = writeFullAt(dev, encodeNode(treeNode{kind: treeObjects}, o.VolumeID, 1), s.ObjectRoot); e != nil {
		return nil, e
	}
	if e = writeFullAt(dev, encodeNode(treeNode{kind: treeFree, entries: []treeEntry{{key: spaceKey(dataStart), value: s.FreeBytes}}}, o.VolumeID, 1), s.FreeRoot); e != nil {
		return nil, e
	}
	if e = dev.Sync(); e != nil {
		return nil, e
	}
	v := newVolume(dev, s, OpenOptions{})
	v.checkedIndex.Store(true)
	return v, nil
}
func newVolume(dev VolumeIO, s Superblock, o OpenOptions) *Volume {
	if _, ok := dev.(*meteredIO); !ok {
		dev = &meteredIO{VolumeIO: dev}
	}
	v := &Volume{checkedIndex: new(atomic.Bool), readPins: &readPins{}, payloads: &readPins{}, dev: dev, sb: s, durableGeneration: s.Generation, limit: s.Identity.Size, cache: newCache(o.CacheEntries, o.CacheBytes), nodes: newNodeCache(o.CacheEntries, o.CacheBytes), state: Active}
	if file, ok := dev.(*meteredIO).VolumeIO.(*FileIO); ok {
		v.name = file.file.Name()
	}
	v.receiptTreePresent.Store(s.ReceiptRoot != 0)
	v.publishIdentity()
	p, _ := v.newPublishedRead()
	v.publishRead(p)
	return v
}
func Open(dev VolumeIO, o OpenOptions) (*Volume, error) {
	if a, ok := dev.(interface{ Alignment() uint32 }); ok {
		n := a.Alignment()
		if n == 0 || n > PageSize || PageSize%n != 0 {
			return nil, ErrUnsupported
		}
	}
	s, e := loadSuperblocks(dev)
	if e != nil {
		return nil, e
	}
	size, e := dev.Size()
	if e != nil {
		return nil, e
	}
	if size < 0 || uint64(size) < s.Identity.Size {
		return nil, ErrIdentity
	}
	s, e = recoverWAL(dev, s)
	if e != nil {
		return nil, e
	}
	// A torn newer root must have a committed redo anchor. Do not silently
	// roll back an acknowledged generation if both durable copies are damaged.
	var prior Superblock
	for slot := 0; slot < 2; slot++ {
		raw := make([]byte, PageSize)
		if err := readFullAt(dev, raw, uint64(slot*PageSize)); err != nil {
			return nil, err
		}
		if s.Format == FormatVersion && uint64(slot) != s.Generation%2 && (diskOrder.Uint16(raw[8:]) == 6 || diskOrder.Uint16(raw[8:]) == 7 || diskOrder.Uint16(raw[8:]) == 8) {
			// Reuse the redundant header read already needed for torn-write detection.
			if old, err := DecodeSuperblock(raw); err == nil {
				prior = old
			}
		}
		if string(raw[:8]) == "STQRVOL2" && checksum(raw[:PageSize-4]) != diskOrder.Uint32(raw[PageSize-4:]) && diskOrder.Uint64(raw[72:]) > s.Generation {
			return nil, ErrCorrupt
		}
	}

	if o.ClusterID != (ID{}) && o.ClusterID != s.Identity.ClusterID || o.NodeID != (ID{}) && o.NodeID != s.Identity.NodeID || o.VolumeID != (ID{}) && o.VolumeID != s.Identity.VolumeID {
		return nil, ErrIdentity
	}
	v := newVolume(dev, s, o)
	v.rememberAccountingUpgrade(prior)
	// Optional state cannot hide a failure that canonical Open would reject.
	// Validate these roots before an accepted overlay can replace their pages.
	if _, e = v.node(s.ObjectRoot); e != nil {
		return nil, e
	}
	if _, e = v.node(s.FreeRoot); e != nil {
		return nil, e
	}
	if s.ReceiptRoot != 0 {
		n, err := v.node(s.ReceiptRoot)
		if err != nil || n.kind != treeReceipts {
			return nil, ErrCorrupt
		}
	}
	if s.OutcomeRoot != 0 {
		n, err := v.node(s.OutcomeRoot)
		if err != nil || n.kind != treeOutcomes {
			return nil, ErrCorrupt
		}
	}
	v.restoreOptionalWriteback()
	v.receiptTreePresent.Store(v.sb.ReceiptRoot != 0)
	if _, e = v.node(v.sb.ObjectRoot); e != nil {
		return nil, e
	}
	if _, e = v.node(v.sb.FreeRoot); e != nil {
		return nil, e
	}
	if v.sb.Moving {
		v.mu.Lock()
		e = v.resumeMoveLocked()
		v.mu.Unlock()
		if e != nil {
			return nil, e
		}
	}
	p, err := v.newPublishedRead()
	if err != nil {
		return nil, err
	}
	v.publishRead(p)
	if v.sb.Format < FormatVersion || v.sb.UpgradePending {
		if err := v.upgradeFormat(); err != nil {
			// A full legacy volume may have no page for the receipt tree.
			// Keep both old and already migrated receipts readable and resume
			// the in-place upgrade after space becomes available.
			if errors.Is(err, ErrFull) && v.sb.UpgradePending {
				return v, nil
			}
			return nil, err
		}
	}
	if e = v.checkMount(); e != nil {
		return nil, e
	}
	return v, nil
}
func (v *Volume) publish(s Superblock) error {
	if err := v.flushDeferred(); err != nil {
		return err
	}
	t := v.transaction()
	t.sb = s
	return t.commit(false)
}
func (v *Volume) check(write bool) error {
	if write && !v.AccountingReady() {
		return ErrAccountingNotReady
	}
	// A checkpoint pins the visible write buffer, not the metadata mutex.
	// Writers wait without excluding readers until the in-place WAL is safe
	// to reuse. No second object revision or alternate object ID is created.
	for write && v.checkpointing {
		v.prepareCond.Wait()
	}
	if write && (v.preparing || v.sb.Moving) {
		return ErrBusy
	}
	if v.closed || v.closing {
		return ErrClosed
	}
	if v.failed != nil {
		// Keep the capacity/I/O cause discoverable while retaining the recovery fence.
		return fmt.Errorf("%w: %w", ErrRecovery, v.failed)
	}
	if write && v.state == Draining {
		return ErrDraining
	}
	if v.state == Detached || v.state == Failed {
		return ErrClosed
	}
	return v.backingError()
}
func (v *Volume) write(b []byte, off uint64) error {
	if v.stageStore != nil {
		return v.stageWrite(b, off)
	}
	// Allocation must never implicitly drop the metadata lock to flush a
	// newer visible overlay after its caller has built a mutable plan.
	if v.deferred != nil || v.checkpointing {
		return ErrBusy
	}
	return v.rawWrite(b, off)
}
func (v *Volume) rawWrite(b []byte, off uint64) error {
	if e := v.writeAroundPins(b, off); e != nil {
		if errors.Is(e, ErrWritebackPressure) {
			return e
		}
		v.invalidateKeyMembership()
		v.failed = e
		v.readFailure.Store(&readFailure{fmt.Errorf("%w: %w", ErrRecovery, e)})
		if errors.Is(e, syscall.ENOSPC) || errors.Is(e, syscall.EDQUOT) || errors.Is(e, ErrFull) {
			return fmt.Errorf("%w: %w: %v", ErrRecovery, ErrFull, e)
		}
		return fmt.Errorf("%w: %v", ErrRecovery, e)
	}
	return nil
}
func (v *Volume) sync() error {
	if v.deferred != nil {
		// The checkpoint already confirms the final header. A fifth Sync
		// adds no durability and would hold the metadata lock again.
		return v.flushDeferred()
	}
	return v.syncVisible()
}
func (v *Volume) rawSync() error {
	if e := v.dev.Sync(); e != nil {
		v.invalidateKeyMembership()
		v.failed = e
		v.readFailure.Store(&readFailure{fmt.Errorf("%w: %w", ErrRecovery, e)})
		if errors.Is(e, syscall.ENOSPC) || errors.Is(e, syscall.EDQUOT) || errors.Is(e, ErrFull) {
			return fmt.Errorf("%w: %w: %v", ErrRecovery, ErrFull, e)
		}
		return fmt.Errorf("%w: %v", ErrRecovery, e)
	}
	return nil
}
func (v *Volume) Bind(cluster, node ID) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if e := v.check(true); e != nil {
		return e
	}
	if cluster == (ID{}) || node == (ID{}) {
		return ErrRange
	}
	s := v.sb
	if (s.Identity.NodeID != (ID{}) && s.Identity.NodeID != node) || (s.Identity.ClusterID != (ID{}) && s.Identity.ClusterID != cluster) {
		return ErrIdentity
	}
	s.Identity.NodeID = node
	s.Identity.ClusterID = cluster
	s.Generation++
	return v.publish(s)
}
func (v *Volume) Sync() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if e := v.check(false); e != nil {
		return e
	}
	return v.syncVisible()
}
func (v *Volume) Close() error {
	_, err := v.CloseWithWritebackToken(ID{})
	return err
}

// CloseWithWritebackToken submits one accepted cut to ordinary OS writeback.
// Complete reports recoverable coverage, never confirmed durability. The opaque
// token belongs to the caller; the volume does not interpret node epochs.
func (v *Volume) CloseWithWritebackToken(token ID) (WritebackFact, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return WritebackFact{}, nil
	}
	v.invalidateKeyMembership()
	v.closing = true
	v.readFailure.Store(&readFailure{ErrClosed})
	v.retirePublishedRead()
	v.waitLookupEpochsLocked()
	v.waitReadPinsLocked()
	for v.preparing || v.checkpointing {
		v.prepareCond.Wait()
	}
	if v.closed {
		return WritebackFact{}, nil
	}
	// Ordinary writeback never confirms durability or overwrites canonical
	// protected pages. Failure leaves the strict checkpoint available.
	fact, writebackErr := v.writeOptionalWriteback(token)
	if writebackErr == nil {
		writebackErr = v.markClosed(fact)
	}
	if v.deferred != nil {
		v.deferred.store.close()
	}
	if v.stageStore != nil {
		v.stageStore.close()
	}
	_ = v.saveAccountingCacheLocked()
	v.accountProgress = nil
	v.closed = true
	v.retirePublishedRead()
	v.cache.clear()
	v.nodes.clear()
	if v.cacheCredit != nil {
		v.cacheCredit.Release()
		v.cacheCredit = nil
	}
	v.state = Detached
	e := v.dev.Close()
	v.deferred, v.stageStore = nil, nil
	if v.onClose != nil {
		v.onClose()
	}
	return fact, errors.Join(writebackErr, e)
}

// SetGuaranteedReserve protects aggregate physical capacity for bucket guarantees.
// The counter is volatile and must be restored from committed allocation metadata
// before accepting writes after reopen. Mutations consume only their explicitly
// granted GuaranteedAllowance; the owner accounts that exact physical decrease.
func (v *Volume) SetGuaranteedReserve(n uint64) error {
	// Reinstalling an unchanged reserve needs only shared admission. Preserve
	// the ordinary failure/capacity checks even for an unchanged zero value.
	v.mu.RLock()
	if v.guaranteed == n {
		err := v.check(false)
		if err == nil {
			if !v.reserveFitsLocked(n, v.inFlightReserved) {
				err = ErrFull
			}
		}
		v.mu.RUnlock()
		return err
	}
	v.mu.RUnlock()
	v.mu.Lock()
	defer v.mu.Unlock()
	if e := v.check(false); e != nil {
		return e
	}
	if !v.reserveFitsLocked(n, v.inFlightReserved) {
		return ErrFull
	}
	v.guaranteed = n
	return nil
}

// SetInFlightReserve protects physical bytes for trusted in-progress imports.
// This counter is volatile: its owner must reconstruct it from its durable
// plans before exposing the volume after reopening. It is separate from bucket
// guarantees; an import may consume only its explicitly granted allowance.
func (v *Volume) SetInFlightReserve(n uint64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.check(false); err != nil {
		return err
	}
	if !v.reserveFitsLocked(v.guaranteed, n) {
		return ErrFull
	}
	v.inFlightReserved = n
	return nil
}
func (v *Volume) Stats() Stats {
	v.mu.RLock()
	defer v.mu.RUnlock()
	s := v.sb
	pending := v.nativeReserve.snapshot()
	admit := v.admissionFreeWithPendingLocked(pending)
	return Stats{IO: v.ioStatsLocked(), Identity: s.Identity, Generation: s.Generation, Objects: s.Objects, LogicalBytes: s.LogicalBytes, CapacityPhysical: s.Identity.Size, AllocatedPhysical: s.MetadataBytes + s.PayloadBytes, MetadataPhysical: s.MetadataBytes, DataPhysical: s.PayloadBytes, ArenaUnusedPhysical: s.ArenaUnused, OperatingReservePhysical: scratchPages*PageSize + v.writebackReservePhysicalLocked(), GuaranteedRemainingPhysical: v.guaranteed, InFlightReservedPhysical: v.inFlightReserved + pending.uncovered(v.guaranteed, v.inFlightReserved), AdmissionFreePhysical: admit}
}
func (v *Volume) SetCacheLimits(entries int, bytes uint64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.cacheBudget != 0 {
		if bytes == 0 {
			bytes = v.cacheBudget
		}
		bytes = min(bytes, v.cacheBudget)
	}
	v.cache.resize(entries, bytes)
	v.nodes.resize(entries, bytes)
}

func alignedSize(n int64) (int64, error) {
	if n < MinVolumeSize || n > int64(^uint64(0)>>1)-PageSize {
		return 0, ErrRange
	}
	return int64(align(uint64(n))), nil
}
func (v *Volume) SetState(s State) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if e := v.check(false); e != nil {
		return e
	}
	if s != Pending && s != Active && s != Draining {
		return ErrRange
	}
	v.state = s
	return nil
}

// Bind sets/checks the owning node and cluster IDs, without changing payloads.
func (v *Volume) Name() string { v.mu.RLock(); defer v.mu.RUnlock(); return v.name }

// Identity is a committed immutable snapshot. Looking up a candidate volume
// must not wait behind unrelated payload I/O on that volume. Bind/grow/takeover
// publish a replacement only after their normal durable transaction succeeds.
func (v *Volume) Identity() Identity {
	if identity := v.identity.Load(); identity != nil {
		return *identity
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.sb.Identity // private transaction views need no published snapshot
}
func (v *Volume) publishIdentity() {
	if old := v.identity.Load(); old != nil && *old == v.sb.Identity {
		return
	}
	identity := v.sb.Identity
	v.identity.Store(&identity)
}
func (v *Volume) Header() Superblock { v.mu.RLock(); defer v.mu.RUnlock(); return v.sb }
func (v *Volume) State() State {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if !v.closed && (v.failed != nil || v.backingError() != nil) {
		return Failed
	}
	return v.state
}
