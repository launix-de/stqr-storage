// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
)

// ErrAccountingNotReady means quota/ownership totals are unknown, never zero.
// Reads and general Stats remain available; mutations must wait or return 503.
var ErrAccountingNotReady = errors.New("volumes: accounting is warming")

// OwnershipCheckpointKey must describe the ACTUAL immutable ownership predicate:
// normalized ranges, bucket/volume/node identity and recovery/import masks. A
// pointer, process identity, map generation alone, or unrelated user settings do
// not suffice. A changed predicate MUST produce a different key. Methods must
// not acquire server locks while invoked under the volume lock.
type OwnershipCheckpointKey interface{ OwnershipCheckpointKey() [32]byte }

// AccountingOptions configures startup without traversing object records.
// CachePath is a node-owned metadata file, never derived from a raw-device path.
// The cache is advisory, O(buckets), checksum checked and tied to an exact durable
// superblock. Missing/stale/corrupt caches require WarmAccounting, not zero quota.
// Admission/Observer obey SetAdmission's non-reentrant callback contract.
type AccountingOptions struct {
	CachePath        string
	Stamp            any
	Include          func(Key, bool) bool
	Admission        Admission
	CompactAdmission bool
	Observer         func(StorageSnapshot)
}

// ConfigureAccounting installs hooks and attempts only a bounded sidecar read.
// It never scans object metadata. Call before serving mutations. The stamp must
// be comparable; repeat calls while cold are permitted and invalidate a running
// warmup. Once managed, synchronous census APIs return ErrAccountingNotReady
// until WarmAccounting succeeds. A cache error is a miss, not data corruption.
func (v *Volume) ConfigureAccounting(o AccountingOptions) (ready bool, err error) {
	if o.Stamp != nil && !reflect.TypeOf(o.Stamp).Comparable() {
		return false, ErrRange
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.check(false); err != nil {
		return false, err
	}
	oldManaged, oldReady := v.accountManaged.Load(), v.accountReady.Load()
	oldEpoch, oldPath := v.accountEpoch, v.accountCachePath
	oldStamp, oldFilter := v.ownerStamp, v.ownerFilter
	oldCompact := v.compactAdmission
	oldAdmission, oldObserver := v.admission, v.observer
	oldKey, oldKnown := v.accountOwnerKey, v.accountOwnerKnown
	oldAll, oldOwned, oldRanges := v.accounting, v.owned, v.rangeAccounting
	defer func() {
		if err != nil {
			v.accountManaged.Store(oldManaged)
			v.accountReady.Store(oldReady)
			v.accountEpoch, v.accountCachePath = oldEpoch, oldPath
			v.ownerStamp, v.ownerFilter = oldStamp, oldFilter
			v.compactAdmission = oldCompact
			v.admission, v.observer = oldAdmission, oldObserver
			v.accountOwnerKey, v.accountOwnerKnown = oldKey, oldKnown
			v.accounting, v.owned, v.rangeAccounting = oldAll, oldOwned, oldRanges
		}
	}()
	priorReady := v.accountManaged.Load() && v.accountReady.Load()
	priorKey, priorKnown := v.accountOwnerKey, v.accountOwnerKnown
	priorAll, priorOwned := v.accounting, v.owned
	v.accountManaged.Store(true)
	v.accountReady.Store(false)
	v.accountEpoch++
	v.accountCachePath = o.CachePath
	v.ownerStamp, v.ownerFilter = o.Stamp, o.Include
	v.compactAdmission = o.CompactAdmission
	v.admission, v.observer = o.Admission, o.Observer
	v.accountOwnerKey, v.accountOwnerKnown = ownershipKey(o.Stamp, o.Include)
	// A prior complete live census remains valid only if it was selected by the
	// same predicate. Configure is a startup operation; ownership changes use the
	// existing incremental SetOwnershipFilter after readiness.
	v.accounting, v.owned = nil, nil
	if (v.deferred != nil || len(v.writebackAccounting) != 0) && priorReady && priorKnown && v.accountOwnerKnown && priorKey == v.accountOwnerKey && priorAll != nil && priorOwned != nil {
		v.accounting, v.owned = priorAll, priorOwned
		v.accountReady.Store(true)
	} else if v.sb.Identity.Class != RAM && v.sb.Identity.Class != RAMCache && (len(v.writebackAccounting) != 0 || o.CachePath != "" && v.accountingCanonicalCacheEligible()) {
		all, owned, ok := v.loadAccountingCacheLocked()
		v.accounting, v.owned = all, owned
		if ok {
			v.accountReady.Store(true)
		}
	}
	if !v.accountReady.Load() && v.restoreAccountingOwnershipFromRanges() {
		v.accountReady.Store(true)
	}
	if !v.accountReady.Load() {
		// Objects==0 alone is insufficient: receipts and tombstones also count.
		// One validated empty root leaf is an exact O(1) proof for bootstrap.
		root, err := v.node(v.sb.ObjectRoot)
		if err != nil {
			return false, err
		}
		if root.level == 0 && len(root.entries) == 0 {
			v.accounting = make(map[ID]bucketAllocation)
			v.owned = make(map[ID]bucketAllocation)
			if v.rangeAccounting == nil {
				v.rangeAccounting = newAccountingRangeIndex()
			}
			v.accountReady.Store(true)
		}
	}
	if priorReady && v.deferred != nil && !v.accountReady.Load() {
		// A live configuration change cannot discard maintained quota facts or
		// demand a fresh object census to repair an unknown predicate.
		return false, ErrRangeAccountingUnknown
	}
	if v.accountReady.Load() {
		// Startup configures ownership before and after replaying range journals.
		// Exact cached scopes are facts, not permissions. Retain them through
		// that incomplete first partition; the normal ownership installation
		// prunes obsolete scopes once the full replayed partition is available.
		if err := v.reconcileAccountingRanges(v.ownerStamp, true); err != nil {
			return false, err
		}
	}
	if v.accountReady.Load() && v.observer != nil {
		v.observer(v.storageSnapshot(v.accounting, v.owned, v.sb))
	}
	return v.accountReady.Load(), nil
}

// An authenticated optional restart cut can be empty: it has exactly the
// canonical header and no protected OR free dirty pages. Merely allocating its
// deferred-group container must not hide an exact canonical accounting sidecar.
// Nonempty overlays and changed headers still require their own aggregate cut.
func (v *Volume) accountingCanonicalCacheEligible() bool {
	if v.sb.Generation != v.durableGeneration || v.checkpointing || v.fence != nil || v.staging != nil {
		return false
	}
	if v.deferred == nil {
		return true
	}
	g, fact := v.deferred, v.restoredWriteback
	if !fact.Complete || fact.AcceptedGeneration != v.durableGeneration || fact.BaseCanonicalGeneration != v.durableGeneration || g.store == nil || g.store.count != 0 || g.protectedPages != 0 {
		return false
	}
	digest, err := v.accountingDigest()
	return err == nil && digest == fact.BaseCanonicalFingerprint
}

// Physical range counters are tied to the native header, not to placement.
// Re-select them under the CURRENT ownership proof; never reuse old owned sums
// after its key changes. Unknown split coverage remains cold, without an index
// scan or a guessed zero. The new map is published only when every bucket is
// proven, leaving ConfigureAccounting's normal rollback/publication in charge.
func (v *Volume) restoreAccountingOwnershipFromRanges() bool {
	if !v.accountOwnerKnown || v.accounting == nil || v.owned != nil || v.rangeAccounting == nil || v.rangeAccounting.cacheUnknown {
		return false
	}
	selected := make(map[ID]bucketAllocation, len(v.accounting))
	for id, all := range v.accounting {
		if all.records == 0 {
			continue
		}
		count, exact, err := v.selectRangeOwnership(v.ownerStamp, AccountingRange{Bucket: id})
		if err != nil || !exact {
			return false
		}
		a := privateAccounting(count)
		if a.logical > all.logical || a.payload > all.payload || a.metadata > all.metadata || a.records > all.records || a.objects > all.objects {
			return false
		}
		selected[id] = a
	}
	v.owned = selected
	return true
}

// AccountingReady is lock-free. Unconfigured volumes retain their legacy lazy
// accounting API. Servers must gate writes BEFORE acquiring a write handle:
// queued RWMutex writers would otherwise also delay fresh readers during census.
func (v *Volume) AccountingReady() bool { return !v.accountManaged.Load() || v.accountReady.Load() }

// WarmAccounting performs the optional cold census into local, bounded-cache
// temporaries under a SHARED volume lock. Payload readers and Stats continue.
// The server must hold mutation/control admission while cold. Only publication
// takes the exclusive lock; cancellation/error leaves totals explicitly unknown.
// No object directory or per-object accounting is retained. Context is checked
// before every backend page read, as well as every canonical index entry.
func (v *Volume) WarmAccounting(ctx context.Context) error { return v.warmAccountingPages(ctx) }

type accountingContextIO struct {
	VolumeIO
	ctx context.Context
}

func (d *accountingContextIO) ReadAt(p []byte, off int64) (int, error) {
	if err := d.ctx.Err(); err != nil {
		return 0, err
	}
	return d.VolumeIO.ReadAt(p, off)
}

// Each bounded census page holds the source volume's shared lock. Forward its
// read-only metadata view without extending that lifetime or bypassing
// cancellation. The optional private mapping avoids payload readahead for the
// scattered census; other backends retain their ordinary borrowed/read fallback.
func (d *accountingContextIO) borrowAt(off uint64, n int) ([]byte, int, error) {
	if err := d.ctx.Err(); err != nil {
		return nil, 0, err
	}
	if reader, ok := d.VolumeIO.(interface {
		borrowMetadataAt(uint64, int) ([]byte, int, error)
	}); ok {
		data, read, err := reader.borrowMetadataAt(off, n)
		if err != ErrUnsupported {
			return data, read, err
		}
	}
	if reader, ok := d.VolumeIO.(interface {
		borrowAt(uint64, int) ([]byte, int, error)
	}); ok {
		return reader.borrowAt(off, n)
	}
	return nil, 0, ErrUnsupported
}

func ownershipKey(stamp any, include func(Key, bool) bool) ([32]byte, bool) {
	if key, ok := stamp.(OwnershipCheckpointKey); ok {
		return key.OwnershipCheckpointKey(), true
	}
	if include == nil {
		// A bucket proof can override the nil fallback and exclude records.
		// Such a predicate still needs an explicit stable checkpoint key.
		if _, hasBucketProof := stamp.(OwnershipBucketTotals); !hasBucketProof {
			return sha256.Sum256([]byte("stqr-accounting-all-records-v1")), true
		}
	}
	return [32]byte{}, false
}

// SaveAccountingCache snapshots already durable counters. It never flushes user
// data and never makes an accepted generation durable. Servers may call it after
// an existing checkpoint or on maintenance; clean Close also saves it. There is
// deliberately no per-mutation or per-counter filesystem operation.
// A caller may log cache errors; they must not reject an acknowledged user write.
func (v *Volume) SaveAccountingCache() error {
	path, data, err := func() (string, []byte, error) {
		v.mu.RLock()
		defer v.mu.RUnlock()
		if err := v.check(false); err != nil {
			return "", nil, err
		}
		return v.encodeAccountingCacheLocked()
	}()
	if err != nil {
		return err
	}
	return writeAccountingCache(path, data)
}

const accountingCacheLimit = 32 << 20
const accountingCacheHeader = 104
const accountingCacheEntry = 56

func (v *Volume) accountingDigest() ([32]byte, error) {
	return accountingDigestFor(v.sb)
}
func accountingDigestFor(sb Superblock) ([32]byte, error) {
	b, err := sb.MarshalBinary()
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(b), nil
}
func (v *Volume) encodeAccountingCacheLocked() (string, []byte, error) {
	if v.sb.Generation != v.durableGeneration || v.deferred != nil || v.checkpointing {
		return "", nil, nil
	}
	return v.encodeAccountingCheckpointCacheLocked()
}

// encodeAccountingCheckpointCacheLocked captures ONLY the currently published
// cut while its accounting maps and superblock still agree under v.mu. Unlike a
// general cache save, that cut need not be durable yet: runFence owns the bytes
// and may publish them only after confirming this exact generation. Later
// accepted writes cannot alter this frozen O(buckets) buffer. No object scan,
// user-data write, or Sync is performed here.
func (v *Volume) encodeAccountingCheckpointCacheLocked() (string, []byte, error) {
	if v.accountCachePath == "" || !v.accountManaged.Load() || !v.accountReady.Load() || v.failed != nil || v.sb.Identity.Class == RAM || v.sb.Identity.Class == RAMCache {
		return "", nil, nil
	}
	key, known := ownershipKey(v.ownerStamp, v.ownerFilter)
	if !known || v.accounting == nil || v.owned == nil {
		return "", nil, nil
	}
	ownedCount := 0
	for id, a := range v.owned {
		if _, present := v.accounting[id]; present || a != (bucketAllocation{}) {
			ownedCount++
		}
	}
	count := len(v.accounting) + ownedCount
	if count > (accountingCacheLimit-accountingCacheHeader-sha256.Size)/accountingCacheEntry {
		return "", nil, ErrRange
	}
	digest, err := v.accountingDigest()
	if err != nil {
		return "", nil, err
	}
	b := make([]byte, accountingCacheHeader, accountingCacheHeader+count*accountingCacheEntry+sha256.Size)
	copy(b, "STQRAC01")
	copy(b[8:40], digest[:])
	copy(b[40:56], v.sb.Identity.VolumeID[:])
	copy(b[56:88], key[:])
	binary.LittleEndian.PutUint64(b[88:96], uint64(len(v.accounting)))
	binary.LittleEndian.PutUint64(b[96:104], uint64(ownedCount))
	for which, accounts := range []map[ID]bucketAllocation{v.accounting, v.owned} {
		ids := make([]ID, 0, len(accounts))
		for id, a := range accounts {
			if which == 1 && a == (bucketAllocation{}) {
				if _, present := v.accounting[id]; !present {
					continue
				}
			}
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return bytes.Compare(ids[i][:], ids[j][:]) < 0 })
		for _, id := range ids {
			a := accounts[id]
			b = append(b, id[:]...)
			for _, n := range []uint64{a.logical, a.payload, a.metadata, a.records, a.objects} {
				b = binary.LittleEndian.AppendUint64(b, n)
			}
		}
	}
	rangeBytes, rangeErr := v.encodeAccountingRanges()
	if rangeErr != nil && !errors.Is(rangeErr, ErrRangeAccountingUnknown) {
		return "", nil, rangeErr
	}
	if rangeBytes != nil {
		if len(rangeBytes) > accountingCacheLimit-len(b)-sha256.Size {
			return "", nil, ErrRange
		}
		copy(b, "STQRAC02")
		b = append(b, rangeBytes...)
	}
	sum := sha256.Sum256(b)
	b = append(b, sum[:]...)
	return v.accountCachePath, b, nil
}
func (v *Volume) saveAccountingCacheLocked() error {
	path, b, err := v.encodeAccountingCacheLocked()
	if err != nil {
		return err
	}
	return writeAccountingCache(path, b)
}
func writeAccountingCache(path string, b []byte) error {
	if len(b) == 0 {
		return nil
	}
	var err error
	if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".accounting-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err = f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}
func (v *Volume) loadAccountingCacheLocked() (map[ID]bucketAllocation, map[ID]bucketAllocation, bool) {
	if len(v.writebackAccounting) != 0 {
		return v.decodeAccountingCacheLocked(v.writebackAccounting)
	}
	f, err := os.Open(v.accountCachePath)
	if err != nil {
		return nil, nil, false
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() < accountingCacheHeader+sha256.Size || st.Size() > accountingCacheLimit {
		return nil, nil, false
	}
	b, err := io.ReadAll(io.LimitReader(f, accountingCacheLimit+1))
	if err != nil || len(b) > accountingCacheLimit || len(b) < accountingCacheHeader+sha256.Size {
		return nil, nil, false
	}
	all, owned, ok := v.decodeAccountingCacheLocked(b)
	// Rebind the verified sidecar once, even if the node exits again before
	// the first checkpoint. Preserve its original ownership and range facts.
	if u := v.accountUpgrade; ok && u != nil && bytes.Equal(b[8:40], u.before[:]) {
		copy(b[8:40], u.after[:])
		sum := sha256.Sum256(b[:len(b)-sha256.Size])
		copy(b[len(b)-sha256.Size:], sum[:])
		_ = writeAccountingCache(v.accountCachePath, b)
	}
	return all, owned, ok
}

func (v *Volume) decodeAccountingCacheLocked(b []byte) (map[ID]bucketAllocation, map[ID]bucketAllocation, bool) {
	if len(b) < accountingCacheHeader+sha256.Size || len(b) > accountingCacheLimit {
		return nil, nil, false
	}
	sum := sha256.Sum256(b[:len(b)-sha256.Size])
	digest, err := v.accountingDigest()
	if u := v.accountUpgrade; u != nil && digest == u.after && bytes.Equal(u.before[:], b[8:40]) {
		digest = u.before
	}
	if err != nil || (string(b[:8]) != "STQRAC01" && string(b[:8]) != "STQRAC02") || !bytes.Equal(sum[:], b[len(b)-sha256.Size:]) || !bytes.Equal(digest[:], b[8:40]) || !bytes.Equal(v.sb.Identity.VolumeID[:], b[40:56]) {
		return nil, nil, false
	}
	n, m := binary.LittleEndian.Uint64(b[88:96]), binary.LittleEndian.Uint64(b[96:104])
	limit := uint64((len(b) - accountingCacheHeader - sha256.Size) / accountingCacheEntry)
	if n > limit || m > limit-n {
		return nil, nil, false
	}
	accountEnd := uint64(accountingCacheHeader) + (n+m)*accountingCacheEntry
	version2 := string(b[:8]) == "STQRAC02"
	if !version2 && (n+m != limit || uint64(len(b)) != accountEnd+sha256.Size) {
		return nil, nil, false
	}
	if version2 && accountEnd+8 > uint64(len(b)-sha256.Size) {
		return nil, nil, false
	}
	maps := []map[ID]bucketAllocation{make(map[ID]bucketAllocation, int(n)), make(map[ID]bucketAllocation, int(m))}
	pos := accountingCacheHeader
	hasRecords := false
	for which, count := range []uint64{n, m} {
		for i := uint64(0); i < count; i++ {
			var id ID
			copy(id[:], b[pos:pos+16])
			pos += 16
			values := [5]uint64{}
			for j := range values {
				values[j] = binary.LittleEndian.Uint64(b[pos:])
				pos += 8
			}
			a := bucketAllocation{values[0], values[1], values[2], values[3], values[4]}
			if which == 0 && a.records != 0 {
				hasRecords = true
			}
			if _, dup := maps[which][id]; dup {
				return nil, nil, false
			}
			if a.objects > a.records {
				return nil, nil, false
			}
			maps[which][id] = a
		}
	}
	for id, a := range maps[1] {
		all, ok := maps[0][id]
		// A drained/deleted bucket can leave a zero owned accumulator after its
		// last physical row disappears. Older writers serialize that harmless
		// empty row; normalize it rather than discarding every exact cache fact.
		if !ok && a == (bucketAllocation{}) {
			delete(maps[1], id)
			continue
		}
		if !ok || a.logical > all.logical || a.payload > all.payload || a.metadata > all.metadata || a.records > all.records || a.objects > all.objects {
			return nil, nil, false
		}
	}
	var ranges *accountingRangeIndex
	if version2 {
		var exact bool
		ranges, exact = decodeAccountingRanges(b[accountEnd:len(b)-sha256.Size], maps[0])
		if !exact {
			return nil, nil, false
		}
	}
	if ranges != nil {
		v.rangeAccounting = ranges
	}
	if !version2 {
		v.rangeAccounting = newAccountingRangeIndex()
		v.rangeAccounting.cacheUnknown = hasRecords
	}
	if !v.accountOwnerKnown || !bytes.Equal(v.accountOwnerKey[:], b[56:88]) {
		return maps[0], nil, false
	}
	return maps[0], maps[1], true
}
