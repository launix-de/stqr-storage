// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"fmt"
	"math"
	"math/bits"
	"sort"
)

var ErrRangeAccountingUnknown = fmt.Errorf("%w: exact range accounting is unavailable", ErrAccountingNotReady)

type accountingRangeState struct {
	totals         AccountingRangeTotals
	known          bool
	sequence, pins uint64
	watch          *rangeChanges
	// Only the speculative transaction projection carries this pointer.
	change *rangeChange
}
type accountingRangeIndex struct {
	rows         map[AccountingRange]*accountingRangeState
	levels       map[ID][]uint16
	knownRows    uint64
	cacheUnknown bool
}

func newAccountingRangeIndex() *accountingRangeIndex {
	return &accountingRangeIndex{rows: make(map[AccountingRange]*accountingRangeState), levels: make(map[ID][]uint16)}
}
func accountingPrefix(id ObjectID, n uint16) ObjectID {
	out := id
	if n < 256 {
		i := int(n / 8)
		if n%8 != 0 {
			out[i] &= byte(0xff << uint(8-n%8))
			i++
		}
		clear(out[i:])
	}
	return out
}
func validAccountingRange(r AccountingRange) bool {
	return r.PrefixBits <= 256 && accountingPrefix(r.Start, r.PrefixBits) == r.Start
}
func accountingRangeContains(r AccountingRange, id ObjectID) bool {
	return accountingPrefix(id, r.PrefixBits) == r.Start
}
func (a *accountingRangeIndex) add(r AccountingRange) *accountingRangeState {
	if state := a.rows[r]; state != nil {
		return state
	}
	state := &accountingRangeState{}
	a.rows[r] = state
	levels := a.levels[r.Bucket]
	i := sort.Search(len(levels), func(i int) bool { return levels[i] >= r.PrefixBits })
	if i == len(levels) || levels[i] != r.PrefixBits {
		levels = append(levels, 0)
		copy(levels[i+1:], levels[i:])
		levels[i] = r.PrefixBits
		a.levels[r.Bucket] = levels
	}
	return state
}
func (a *accountingRangeIndex) setKnown(row *accountingRangeState, known bool) {
	if row.known == known {
		return
	}
	if known {
		a.knownRows++
	} else {
		a.knownRows--
	}
	row.known = known
}
func (a *accountingRangeIndex) matching(k Key, fn func(AccountingRange, *accountingRangeState)) {
	if a == nil {
		return
	}
	for _, n := range a.levels[k.Bucket] {
		r := AccountingRange{Bucket: k.Bucket, Start: accountingPrefix(k.Object, n), PrefixBits: n}
		if row := a.rows[r]; row != nil {
			fn(r, row)
		}
	}
}
func publicAccounting(a bucketAllocation) AccountingTotals {
	return AccountingTotals{Logical: a.logical, Payload: a.payload, Metadata: a.metadata, Records: a.records, Objects: a.objects}
}
func privateAccounting(a AccountingTotals) bucketAllocation {
	return bucketAllocation{a.Logical, a.Payload, a.Metadata, a.Records, a.Objects}
}
func addAccounting(a, b AccountingTotals) (AccountingTotals, error) {
	old := a
	av := []*uint64{&a.Logical, &a.Payload, &a.Metadata, &a.Records, &a.Objects, &a.ReplicaRecords}
	bv := []uint64{b.Logical, b.Payload, b.Metadata, b.Records, b.Objects, b.ReplicaRecords}
	for i, p := range av {
		if math.MaxUint64-*p < bv[i] {
			return old, ErrCorrupt
		}
		*p += bv[i]
	}
	return a, nil
}
func subAccounting(a, b AccountingTotals) (AccountingTotals, error) {
	old := a
	av := []*uint64{&a.Logical, &a.Payload, &a.Metadata, &a.Records, &a.Objects, &a.ReplicaRecords}
	bv := []uint64{b.Logical, b.Payload, b.Metadata, b.Records, b.Objects, b.ReplicaRecords}
	for i, p := range av {
		if *p < bv[i] {
			return old, ErrCorrupt
		}
		*p -= bv[i]
	}
	return a, nil
}
func addRangeAccounting(a, b AccountingRangeTotals) (AccountingRangeTotals, error) {
	var err error
	a.Ordinary, err = addAccounting(a.Ordinary, b.Ordinary)
	if err != nil {
		return a, err
	}
	a.Imported, err = addAccounting(a.Imported, b.Imported)
	return a, err
}
func (a *accountingRangeIndex) addRecord(r accountingRecord) error {
	if r.allocation.records == 0 {
		return nil
	}
	root := a.add(AccountingRange{Bucket: r.key.Bucket})
	a.setKnown(root, true)
	var failure error
	a.matching(r.key, func(_ AccountingRange, row *accountingRangeState) {
		if failure != nil {
			return
		}
		p := &row.totals.Ordinary
		if r.imported {
			p = &row.totals.Imported
		}
		*p, failure = addAccounting(*p, publicAccountingRecord(r))
	})
	return failure
}
func newAccountingRangeBootstrap(stamp any) (*accountingRangeIndex, error) {
	partitions, ok := stamp.(OwnershipRangePartition)
	a := newAccountingRangeIndex()
	if !ok {
		return a, nil
	}
	for _, r := range partitions.AccountingRanges() {
		if !validAccountingRange(r) {
			return nil, ErrRange
		}
		a.setKnown(a.add(r), true)
		a.setKnown(a.add(AccountingRange{Bucket: r.Bucket}), true)
	}
	return a, nil
}

// query never reads index/object pages. An unknown nonempty parent cannot stand
// in for its child. Empty parents and complete exact child covers are proofs.
func (a *accountingRangeIndex) query(r AccountingRange) (AccountingRangeTotals, bool, error) {
	if a == nil {
		return AccountingRangeTotals{}, false, nil
	}
	if row := a.rows[r]; row != nil && row.known {
		return row.totals, true, nil
	}
	// A prefix has one dyadic sibling. A known parent minus that exact sibling
	// gives its exact complement without enumerating a single object.
	if r.PrefixBits > 0 {
		parent := r
		parent.PrefixBits--
		parent.Start = accountingPrefix(parent.Start, parent.PrefixBits)
		sibling := r
		sibling.Start[int(parent.PrefixBits/8)] ^= byte(1 << uint(7-parent.PrefixBits%8))
		p, s := a.rows[parent], a.rows[sibling]
		if p != nil && s != nil && p.known && s.known {
			total, err := subRangeAccounting(p.totals, s.totals)
			return total, err == nil, err
		}
	}
	descendants := false
	for key, row := range a.rows {
		if key.Bucket != r.Bucket || !row.known {
			continue
		}
		if key.PrefixBits < r.PrefixBits && accountingRangeContains(key, r.Start) {
			if row.totals.Ordinary.Records == 0 && row.totals.Imported.Records == 0 {
				return AccountingRangeTotals{}, true, nil
			}
			// All records may be spread across several known prefixes outside
			// the requested child. Only their disjoint union is a proof: counting
			// an ancestor and its descendant twice could invent an empty range.
			zero, err := a.emptyComplement(r, key, row.totals)
			if err != nil || zero {
				return AccountingRangeTotals{}, zero, err
			}
		}
		if key.PrefixBits > r.PrefixBits && accountingRangeContains(r, key.Start) {
			descendants = true
		}
	}
	if !descendants || r.PrefixBits == 256 {
		return AccountingRangeTotals{}, false, nil
	}
	left := r
	left.PrefixBits++
	right := left
	right.Start[int(r.PrefixBits/8)] |= byte(1 << uint(7-r.PrefixBits%8))
	l, lk, err := a.query(left)
	if err != nil || !lk {
		return AccountingRangeTotals{}, false, err
	}
	rr, rk, err := a.query(right)
	if err != nil || !rk {
		return AccountingRangeTotals{}, false, err
	}
	total, err := addRangeAccounting(l, rr)
	return total, err == nil, err
}

// emptyComplement uses only maintained prefix counters. Prefixes are dyadic,
// so two overlapping prefixes always have an ancestor/descendant relationship.
// Select parents first and skip their descendants to count every record at most
// once. Equality of every ordinary/imported field proves the remainder empty;
// neither partial sums nor proportional estimates can establish that proof.
func (a *accountingRangeIndex) emptyComplement(requested, ancestor AccountingRange, total AccountingRangeTotals) (bool, error) {
	outside := make([]AccountingRange, 0)
	for key, row := range a.rows {
		if key.Bucket != ancestor.Bucket || !row.known || key.PrefixBits <= ancestor.PrefixBits ||
			!accountingRangeContains(ancestor, key.Start) || accountingRangeContains(key, requested.Start) || accountingRangeContains(requested, key.Start) {
			continue
		}
		outside = append(outside, key)
	}
	sort.Slice(outside, func(i, j int) bool {
		if outside[i].PrefixBits != outside[j].PrefixBits {
			return outside[i].PrefixBits < outside[j].PrefixBits
		}
		return bytes.Compare(outside[i].Start[:], outside[j].Start[:]) < 0
	})
	selected := make(map[AccountingRange]struct{}, len(outside))
	var sum AccountingRangeTotals
	for _, key := range outside {
		covered := false
		for n := ancestor.PrefixBits + 1; n < key.PrefixBits; n++ {
			parent := AccountingRange{Bucket: key.Bucket, Start: accountingPrefix(key.Start, n), PrefixBits: n}
			if _, ok := selected[parent]; ok {
				covered = true
				break
			}
		}
		if covered {
			continue
		}
		var err error
		sum, err = addRangeAccounting(sum, a.rows[key].totals)
		if err != nil {
			return false, err
		}
		selected[key] = struct{}{}
	}
	return sum == total, nil
}

func (v *Volume) ObserveAccountingRange(r AccountingRange) (AccountingRangeToken, error) {
	if !validAccountingRange(r) {
		return AccountingRangeToken{}, ErrRange
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.check(false); err != nil {
		return AccountingRangeToken{}, err
	}
	if !v.AccountingReady() {
		return AccountingRangeToken{}, ErrRangeAccountingUnknown
	}
	index := v.rangeAccounting
	if index == nil {
		index = newAccountingRangeIndex()
		index.cacheUnknown = len(v.accounting) != 0
	}
	total, known, err := index.query(r)
	if err != nil {
		return AccountingRangeToken{}, err
	}
	if !known && v.accounting != nil && v.accounting[r.Bucket].records == 0 {
		known = true
	}
	additional := 0
	if row := index.rows[r]; known && (row == nil || !row.known) {
		additional = 1
	}
	if err := v.reserveWritebackAccountingRows(additional); err != nil {
		return AccountingRangeToken{}, err
	}
	v.rangeAccounting = index

	row := v.rangeAccounting.add(r)
	if known && !row.known {
		row.totals = total
		v.rangeAccounting.setKnown(row, true)
	}
	if v.rangeAccountingScope == math.MaxUint64 {
		return AccountingRangeToken{}, ErrRange
	}
	v.rangeAccountingScope++
	if v.rangeAccountingLeases == nil {
		v.rangeAccountingLeases = make(map[uint64]accountingRangeLease)
	}
	row.pins++
	token := AccountingRangeToken{Range: r, scope: v.rangeAccountingScope, sequence: row.sequence}
	v.rangeAccountingLeases[token.scope] = accountingRangeLease{r, row, token.sequence}
	return token, nil
}

type accountingRangeLease struct {
	r        AccountingRange
	row      *accountingRangeState
	sequence uint64
}

func (v *Volume) ReleaseAccountingRange(t AccountingRangeToken) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	lease, ok := v.rangeAccountingLeases[t.scope]
	if !ok || lease.r != t.Range || lease.sequence != t.sequence {
		return ErrPrecondition
	}
	delete(v.rangeAccountingLeases, t.scope)
	if watch := lease.row.watch; watch != nil && watch.scope == t.scope {
		lease.row.watch = nil
	}
	lease.row.pins--
	return nil
}
func (v *Volume) SeedAccountingRange(t AccountingRangeToken, total AccountingRangeTotals) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.check(false); err != nil {
		return err
	}
	if v.rangeAccounting == nil {
		return ErrPrecondition
	}
	lease, ok := v.rangeAccountingLeases[t.scope]
	row := v.rangeAccounting.rows[t.Range]
	if !ok || lease.r != t.Range || lease.sequence != t.sequence || row != lease.row || row.sequence != t.sequence {
		return ErrBusy
	}
	for _, part := range []AccountingTotals{total.Ordinary, total.Imported} {
		if part.Objects > part.Records || part.ReplicaRecords > part.Records || part.Records == 0 && part != (AccountingTotals{}) {
			return ErrCorrupt
		}
	}
	if root := v.rangeAccounting.rows[AccountingRange{Bucket: t.Range.Bucket}]; root != nil && root.known && t.Range.PrefixBits != 0 {
		if _, err := subAccounting(root.totals.Ordinary, total.Ordinary); err != nil {
			return ErrCorrupt
		}
		if _, err := subAccounting(root.totals.Imported, total.Imported); err != nil {
			return ErrCorrupt
		}
	}
	if row.known && row.totals != total {
		return ErrPrecondition
	}
	restoreCache := v.rangeAccounting.cacheUnknown && t.Range.PrefixBits == 0 && v.rangeAccounting.rootsWouldBeExact(v.accounting, t.Range, total)
	if restoreCache {
		// A newly proven full root may make all formerly unsupported facts
		// serializable. Reserve them before publishing that admin result.
		known := v.rangeAccounting.knownRows
		if !row.known {
			known++
		}
		bytes := v.writebackAccountingSnapshotBytes(v.accounting, v.owned, nil) + 8 + known*accountingRangeCacheEntry
		if err := v.reserveWritebackAccountingBytes(bytes); err != nil {
			return err
		}
	} else if !row.known {
		if err := v.reserveWritebackAccountingRows(1); err != nil {
			return err
		}
	}
	row.totals = total
	v.rangeAccounting.setKnown(row, true)
	if restoreCache {
		v.rangeAccounting.cacheUnknown = false
	}
	return nil
}

func (v *Volume) QueryAccountingRange(r AccountingRange) (AccountingRangeTotals, bool, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.queryAccountingRangeLocked(r)
}

// TryQueryAccountingRange reads the same counters without waiting behind a
// writer. A busy volume gives no evidence about the contents of the range.
func (v *Volume) TryQueryAccountingRange(r AccountingRange) (AccountingRangeTotals, bool, error) {
	if !v.mu.TryRLock() {
		return AccountingRangeTotals{}, false, ErrBusy
	}
	defer v.mu.RUnlock()
	return v.queryAccountingRangeLocked(r)
}

func (v *Volume) queryAccountingRangeLocked(r AccountingRange) (AccountingRangeTotals, bool, error) {
	if !validAccountingRange(r) {
		return AccountingRangeTotals{}, false, ErrRange
	}
	if err := v.check(false); err != nil {
		return AccountingRangeTotals{}, false, err
	}
	total, known, err := v.rangeAccounting.query(r)
	if !known && err == nil && v.accounting != nil && v.accounting[r.Bucket].records == 0 {
		known = true
	}
	return total, known, err
}
func (v *Volume) QueryAccountingRangeUsage(r AccountingRange, authoritative bool) (BucketStorage, bool, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if !validAccountingRange(r) {
		return BucketStorage{}, false, ErrRange
	}
	if err := v.check(false); err != nil {
		return BucketStorage{}, false, err
	}
	total, known, err := v.rangeAccounting.query(r)
	if !known && err == nil && v.accounting != nil && v.accounting[r.Bucket].records == 0 {
		known = true
	}
	if err != nil || !known {
		return BucketStorage{}, false, err
	}
	return v.accountingRangeUsageLocked(r, total, authoritative)
}

// accountingRangeUsageLocked applies the existing exact record-denominator
// metadata attribution to already established counts. The caller holds mu.
func (v *Volume) accountingRangeUsageLocked(r AccountingRange, total AccountingRangeTotals, authoritative bool) (BucketStorage, bool, error) {
	var err error
	var selected AccountingTotals
	if authoritative && r.PrefixBits == 0 && v.owned != nil {
		selected = publicAccounting(v.owned[r.Bucket])
	} else if authoritative {
		proof, ok := v.ownerStamp.(OwnershipRangeTotals)
		if !ok {
			return BucketStorage{}, false, nil
		}
		ordinary, imported, exact := proof.OwnershipForRange(r)
		if !exact {
			return BucketStorage{}, false, nil
		}
		if ordinary {
			selected = total.Ordinary
		}
		if imported {
			selected, err = addAccounting(selected, total.Imported)
		}
	} else {
		selected, err = addAccounting(total.Ordinary, total.Imported)
	}
	if err != nil {
		return BucketStorage{}, false, err
	}
	if math.MaxUint64-selected.Payload < selected.Metadata {
		return BucketStorage{}, false, ErrCorrupt
	}
	out := BucketStorage{Bucket: r.Bucket, Logical: selected.Logical, Objects: selected.Objects, Physical: selected.Payload + selected.Metadata}
	if selected.Records == 0 {
		return out, true, nil
	}
	all := v.accounting[r.Bucket]
	if selected.Records > all.records || all.records == 0 {
		return BucketStorage{}, false, ErrCorrupt
	}
	full, found := v.accountingBucketUsageLocked(r.Bucket)
	if !found {
		return BucketStorage{}, false, ErrCorrupt
	}
	if full.Physical < all.payload || full.Physical-all.payload < all.metadata {
		return BucketStorage{}, false, ErrCorrupt
	}
	shared := full.Physical - all.payload - all.metadata
	hi, lo := bits.Mul64(shared, selected.Records)
	q, rem := bits.Div64(hi, lo, all.records)
	if !authoritative && rem != 0 {
		q++
	}
	if math.MaxUint64-out.Physical < q {
		return BucketStorage{}, false, ErrCorrupt
	}
	out.Physical += q
	return out, true, nil

}

// QueryAccountingRangeBasis returns the nearest STORED known ancestor for
// advisory planning. Unlike exact quota queries, it never searches the prefix
// book for descendant/complement proofs. At most 257 prefix-map probes occur;
// Scope explicitly identifies which counts the caller is estimating from.
// This view is not an exact admission proof for a narrower requested prefix.
func (v *Volume) QueryAccountingRangeBasis(requested AccountingRange) (AccountingRangeView, bool, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if !validAccountingRange(requested) {
		return AccountingRangeView{}, false, ErrRange
	}
	if err := v.check(false); err != nil {
		return AccountingRangeView{}, false, err
	}
	if v.accounting == nil {
		return AccountingRangeView{}, false, nil
	}
	if v.rangeAccounting != nil {
		for n := int(requested.PrefixBits); n >= 0; n-- {
			scope := AccountingRange{Bucket: requested.Bucket, Start: accountingPrefix(requested.Start, uint16(n)), PrefixBits: uint16(n)}
			row := v.rangeAccounting.rows[scope]
			if row == nil || !row.known {
				continue
			}
			usage, known, err := v.accountingRangeUsageLocked(scope, row.totals, false)
			if err != nil || !known {
				return AccountingRangeView{}, false, err
			}
			return AccountingRangeView{Scope: scope, Totals: row.totals, Usage: usage}, true, nil
		}
	}
	// An initialized exact bucket aggregate with no records proves zero even
	// when this empty bucket has not needed a registered placement scope yet.
	if v.accounting[requested.Bucket].records == 0 {
		return AccountingRangeView{Scope: requested, Usage: BucketStorage{Bucket: requested.Bucket}}, true, nil
	}
	return AccountingRangeView{}, false, nil
}

func (h *Handle) AccountingForObject(key Key) (AccountingRecord, error) {
	return withHandle(h, false, func(v *Volume) (AccountingRecord, error) {
		ptr, err := v.lookup(objectKey(key))
		if err != nil {
			return AccountingRecord{}, err
		}
		r, err := v.accountRecordAt(indexEntry{Key: objectKey(key), Value: ptr})
		return AccountingRecord{Key: r.key, Totals: publicAccountingRecord(r), Imported: r.imported}, err
	})
}
func (h *Handle) AccountingForRequest(id ID) (AccountingRecord, error) {
	return h.accountingForIndex(requestKey(id))
}
func (h *Handle) AccountingForReplica(id ID) (AccountingRecord, error) {
	return h.accountingForIndex(replicaKey(id))
}
func (h *Handle) accountingForIndex(key indexKey) (AccountingRecord, error) {
	return withHandle(h, false, func(v *Volume) (AccountingRecord, error) {
		ptr, err := v.lookup(key)
		if err != nil {
			return AccountingRecord{}, err
		}
		r, err := v.accountRecordAt(indexEntry{Key: key, Value: ptr})
		return AccountingRecord{Key: r.key, Totals: publicAccountingRecord(r), Imported: r.imported}, err
	})
}

type accountingRangeProjection map[AccountingRange]accountingRangeState

func (t *transaction) projectRangeAccounting() (accountingRangeProjection, error) {
	a := t.v.rangeAccounting
	if a == nil {
		return nil, nil
	}
	out := make(accountingRangeProjection)
	view := &Volume{dev: t.v.dev, sb: t.sb, limit: t.v.limit, overlay: t, cache: newCache(-1, 1), nodes: newNodeCache(-1, 1)}
	for key := range t.changed {
		oldPtr, err := t.v.lookup(key)
		if err != nil {
			return nil, err
		}
		old, err := t.v.accountRecordAt(indexEntry{Key: key, Value: oldPtr})
		if err != nil {
			return nil, err
		}
		newPtr, err := view.lookup(key)
		if err != nil {
			return nil, err
		}
		next, err := view.accountRecordAt(indexEntry{Key: key, Value: newPtr})
		if err != nil {
			return nil, err
		}
		touched := make(map[AccountingRange]bool)
		for which, record := range []accountingRecord{old, next} {
			if record.allocation.records == 0 {
				continue
			}
			root := AccountingRange{Bucket: record.key.Bucket}
			var failure error
			apply := func(r AccountingRange, row *accountingRangeState) {
				if failure != nil {
					return
				}
				projected, ok := out[r]
				if !ok {
					projected = *row
				}
				touched[r] = true
				if projected.known {
					part := &projected.totals.Ordinary
					if record.imported {
						part = &projected.totals.Imported
					}
					if which == 0 {
						*part, failure = subAccounting(*part, publicAccountingRecord(record))
					} else {
						*part, failure = addAccounting(*part, publicAccountingRecord(record))
					}
				}
				out[r] = projected
			}
			// Projection is speculative until quota/admission and WAL capacity
			// pass. An absent bucket root must never enter the live index here.
			if a.rows[root] == nil {
				synthetic := accountingRangeState{known: t.v.accounting != nil && t.v.accounting[root.Bucket].records == 0}
				apply(root, &synthetic)
			}
			a.matching(record.key, apply)
			if failure != nil {
				return nil, failure
			}
		}
		for r := range touched {
			row := out[r]
			if row.sequence == math.MaxUint64 {
				return nil, ErrRange
			}
			if row.watch != nil {
				// An APPEND publishes one object and one replay receipt, in
				// arbitrary index order. Keep the two in the same observation.
				if row.change == nil {
					row.change = &rangeChange{}
				}
				c := row.change
				switch {
				case key[0] == 0 && !c.valid:
					c.object, c.previous, c.valid = key.object().Object, old.allocation.logical, true
				case key[0] == 1 && old.allocation.records == 0 && next.allocation.records != 0 && c.request == (ID{}):
					c.request, c.key = ID(key[1:17]), next.key
				default:
					c.invalid = true
				}
			}
			row.sequence++
			out[r] = row
		}
	}
	return out, nil
}
func (v *Volume) publishRangeAccounting(p accountingRangeProjection) {
	if v.rangeAccounting == nil {
		return
	}
	for r, projected := range p {
		row := v.rangeAccounting.add(r)
		v.rangeAccounting.setKnown(row, projected.known)
		row.totals, row.sequence = projected.totals, projected.sequence
		if w := row.watch; w != nil {
			c := projected.change
			if c == nil || !c.valid || c.invalid || c.request != (ID{}) && (c.key.Bucket != r.Bucket || c.key.Object != c.object) || len(w.keys)+w.receipts >= 256 {
				w.overflow = true
				continue
			}
			change, ok := w.keys[c.object]
			if !ok {
				change.Previous = c.previous
			}
			if c.request != (ID{}) {
				change.Requests = append(change.Requests, c.request)
				w.receipts++
			}
			w.keys[c.object] = change
		}
	}
}

func (v *Volume) registerAccountingRanges(stamp any) error {
	return v.reconcileAccountingRanges(stamp, false)
}

func (v *Volume) reconcileAccountingRanges(stamp any, preserveKnown bool) error {
	partitions, ok := stamp.(OwnershipRangePartition)
	if !ok {
		return nil
	}
	requested := partitions.AccountingRanges()
	index := v.rangeAccounting
	if index == nil {
		index = newAccountingRangeIndex()
		index.cacheUnknown = len(v.accounting) != 0
	}
	extra := make(map[AccountingRange]bool)
	for _, r := range requested {
		if !validAccountingRange(r) {
			return ErrRange
		}
		for _, key := range []AccountingRange{r, {Bucket: r.Bucket}} {
			row := index.rows[key]
			if row != nil && row.known {
				continue
			}
			_, known, e := index.query(key)
			if e != nil {
				return e
			}
			if known || v.accounting != nil && v.accounting[key.Bucket].records == 0 {
				extra[key] = true
			}
		}
	}
	if err := v.reserveWritebackAccountingRows(len(extra)); err != nil {
		return err
	}

	if v.rangeAccounting == nil {
		v.rangeAccounting = index
	}
	wanted := make(map[AccountingRange]bool)
	for _, r := range requested {
		if !validAccountingRange(r) {
			return ErrRange
		}
		wanted[r] = true
		root := AccountingRange{Bucket: r.Bucket}
		if v.rangeAccounting.rows[root] == nil {
			row := v.rangeAccounting.add(root)
			v.rangeAccounting.setKnown(row, v.accounting != nil && v.accounting[r.Bucket].records == 0)
		}
		total, known, err := v.rangeAccounting.query(r)
		if err != nil {
			return err
		}
		if !known && v.accounting != nil && v.accounting[r.Bucket].records == 0 {
			known = true
		}
		row := v.rangeAccounting.add(r)
		if !row.known && known {
			row.totals = total
			v.rangeAccounting.setKnown(row, true)
		}
	}
	// Exact full-bucket counters are cheap roots for conservative parent bounds.
	// Retain only current/active scopes plus pinned observations, never generation
	// history or one row per object. Rebuild only the small prefix-level index.
	wantedBuckets, pinnedBuckets := make(map[ID]bool), make(map[ID]bool)
	for r := range wanted {
		wantedBuckets[r.Bucket] = true
	}
	for r, row := range v.rangeAccounting.rows {
		if row.pins != 0 {
			pinnedBuckets[r.Bucket] = true
		}
	}
	for r, row := range v.rangeAccounting.rows {
		obsolete := r.PrefixBits != 0 && !wanted[r]
		if r.PrefixBits == 0 && v.accounting != nil && v.accounting[r.Bucket].records == 0 && !wantedBuckets[r.Bucket] && !pinnedBuckets[r.Bucket] {
			obsolete = true
		}
		if obsolete && row.pins == 0 && !(preserveKnown && row.known) {
			v.rangeAccounting.setKnown(row, false)
			delete(v.rangeAccounting.rows, r)
		}
	}
	levels := make(map[ID][]uint16)
	for r := range v.rangeAccounting.rows {
		set := levels[r.Bucket]
		i := sort.Search(len(set), func(i int) bool { return set[i] >= r.PrefixBits })
		if i == len(set) || set[i] != r.PrefixBits {
			set = append(set, 0)
			copy(set[i+1:], set[i:])
			set[i] = r.PrefixBits
			levels[r.Bucket] = set
		}
	}
	v.rangeAccounting.levels = levels
	return nil
}

// setRangeOwnership returns handled=true for range-aware live predicates. It
// NEVER scans data or silently substitutes unknown totals for empty ranges.
func (v *Volume) setRangeOwnership(stamp any, include func(Key, bool) bool) (handled bool, err error) {
	delta, ok := stamp.(OwnershipRangeDelta)
	if !ok {
		return false, nil
	}
	if v.accounting == nil {
		return true, ErrRangeAccountingUnknown
	}
	changes, known := delta.ChangedOwnershipRanges(v.ownerStamp)
	if v.owned == nil || !known {
		selected := make(map[ID]bucketAllocation)
		for id, all := range v.accounting {
			if all.records == 0 {
				continue
			}
			count, exact, e := v.selectRangeOwnership(stamp, AccountingRange{Bucket: id})
			if e != nil {
				return true, e
			}
			if !exact {
				return true, ErrRangeAccountingUnknown
			}
			selected[id] = privateAccounting(count)
		}
		if err = v.registerAccountingRanges(stamp); err != nil {
			return true, err
		}
		v.owned, v.ownerStamp, v.ownerFilter = selected, stamp, include
		v.accountOwnerKey, v.accountOwnerKnown = ownershipKey(stamp, include)
		if v.observer != nil {
			v.observer(v.storageSnapshot(v.accounting, v.owned, v.sb))
		}
		return true, nil
	}
	if len(changes) == 0 {
		if err = v.registerAccountingRanges(stamp); err != nil {
			return true, err
		}
		v.ownerStamp, v.ownerFilter = stamp, include
		v.accountOwnerKey, v.accountOwnerKnown = ownershipKey(stamp, include)
		return true, nil
	}
	next := make(map[ID]bucketAllocation, len(v.owned))
	for id, a := range v.owned {
		next[id] = a
	}
	for i, change := range changes {
		r := change.Range
		if !validAccountingRange(r) {
			return true, ErrRange
		}
		for j := 0; j < i; j++ {
			other := changes[j].Range
			if other.Bucket == r.Bucket && (accountingRangeContains(other, r.Start) || accountingRangeContains(r, other.Start)) {
				return true, ErrRange
			}
		}
		totals, exact, e := v.rangeAccounting.query(r)
		if e != nil {
			return true, e
		}
		if !exact && v.accounting[r.Bucket].records == 0 {
			exact = true
		}
		if !exact {
			return true, ErrRangeAccountingUnknown
		}
		current := publicAccounting(next[r.Bucket])
		for _, part := range []struct {
			before, after bool
			count         AccountingTotals
		}{{change.BeforeOrdinary, change.AfterOrdinary, totals.Ordinary}, {change.BeforeImported, change.AfterImported, totals.Imported}} {
			part.count.ReplicaRecords = 0 // owned bucket allocation stores the five physical/quota counters only
			if part.before == part.after {
				continue
			}
			if part.after {
				current, e = addAccounting(current, part.count)
			} else {
				current, e = subAccounting(current, part.count)
			}
			if e != nil {
				return true, e
			}
		}
		next[r.Bucket] = privateAccounting(current)
	}
	if err = v.registerAccountingRanges(stamp); err != nil {
		return true, err
	}
	v.owned, v.ownerStamp, v.ownerFilter = next, stamp, include
	key, known := ownershipKey(stamp, include)
	v.accountOwnerKey, v.accountOwnerKnown = key, known
	if v.observer != nil {
		v.observer(v.storageSnapshot(v.accounting, v.owned, v.sb))
	}
	return true, nil
}

func publicAccountingRecord(r accountingRecord) AccountingTotals {
	a := publicAccounting(r.allocation)
	a.ReplicaRecords = r.replicaRecords
	return a
}

// Cache only aggregate bucket rows at one exact visible metadata generation.
// Repeated range queries do not repeatedly sort all buckets. Publication changes
// Generation before exposing counters, so a later accepted cut invalidates this
// immutable derived image without any I/O or per-object cache.
func (v *Volume) accountingBucketUsageLocked(id ID) (BucketStorage, bool) {
	v.accountMu.Lock()
	defer v.accountMu.Unlock()
	if v.rangeBucketUsage == nil || v.rangeBucketUsageGeneration != v.sb.Generation {
		image := make(map[ID]BucketStorage, len(v.accounting))
		for _, row := range v.usage(v.accounting, v.sb) {
			image[row.Bucket] = row
		}
		v.rangeBucketUsage, v.rangeBucketUsageGeneration = image, v.sb.Generation
	}
	row, ok := v.rangeBucketUsage[id]
	return row, ok
}

// QueryAccountingRangeDebit exactly preserves the source credit contract:
// owned bucket physical bytes MINUS the separately rounded owned complement.
// It differs by at most one byte from an independently floored range footprint.
func (v *Volume) QueryAccountingRangeDebit(r AccountingRange) (uint64, bool, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if !validAccountingRange(r) {
		return 0, false, ErrRange
	}
	if err := v.check(false); err != nil {
		return 0, false, err
	}
	if v.accounting == nil || v.owned == nil {
		return 0, false, nil
	}
	counts, known, err := v.rangeAccounting.query(r)
	if !known && err == nil && v.accounting[r.Bucket].records == 0 {
		known = true
	}
	if err != nil || !known {
		return 0, false, err
	}
	selected := AccountingTotals{}
	if r.PrefixBits == 0 {
		selected = publicAccounting(v.owned[r.Bucket])
	} else {
		proof, ok := v.ownerStamp.(OwnershipRangeTotals)
		if !ok {
			return 0, false, nil
		}
		ordinary, imported, exact := proof.OwnershipForRange(r)
		if !exact {
			return 0, false, nil
		}
		if ordinary {
			selected = counts.Ordinary
		}
		if imported {
			selected, err = addAccounting(selected, counts.Imported)
			if err != nil {
				return 0, false, err
			}
		}
	}
	if selected.Records == 0 {
		return 0, true, nil
	}
	all, owned := v.accounting[r.Bucket], v.owned[r.Bucket]
	if selected.Records > owned.records || owned.records > all.records || all.records == 0 {
		return 0, false, ErrCorrupt
	}
	full, ok := v.accountingBucketUsageLocked(r.Bucket)
	if !ok {
		return 0, false, ErrCorrupt
	}
	shared := full.Physical - all.payload - all.metadata
	floor := func(n uint64) uint64 {
		hi, lo := bits.Mul64(shared, n)
		q, _ := bits.Div64(hi, lo, all.records)
		return q
	}
	credit := floor(owned.records) - floor(owned.records-selected.Records)
	if math.MaxUint64-selected.Payload < selected.Metadata || math.MaxUint64-(selected.Payload+selected.Metadata) < credit {
		return 0, false, ErrCorrupt
	}
	return selected.Payload + selected.Metadata + credit, true, nil
}

// Initial owner installation can consume exact roots collected by the already
// required bootstrap census. It cannot manufacture split counts from a parent.
func (v *Volume) selectRangeOwnership(stamp any, r AccountingRange) (AccountingTotals, bool, error) {
	if proof, ok := stamp.(OwnershipRangeTotals); ok {
		ordinary, imported, uniform := proof.OwnershipForRange(r)
		if uniform {
			if !ordinary && !imported {
				return AccountingTotals{}, true, nil
			}
			total, known, err := v.rangeAccounting.query(r)
			if err != nil || !known {
				return AccountingTotals{}, false, err
			}
			var selected AccountingTotals
			if ordinary {
				selected = total.Ordinary
			}
			if imported {
				selected, err = addAccounting(selected, total.Imported)
			}
			return selected, err == nil, err
		}
	} else if r.PrefixBits == 0 {
		if proof, ok := stamp.(OwnershipBucketTotals); ok {
			own, known := proof.OwnershipForEntireBucket(r.Bucket)
			if known {
				if !own {
					return AccountingTotals{}, true, nil
				}
				return publicAccounting(v.accounting[r.Bucket]), true, nil
			}
		}
	}
	if _, ok := stamp.(OwnershipRangeTotals); !ok {
		return AccountingTotals{}, false, nil
	}
	if r.PrefixBits == 256 {
		return AccountingTotals{}, false, nil
	}
	left := r
	left.PrefixBits++
	right := left
	right.Start[int(r.PrefixBits/8)] |= byte(1 << uint(7-r.PrefixBits%8))
	a, known, err := v.selectRangeOwnership(stamp, left)
	if err != nil || !known {
		return AccountingTotals{}, false, err
	}
	b, known, err := v.selectRangeOwnership(stamp, right)
	if err != nil || !known {
		return AccountingTotals{}, false, err
	}
	sum, err := addAccounting(a, b)
	return sum, err == nil, err
}

func subRangeAccounting(a, b AccountingRangeTotals) (AccountingRangeTotals, error) {
	var err error
	a.Ordinary, err = subAccounting(a.Ordinary, b.Ordinary)
	if err != nil {
		return a, err
	}
	a.Imported, err = subAccounting(a.Imported, b.Imported)
	return a, err
}

// A root-coverage confirmation is explicit aggregate administration. Verify only
// existing bucket totals here; never walk an object tree or infer a split.
func (a *accountingRangeIndex) rootsWouldBeExact(all map[ID]bucketAllocation, override AccountingRange, total AccountingRangeTotals) bool {
	for id, expected := range all {
		if expected.records == 0 {
			continue
		}
		root := AccountingRange{Bucket: id}
		value := total
		if root != override {
			row := a.rows[root]
			if row == nil || !row.known {
				return false
			}
			value = row.totals
		}
		sum, err := addAccounting(value.Ordinary, value.Imported)
		if err != nil || privateAccounting(sum) != expected {
			return false
		}
	}
	return true
}

// AccountingRangeUnchanged reports whether the pinned prefix has seen any
// record publication, including same-length overwrites and request receipts.
func (v *Volume) AccountingRangeUnchanged(t AccountingRangeToken) bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	lease, ok := v.rangeAccountingLeases[t.scope]
	return ok && lease.r == t.Range && lease.sequence == t.sequence &&
		v.rangeAccounting != nil && v.rangeAccounting.rows[t.Range] == lease.row && lease.row.sequence == t.sequence
}

// A bounded, transient change set for a live transfer.
// It never blocks a publisher. Missing evidence invalidates the observation.
type rangeChanges struct {
	scope    uint64
	keys     map[ObjectID]RangeChange
	receipts int
	overflow bool
}

// RangeChange carries the staged length and any new replay receipts.
type RangeChange struct {
	Previous uint64
	Requests []ID
}
type rangeChange struct {
	request  ID
	key      Key
	invalid  bool
	object   ObjectID
	previous uint64
	valid    bool
}

// WatchRangeChanges starts at a validated snapshot. Only the observer that
// established the watch may consume it. A restart loses all observations.
func (v *Volume) WatchRangeChanges(t AccountingRangeToken) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	lease, ok := v.rangeAccountingLeases[t.scope]
	if !ok || lease.r != t.Range || lease.sequence != t.sequence || lease.row == nil || lease.row.sequence != t.sequence || lease.row.watch != nil || v.rangeAccounting == nil || v.rangeAccounting.rows[t.Range] != lease.row {
		return ErrBusy
	}
	lease.row.watch = &rangeChanges{scope: t.scope, keys: make(map[ObjectID]RangeChange)}
	return nil
}

// NextRangeChange selects one foreground publication ahead of normal copy
// work. The caller must transfer it or abandon this observation.
func (v *Volume) NextRangeChange(t AccountingRangeToken) (ObjectID, RangeChange, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if lease, ok := v.rangeAccountingLeases[t.scope]; ok {
		if w := lease.row.watch; w != nil && w.scope == t.scope && !w.overflow {
			for id, previous := range w.keys {
				delete(w.keys, id)
				w.receipts -= len(previous.Requests)
				return id, previous, true
			}
		}
	}
	return ObjectID{}, RangeChange{}, false
}

// SentRangeObject records the actual staged length if the key changed
// during transfer. It remains pending even for a same-length overwrite.
func (v *Volume) SentRangeObject(t *AccountingRangeToken, id ObjectID, length uint64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if lease, ok := v.rangeAccountingLeases[t.scope]; ok {
		if w := lease.row.watch; w != nil && w.scope == t.scope {
			if change, dirty := w.keys[id]; dirty {
				change.Previous = length
				w.keys[id] = change
			} else if len(w.keys) == 0 && !w.overflow && lease.sequence == t.sequence {
				// All publications observed so far are represented in this
				// stream. The release step still validates the token.
				t.sequence = lease.row.sequence
				lease.sequence = t.sequence
				v.rangeAccountingLeases[t.scope] = lease
			}
		}
	}
}

// TakeRangeChanges returns the previous lengths to debit from the import.
// The returned token must still be validated after resending these keys.
func (v *Volume) TakeRangeChanges(t *AccountingRangeToken) (map[ObjectID]RangeChange, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	lease, ok := v.rangeAccountingLeases[t.scope]
	if !ok || lease.r != t.Range || lease.sequence != t.sequence || lease.row == nil || v.rangeAccounting == nil || v.rangeAccounting.rows[t.Range] != lease.row {
		return nil, ErrBusy
	}
	w := lease.row.watch
	if w == nil || w.scope != t.scope || w.overflow {
		return nil, ErrBusy
	}
	lease.row.watch = nil
	t.sequence = lease.row.sequence
	lease.sequence = t.sequence
	v.rangeAccountingLeases[t.scope] = lease
	return w.keys, nil
}
