// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"encoding/binary"
	"sort"
)

const accountingRangeCacheEntry = 152 // bucket16+prefix32+bits2+reserved6+2*6*u64

// Snapshot only known counters. Unknown is not a zero row; observation leases
// and mutation sequence tokens are process-local and never restored as live.
func (v *Volume) encodeAccountingRanges() ([]byte, error) {
	if v.rangeAccounting == nil {
		return nil, nil
	}
	if v.rangeAccounting.cacheUnknown {
		return nil, ErrRangeAccountingUnknown
	}
	keys := make([]AccountingRange, 0, len(v.rangeAccounting.rows))
	for r, row := range v.rangeAccounting.rows {
		if row.known {
			keys = append(keys, r)
		}
	}
	if len(keys) > (accountingCacheLimit-8)/accountingRangeCacheEntry {
		return nil, ErrRange
	}
	for id, all := range v.accounting {
		if all.records == 0 {
			continue
		}
		root := v.rangeAccounting.rows[AccountingRange{Bucket: id}]
		if root == nil || !root.known {
			return nil, ErrRangeAccountingUnknown
		}
		sum, err := addRangeAccounting(root.totals, AccountingRangeTotals{})
		if err != nil {
			return nil, err
		}
		total, err := addAccounting(sum.Ordinary, sum.Imported)
		if err != nil || privateAccounting(total) != all {
			return nil, ErrCorrupt
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		if c := bytes.Compare(keys[i].Bucket[:], keys[j].Bucket[:]); c != 0 {
			return c < 0
		}
		if c := bytes.Compare(keys[i].Start[:], keys[j].Start[:]); c != 0 {
			return c < 0
		}
		return keys[i].PrefixBits < keys[j].PrefixBits
	})
	out := make([]byte, 8, 8+len(keys)*accountingRangeCacheEntry)
	binary.LittleEndian.PutUint64(out, uint64(len(keys)))
	for _, r := range keys {
		from := len(out)
		out = append(out, make([]byte, accountingRangeCacheEntry)...)
		raw := out[from:]
		copy(raw, r.Bucket[:])
		copy(raw[16:], r.Start[:])
		binary.LittleEndian.PutUint16(raw[48:], r.PrefixBits)
		pos := 56
		for _, a := range []AccountingTotals{v.rangeAccounting.rows[r].totals.Ordinary, v.rangeAccounting.rows[r].totals.Imported} {
			for _, n := range []uint64{a.Logical, a.Payload, a.Metadata, a.Records, a.Objects, a.ReplicaRecords} {
				binary.LittleEndian.PutUint64(raw[pos:], n)
				pos += 8
			}
		}
	}
	return out, nil
}
func decodeAccountingRanges(raw []byte, all map[ID]bucketAllocation) (*accountingRangeIndex, bool) {
	if len(raw) < 8 {
		return nil, false
	}
	count := binary.LittleEndian.Uint64(raw)
	limit := uint64((len(raw) - 8) / accountingRangeCacheEntry)
	if count != limit || uint64(len(raw)) != 8+count*accountingRangeCacheEntry {
		return nil, false
	}
	result := newAccountingRangeIndex()
	for i := uint64(0); i < count; i++ {
		p := raw[8+i*accountingRangeCacheEntry:]
		var r AccountingRange
		copy(r.Bucket[:], p[:16])
		copy(r.Start[:], p[16:48])
		r.PrefixBits = binary.LittleEndian.Uint16(p[48:])
		if !validAccountingRange(r) || !bytes.Equal(p[50:56], make([]byte, 6)) || result.rows[r] != nil {
			return nil, false
		}
		row := result.add(r)
		result.setKnown(row, true)
		pos := 56
		for _, a := range []*AccountingTotals{&row.totals.Ordinary, &row.totals.Imported} {
			values := []*uint64{&a.Logical, &a.Payload, &a.Metadata, &a.Records, &a.Objects, &a.ReplicaRecords}
			for _, n := range values {
				*n = binary.LittleEndian.Uint64(p[pos:])
				pos += 8
			}
			if a.Objects > a.Records || a.ReplicaRecords > a.Records {
				return nil, false
			}
		}
	}
	for id, full := range all {
		if full.records == 0 {
			continue
		}
		root := result.rows[AccountingRange{Bucket: id}]
		if root == nil || !root.known {
			return nil, false
		}
		total, err := addAccounting(root.totals.Ordinary, root.totals.Imported)
		if err != nil || privateAccounting(total) != full {
			return nil, false
		}
	}
	for r, row := range result.rows {
		if r.PrefixBits == 0 {
			// The physical map is exhaustive. An absent physical bucket can
			// retain a redundant zero scope, but never nonzero range facts.
			total, err := addAccounting(row.totals.Ordinary, row.totals.Imported)
			if err != nil || privateAccounting(total) != all[r.Bucket] {
				return nil, false
			}
			continue
		}
		root := result.rows[AccountingRange{Bucket: r.Bucket}]
		if root == nil {
			return nil, false
		}
		if _, err := subAccounting(root.totals.Ordinary, row.totals.Ordinary); err != nil {
			return nil, false
		}
		if _, err := subAccounting(root.totals.Imported, row.totals.Imported); err != nil {
			return nil, false
		}
	}
	return result, true
}
