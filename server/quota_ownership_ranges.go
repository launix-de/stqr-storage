// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"sort"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// AccountingRanges names the immutable placement partition, never its objects.
// The volume reconstructs these counters during its existing startup census and
// adjusts them with each accepted mutation thereafter.
func (stamp quotaOwnershipStamp) AccountingRanges() []volume.AccountingRange {
	if stamp.standalone {
		return nil
	}
	var out []volume.AccountingRange
	if stamp.activity != nil {
		out = append(out, stamp.activity.Accounting...)
	}
	if stamp.placement != nil {
		for bucket := range stamp.placement.bounds {
			for _, e := range stamp.placement.bucketEntries(bucket) {
				out = append(out, volume.AccountingRange{Bucket: volume.ID(bucket), Start: volume.ObjectID(e.Start), PrefixBits: e.PrefixBits})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Bucket != out[j].Bucket {
			return bytes.Compare(out[i].Bucket[:], out[j].Bucket[:]) < 0
		}
		if out[i].Start != out[j].Start {
			return bytes.Compare(out[i].Start[:], out[j].Start[:]) < 0
		}
		return out[i].PrefixBits < out[j].PrefixBits
	})
	unique := out[:0]
	for _, row := range out {
		if len(unique) == 0 || unique[len(unique)-1] != row {
			unique = append(unique, row)
		}
	}
	return unique
}

func (stamp quotaOwnershipStamp) OwnershipForRange(r volume.AccountingRange) (ordinary, imported, known bool) {
	if stamp.standalone {
		return true, true, true
	}
	if r.PrefixBits > 256 {
		return false, false, false
	}
	if stamp.placement == nil {
		return false, false, true
	}
	e, ok := stamp.placement.lookup(client.ID(r.Bucket), client.ObjectID(r.Start))
	if !ok {
		// A partial map may start after this prefix. Absence at Start alone
		// cannot certify that the rest of the requested range is unowned.
		end, toEnd, err := client.RangeEnd(client.ObjectID(r.Start), r.PrefixBits)
		if err != nil {
			return false, false, false
		}
		for _, row := range stamp.placement.bucketEntries(client.ID(r.Bucket)) {
			if bytes.Compare(row.Start[:], r.Start[:]) > 0 && (toEnd || bytes.Compare(row.Start[:], end[:]) < 0) {
				return false, false, false
			}
		}
		return false, false, true
	}
	if e.PrefixBits > r.PrefixBits {
		return false, false, false
	}
	k := volume.Key{Bucket: r.Bucket, Object: r.Start}
	return stamp.includesRecord(k, false), stamp.includesRecord(k, true), true
}

// ChangedOwnershipRanges overlays the two prefix partitions. Only actual
// predicate changes are returned; map revisions, epochs and redundant splits
// do not request a census. Adjacent equal sibling changes are merged so a
// transferred parent's existing exact counter remains sufficient after splits.
func (stamp quotaOwnershipStamp) ChangedOwnershipRanges(previous any) ([]volume.AccountingOwnershipChange, bool) {
	before, ok := previous.(quotaOwnershipStamp)
	if !ok || stamp.general != before.general || stamp.standalone != before.standalone || stamp.node != before.node || stamp.volume != before.volume {
		return nil, false
	}
	if stamp.standalone {
		return nil, true
	}
	bucketSet := map[volume.ID]bool{}
	for _, image := range []*placementImage{before.placement, stamp.placement} {
		if image != nil {
			for bucket := range image.bounds {
				bucketSet[volume.ID(bucket)] = true
			}
		}
	}
	buckets := make([]volume.ID, 0, len(bucketSet))
	for bucket := range bucketSet {
		buckets = append(buckets, bucket)
	}
	sort.Slice(buckets, func(i, j int) bool { return bytes.Compare(buckets[i][:], buckets[j][:]) < 0 })
	var out []volume.AccountingOwnershipChange
	for _, bucket := range buckets {
		for _, partition := range ownershipPartition(bucket, before.placement, stamp.placement) {
			bits, start := partition.PrefixBits, client.ObjectID(partition.Start)
			k := volume.Key{Bucket: bucket, Object: volume.ObjectID(start)}
			c := volume.AccountingOwnershipChange{Range: volume.AccountingRange{Bucket: bucket, Start: k.Object, PrefixBits: bits}, BeforeOrdinary: before.includesRecord(k, false), BeforeImported: before.includesRecord(k, true), AfterOrdinary: stamp.includesRecord(k, false), AfterImported: stamp.includesRecord(k, true)}
			if c.BeforeOrdinary == c.AfterOrdinary && c.BeforeImported == c.AfterImported {
				continue
			}
			out = append(out, c)
			for len(out) > 1 {
				a, b := out[len(out)-2], out[len(out)-1]
				if a.Range.Bucket != b.Range.Bucket || a.Range.PrefixBits == 0 || a.Range.PrefixBits != b.Range.PrefixBits || a.BeforeOrdinary != b.BeforeOrdinary || a.BeforeImported != b.BeforeImported || a.AfterOrdinary != b.AfterOrdinary || a.AfterImported != b.AfterImported {
					break
				}
				bit := a.Range.PrefixBits - 1
				right := a.Range.Start
				mask := byte(1 << (7 - bit%8))
				if right[bit/8]&mask != 0 {
					break
				}
				right[bit/8] |= mask
				if right != b.Range.Start {
					break
				}
				a.Range.PrefixBits--
				out = append(out[:len(out)-2], a)
			}
		}
	}
	return out, true
}

// Server placement images contain a complete prefix partition per bucket
// (buildPlacement validates this). Overlaying the sorted leaf starts therefore
// yields their common refinement without expanding either tree or its objects.
func ownershipPartition(bucket volume.ID, images ...*placementImage) []volume.AccountingRange {
	starts := map[client.ObjectID]bool{}
	for _, image := range images {
		if image != nil {
			for _, entry := range image.bucketEntries(client.ID(bucket)) {
				starts[entry.Start] = true
			}
		}
	}
	out := make([]volume.AccountingRange, 0, len(starts))
	for start := range starts {
		bits := uint16(0)
		for _, image := range images {
			if image != nil {
				if e, ok := image.lookup(client.ID(bucket), start); ok && e.PrefixBits > bits {
					bits = e.PrefixBits
				}
			}
		}
		out = append(out, volume.AccountingRange{Bucket: bucket, Start: volume.ObjectID(start), PrefixBits: bits})
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Start[:], out[j].Start[:]) < 0 })
	return out
}
