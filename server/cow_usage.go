// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"maps"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Keep a bounded partition, never an object index. Fresh ranges use a
// one-byte histogram so the first splits can be charged without enumeration.
// A received handoff supplies an exact total only for its own prefix.
type logicalSlice struct {
	start client.ObjectID
	bits  uint16
}
type logicalSlices map[logicalSlice]uint64

func (x logicalSlice) contains(id client.ObjectID) bool {
	return (rangePlan{Moving: client.RangeEntry{Start: x.start, PrefixBits: x.bits}}).contains(volume.ObjectID(id))
}
func (m logicalSlices) sum(x logicalSlice) (uint64, bool) {
	var total uint64
	for k, n := range m {
		if k.bits < x.bits && k.contains(x.start) {
			return 0, false
		}
		if x.contains(k.start) {
			total += n
		}
	}
	return total, true
}

func (u *bucketUsage) adjustSlice(key volume.ObjectID, old, next uint64, row client.RangeEntry) {
	if old == next {
		return
	}
	k := logicalSlice{row.Start, row.PrefixBits}
	if k.bits < 8 {
		if _, coarse := u.slices[k]; !coarse {
			k = logicalSlice{client.ObjectID{key[0]}, 8}
		}
	}
	if old > u.slices[k] {
		// A cold aggregate cannot be subdivided by inference.
		u.slices = nil
		return
	}
	if u.slices == nil {
		if u.bytes != 0 {
			return
		}
		u.slices = logicalSlices{}
	}
	if n := u.slices[k] - old + next; n == 0 {
		delete(u.slices, k)
	} else {
		u.slices[k] = n
	}
}

func (b *Bucket) cloneSlices(n uint64) logicalSlices {
	u := &b.usage
	u.mu.Lock()
	defer u.mu.Unlock()
	if !u.valid || n != u.bytes {
		return nil
	}
	if total, ok := u.slices.sum(logicalSlice{}); ok && total == n {
		return maps.Clone(u.slices)
	}
	// After reopening a non-inheriting source its maintained volume counters
	// are authoritative. Never substitute physical records for inherited data.
	d := b.storageDescription()
	for _, edge := range d.ClonePeers {
		if edge.Direction != "child" {
			return nil
		}
	}
	s := b.server
	if s.controller == nil {
		return nil
	}
	out := logicalSlices{}
	for _, row := range s.placement.Load().bucketEntries(client.ID(b.ID())) {
		if len(row.Locations) == 0 {
			return nil
		}
		loc := row.Locations[0]
		if !s.cowLocal(loc.Node) {
			continue
		}
		s.mu.RLock()
		v := s.volumes[loc.Volume.String()]
		s.mu.RUnlock()
		if v == nil {
			return nil
		}
		usage, ok, err := v.store.TryQueryAccountingRange(volume.AccountingRange{Bucket: b.ID(), Start: volume.ObjectID(row.Start), PrefixBits: row.PrefixBits})
		if err != nil || !ok {
			return nil
		}
		if value := usage.Ordinary.Logical + usage.Imported.Logical; value != 0 {
			out[logicalSlice{row.Start, row.PrefixBits}] = value
		}
	}
	if total, _ := out.sum(logicalSlice{}); total != n {
		return nil
	}
	return out
}
func (u *bucketUsage) applySliceCut(cut userQuotaHandoffCut, node client.ID) {
	p := cut.Plan
	x := logicalSlice{p.Moving.Start, p.Moving.PrefixBits}
	if p.Source == node {
		if n, ok := u.slices.sum(x); !ok || n != cut.LogicalUsed {
			u.slices = nil
			return
		}
		for k := range u.slices {
			if x.contains(k.start) {
				delete(u.slices, k)
			}
		}
	}
	if p.Target == node && cut.LogicalUsed != 0 {
		if u.slices == nil {
			u.slices = logicalSlices{}
		}
		u.slices[x] = cut.LogicalUsed
	}
}
