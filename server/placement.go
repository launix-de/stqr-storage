// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"encoding/binary"
	"hash/maphash"
	"maps"
	"slices"
	"sort"

	"github.com/launix-de/stqr-storage/client"
)

const placementHeaderBytes = 80
const placementLocationBytes = 40

// Headers and locations share one immutable allocation. Readers retain this
// image through their operation; publication replaces the image atomically.
type placementImage struct {
	// Only routing snapshots carry journal-derived overrides. Catalog images
	// and their shared COW tables are never modified by move completion.
	progress                         map[client.ID]*placementImage
	Membership, Generation, Revision uint64
	data                             []byte
	pins                             map[placementNodeKey][]client.ID
	bounds                           map[client.ID][2]int
	primaries                        map[client.ID]uint64
	counters                         map[client.ID]placementBucketCounters
	replication                      map[client.ID]bucketReplicationStatus
	underreplicatedBuckets           uint64
	failedRanges                     uint64
	hasRAMRuntime, hasReadCopies     bool
	replicationGroups                map[string]groupReplicationStatus
}

type placementNodeKey struct{ bucket, node client.ID }

func buildPlacement(patches []client.MapPatch) (*placementImage, error) {
	image := &placementImage{pins: make(map[placementNodeKey][]client.ID), bounds: make(map[client.ID][2]int), primaries: make(map[client.ID]uint64), counters: make(map[client.ID]placementBucketCounters)}
	pinned := make(map[placementNodeKey]map[client.ID]bool)
	// Only the range table is shared. Pins and accounting remain per bucket.
	var entries []client.RangeEntry
	var hash maphash.Hash
	tables := make(map[uint64][2]int)
	locations := 0
	for _, p := range patches {
		if err := p.Validate(); err != nil {
			return nil, err
		}
		if _, seen := image.bounds[p.Bucket]; p.Begin != (client.ObjectID{}) || !p.ToEnd || seen {
			return nil, client.ErrProtocol
		}
		if image.Membership == 0 {
			image.Membership = p.Membership
			image.Generation = p.Generation
			image.Revision = p.Revision
		} else if image.Membership != p.Membership || image.Generation != p.Generation || image.Revision != p.Revision {
			return nil, client.ErrProtocol
		}
		hash.Reset()
		n := 0
		for _, r := range p.Entries {
			n += len(r.Locations)
			for _, loc := range r.Locations {
				maphash.WriteComparable(&hash, loc)
			}
			image.hasReadCopies = image.hasReadCopies || hasReadCopy(r.Locations)
			image.hasRAMRuntime = image.hasRAMRuntime || r.Runtime != (client.ID{})
			counters := image.counters[p.Bucket]
			counters.unbound = counters.unbound || unboundPrimary(r)
			if counters.copies == nil {
				counters.copies = make(map[int]uint64)
			}
			copies := 0
			if r.State != 4 && r.State != 5 {
				for _, loc := range r.Locations {
					if loc.Role <= 1 && loc.Flags&readCopy == 0 {
						copies++
					}
				}
			}
			counters.copies[copies]++
			if int(r.State) < len(counters.states) {
				counters.states[r.State]++
			}
			image.counters[p.Bucket] = counters
			if r.State == 0 && len(r.Locations) > 1 {
				image.primaries[r.Locations[0].Node]++
			}
			if r.State == 4 || r.State == 5 {
				continue
			}
			for _, loc := range r.Locations {
				if loc.Role > 1 || loc.Volume == (client.ID{}) {
					continue
				}
				key := placementNodeKey{p.Bucket, loc.Node}
				if pinned[key] == nil {
					pinned[key] = make(map[client.ID]bool)
				}
				if !pinned[key][loc.Volume] {
					pinned[key][loc.Volume] = true
					image.pins[key] = append(image.pins[key], loc.Volume)
				}
			}
		}
		key := hash.Sum64()
		span, ok := tables[key]
		if !ok || !slices.EqualFunc(entries[span[0]:span[1]], p.Entries, func(a, b client.RangeEntry) bool {
			return a.Start == b.Start && a.PrefixBits == b.PrefixBits && a.State == b.State && a.Runtime == b.Runtime &&
				a.PolicyVersion == b.PolicyVersion && a.OwnerEpoch == b.OwnerEpoch && slices.Equal(a.Locations, b.Locations)
		}) {
			span = [2]int{len(entries), len(entries) + len(p.Entries)}
			entries = append(entries, p.Entries...)
			locations += n
			tables[key] = span
		}
		image.bounds[p.Bucket] = span
	}
	size := uint64(len(entries))*placementHeaderBytes + uint64(locations)*placementLocationBytes
	if size > 1<<30 {
		return nil, client.ErrProtocol
	}
	image.data = make([]byte, int(size))
	at := len(entries) * placementHeaderBytes
	for i, r := range entries {
		b := image.data[i*placementHeaderBytes : (i+1)*placementHeaderBytes]
		copy(b, r.Start[:])
		binary.LittleEndian.PutUint16(b[32:], r.PrefixBits)
		b[34] = r.State
		binary.LittleEndian.PutUint64(b[40:], r.PolicyVersion)
		binary.LittleEndian.PutUint64(b[48:], r.OwnerEpoch)
		copy(b[56:], r.Runtime[:])
		binary.LittleEndian.PutUint32(b[72:], uint32(at))
		binary.LittleEndian.PutUint32(b[76:], uint32(len(r.Locations)))
		for _, loc := range r.Locations {
			b = image.data[at : at+placementLocationBytes]
			copy(b, loc.Node[:])
			copy(b[16:], loc.Volume[:])
			b[32] = loc.Role
			b[33] = loc.Class
			binary.LittleEndian.PutUint16(b[34:], loc.Fragment)
			binary.LittleEndian.PutUint32(b[36:], loc.Flags)
			at += placementLocationBytes
		}
	}
	return image, nil
}
func (p *placementImage) entry(i int) client.RangeEntry {
	b := p.data[i*placementHeaderBytes : (i+1)*placementHeaderBytes]
	r := client.RangeEntry{PrefixBits: binary.LittleEndian.Uint16(b[32:]), State: b[34], PolicyVersion: binary.LittleEndian.Uint64(b[40:]), OwnerEpoch: binary.LittleEndian.Uint64(b[48:])}
	copy(r.Start[:], b[:32])
	copy(r.Runtime[:], b[56:72])
	at, count := int(binary.LittleEndian.Uint32(b[72:])), int(binary.LittleEndian.Uint32(b[76:]))
	r.Locations = make([]client.Location, count)
	for i := range r.Locations {
		b = p.data[at : at+placementLocationBytes]
		loc := &r.Locations[i]
		copy(loc.Node[:], b[:16])
		copy(loc.Volume[:], b[16:32])
		loc.Role = b[32]
		loc.Class = b[33]
		loc.Fragment = binary.LittleEndian.Uint16(b[34:])
		loc.Flags = binary.LittleEndian.Uint32(b[36:])
		at += placementLocationBytes
	}
	return r
}
func (p *placementImage) position(bucket client.ID, hash client.ObjectID) int {
	if p == nil {
		return -1
	}
	span := p.bounds[bucket]
	if span[0] == span[1] {
		return -1
	}
	i := span[0] + sort.Search(span[1]-span[0], func(j int) bool {
		b := p.data[(span[0]+j)*placementHeaderBytes:]
		return bytes.Compare(b[:32], hash[:]) > 0
	}) - 1
	return i
}
func (p *placementImage) lookup(bucket client.ID, hash client.ObjectID) (client.RangeEntry, bool) {
	if p != nil && p.progress[bucket] != nil {
		p = p.progress[bucket]
	}
	i := p.position(bucket, hash)
	if i < 0 {
		return client.RangeEntry{}, false
	}
	entry := p.entry(i)
	return entry, true
}
func (p *placementImage) metricKey(bucket client.ID, hash client.ObjectID) (rangeMetricKey, bool) {
	if p != nil && p.progress[bucket] != nil {
		p = p.progress[bucket]
	}
	i := p.position(bucket, hash)
	if i < 0 {
		return rangeMetricKey{}, false
	}
	header := p.data[i*placementHeaderBytes:]
	if header[34] != 0 {
		return rangeMetricKey{}, false
	}
	key := rangeMetricKey{bucket: bucket, bits: binary.LittleEndian.Uint16(header[32:])}
	copy(key.start[:], header[:32])
	return key, true
}
func (p *placementImage) bucketEntries(bucket client.ID) []client.RangeEntry {
	if p != nil && p.progress[bucket] != nil {
		p = p.progress[bucket]
	}
	if p == nil {
		return nil
	}
	span := p.bounds[bucket]
	var out []client.RangeEntry
	for i := span[0]; i < span[1]; i++ {
		out = append(out, p.entry(i))
	}
	return out
}

func (base *placementImage) withProgress(view *systemView, changes map[client.ID][]client.RangeEntry) (*placementImage, error) {
	if len(changes) == 0 {
		return base, nil
	}
	out := *base
	out.progress = maps.Clone(base.progress)
	if out.progress == nil {
		out.progress = make(map[client.ID]*placementImage)
	}
	out.pins = maps.Clone(base.pins)
	out.primaries = maps.Clone(base.primaries)
	out.counters = maps.Clone(base.counters)
	for _, patch := range view.patches {
		id := patch.Bucket
		rows, ok := changes[id]
		if !ok {
			continue
		}
		patch.Entries = rows
		delta, err := buildPlacement([]client.MapPatch{patch})
		if err != nil {
			return nil, err
		}
		out.hasReadCopies = out.hasReadCopies || delta.hasReadCopies
		for _, old := range base.bucketEntries(id) {
			if old.State == 0 && len(old.Locations) > 1 {
				out.primaries[old.Locations[0].Node]--
			}
			for _, loc := range old.Locations {
				delete(out.pins, placementNodeKey{id, loc.Node})
			}
		}
		maps.Copy(out.pins, delta.pins)
		for node, n := range delta.primaries {
			out.primaries[node] += n
		}
		out.counters[id] = delta.counters[id]
		out.progress[id] = delta
	}
	out.prepareReplicationStatus(view)
	return &out, nil
}
