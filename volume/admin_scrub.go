// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"github.com/launix-de/stqr-storage/internal/stripelock"
)

// Scrub checks structural metadata from one immutable published root, then
// checks current per-object pinned payloads in bounded pages. Concurrent object
// replacement/deletion is skipped explicitly, never diagnosed as corruption.
func (v *Volume) Scrub() error {
	if err := v.scrubMetadata(); err != nil {
		return err
	}
	h, err := v.Open(false)
	if err != nil {
		return err
	}
	defer h.Close()
	var cursor *Key
	for {
		records, err := h.ScanObjects(cursor, 128)
		if err != nil {
			return err
		}
		if len(records) == 0 {
			break
		}
		for _, record := range records {
			if record.Info.Deleted {
				continue
			}
			pin, err := v.PinRead(record.Key, 0, ^uint64(0), nil)
			if errors.Is(err, ErrNotFound) || errors.Is(err, ErrBusy) {
				continue
			}
			if err != nil {
				return err
			}
			if err = scrubPinnedPayload(pin); err != nil {
				return err
			}
		}
		key := records[len(records)-1].Key
		cursor = &key
	}
	var after *ID
	for {
		records, err := h.ScanReplicaRecords(after, 128)
		if err != nil {
			return err
		}
		if len(records) == 0 {
			break
		}
		for _, record := range records {
			if record.object == 0 {
				continue
			}
			var set stripelock.Set
			set.Add(stripelock.Object(record.Request.Key.Bucket, record.Request.Key.Object), false)
			set.Add(stripelock.Identity(record.Request.ID[:]), false)
			guard := stripelock.Acquire(set)
			id := record.Request.ID
			pin, err := v.PinReadChecked(record.Request.Key, 0, ^uint64(0), Options{replicaRead: &id}, guard)
			guard.Close()
			if errors.Is(err, ErrNotFound) || errors.Is(err, ErrBusy) {
				continue
			}
			if err != nil {
				return err
			}
			if err = scrubPinnedPayload(pin); err != nil {
				return err
			}
		}
		id := records[len(records)-1].Request.ID
		after = &id
	}
	return nil
}

func scrubPinnedPayload(pin *PinnedRead) error {
	defer pin.Close()
	for _, extent := range pin.Extents() {
		if extent.Zero {
			continue
		}
		for off := uint64(0); off < extent.Length; {
			if !pin.Valid() {
				return nil
			}
			n := min(uint64(BlockSize), extent.Length-off)
			err := pin.WithRangeView(extent.Offset+off, n, func(ReadView) error { return nil })
			if err != nil {
				if !pin.Valid() {
					return nil
				}
				return err
			}
			off += n
		}
	}
	return nil
}

func (v *Volume) scrubMetadata() error {
	state, err := v.acquirePublishedRead()
	if err != nil {
		return err
	}
	defer state.release()
	old := &state.view
	scan := &Volume{dev: old.dev, sb: old.sb, limit: old.limit, cache: newCache(-1, 1), nodes: newNodeCache(-1, 1), immutableMetadata: true, canonicalMetadataGeneration: old.canonicalMetadataGeneration, pinnedLayers: old.pinnedLayers}
	scan.memoryBudget.Store(old.memoryBudget.Load())
	scope := v.newMetadataLease()
	defer scope.close()
	scan.metadataLease = scope
	scratch, err := v.reserveControl(1 << 20)
	if err != nil {
		return err
	}
	if scratch != nil {
		defer scratch.Release()
	}
	if err = treeWalk(scan.node, scan.sb.FreeRoot, func(treeEntry) error { return nil }); err != nil {
		return err
	}
	metadataCredit, err := v.reserveControl(scan.sb.LocalMetadataSize + PageSize)
	if err != nil {
		return err
	}
	_, _, err = scan.localMetadataLocked()
	if metadataCredit != nil {
		metadataCredit.Release()
	}
	if err != nil {
		return err
	}
	return scan.walkIndex(func(x indexEntry) error {
		defer func() { scope.close() }()
		switch x.Key[0] {
		case 0:
			_, err := scan.decodeObjectAt(x.Value, nil)
			return err
		case 1:
			_, err := scan.dedupeAt(x.Value)
			return err
		case 2:
			record, err := scan.replicaAt(x.Value)
			if err != nil || record.object == 0 {
				return err
			}
			_, err = scan.decodeObjectAt(record.object, nil)
			return err
		case 4:
			r, err := scan.replicaAt(x.Value)
			if err != nil {
				return err
			}
			if r.State != ReplicaPublished || r.IsAppend() || cleanupKey(r.Request.ID) != x.Key {
				return ErrCorrupt
			}
			return nil
		case 3:
			return nil
		default:
			return ErrCorrupt
		}
	})
}
