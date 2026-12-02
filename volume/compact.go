// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"io"
)

func (v *Volume) Checkpoint() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if e := v.check(false); e != nil {
		return e
	}
	return v.sync()
}

// Compact uses bounded per-object phases. Normal object operations can run
// between moves. A crash-resumable move briefly fences this volume's writes,
// but never takes a process-wide or whole-volume object-stripe mask.
func (v *Volume) Compact() error {
	v.mu.Lock()
	if err := v.check(false); err != nil {
		v.mu.Unlock()
		return err
	}
	if v.compacting || v.preparing || v.maintenance != 0 || v.payloads.any() {
		v.mu.Unlock()
		return ErrBusy
	}
	v.compacting = true
	v.beginMaintenance()
	err := v.flushDeferred()
	v.endMaintenance()
	v.mu.Unlock()
	defer func() { v.mu.Lock(); v.compacting = false; v.mu.Unlock() }()
	if err != nil {
		return err
	}
	h, err := v.Open(false)
	if err != nil {
		return err
	}
	defer h.Close()
	for {
		v.mu.RLock()
		moving, key := v.sb.Moving, v.sb.MoveKey
		v.mu.RUnlock()
		if !moving {
			break
		}
		if _, err = runGuardedAction(h, key, ID{}, func(g *stripelock.Guard) (struct{}, error) { return struct{}{}, v.compactMoveStep(g) }); err != nil {
			return err
		}
	}
	for {
		moved := false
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
				didMove, err := runGuardedAction(h, record.Key, ID{}, func(g *stripelock.Guard) (bool, error) { return v.compactStartObject(record.Key, g) })
				if err != nil {
					return err
				}
				moved = moved || didMove
				for {
					v.mu.RLock()
					moving, key := v.sb.Moving, v.sb.MoveKey
					v.mu.RUnlock()
					if !moving {
						break
					}
					if _, err = runGuardedAction(h, key, ID{}, func(g *stripelock.Guard) (struct{}, error) { return struct{}{}, v.compactMoveStep(g) }); err != nil {
						return err
					}
				}
			}
			key := records[len(records)-1].Key
			cursor = &key
		}
		if !moved {
			return nil
		}
	}
}

func (v *Volume) compactStartObject(key Key, guard *stripelock.Guard) (bool, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.check(false); err != nil {
		return false, err
	}
	if v.preparing || v.maintenance != 0 || v.checkpointing || v.payloads.any() {
		return false, ErrBusy
	}
	v.beginMaintenance()
	defer v.endMaintenance()
	oldGuard := v.operationGuard
	v.operationGuard = guard
	defer func() { v.operationGuard = oldGuard }()
	done := v.scopedMetadata()
	defer done()
	if err := v.walkIndexBounds(indexKey{3}, indexKey{4}, func(indexEntry) error { return ErrBusy }); err != nil {
		return false, err
	}
	object, err := v.loadObject(key)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if objectAliases(object) {
		if err = v.rewriteObject(key, object, object.Info.Compression, Options{}); err != nil {
			return false, err
		}
		object, err = v.loadObject(key)
		if err != nil {
			return false, err
		}
	}
	if object.Info.Deleted {
		return false, nil
	}
	for i, span := range object.Spans {
		target, found, err := v.moveTarget(span)
		if err != nil {
			return false, err
		}
		if !found {
			continue
		}
		if err = v.beginMove(key, i, target); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

func (v *Volume) compactMoveStep(guard *stripelock.Guard) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.check(false); err != nil {
		return err
	}
	if !v.sb.Moving {
		return nil
	}
	if v.preparing || v.maintenance != 0 || v.checkpointing {
		return ErrBusy
	}
	v.beginMaintenance()
	defer v.endMaintenance()
	oldGuard := v.operationGuard
	v.operationGuard = guard
	defer func() { v.operationGuard = oldGuard }()
	done := v.scopedMetadata()
	defer done()
	return v.moveStepLocked()
}

func (v *Volume) scanObjectPage(after *Key, limit int) ([]ObjectRecord, error) {
	var out []ObjectRecord
	var cursor indexKey
	if after != nil {
		cursor = objectKey(*after)
	}
	e := v.walkIndexBounds(cursor, indexKey{1}, func(x indexEntry) error {
		if x.Key[0] != 0 || after != nil && !lessKey(cursor, x.Key) {
			return nil
		}
		k := x.Key.object()
		o, e := v.loadObject(k)
		if e != nil {
			return e
		}
		out = append(out, ObjectRecord{k, o.Info})
		if len(out) == limit {
			return stopTree
		}
		return nil
	})
	if e == stopTree {
		e = nil
	}
	return out, e
}
func (v *Volume) rewriteObject(k Key, old *object, codec Compression, opts Options) error {
	t := v.transaction()
	pieces := oldPieces(v, old, old.Info.Length, 0, 0)
	spans, e := v.stageReplicaPayload(t, pieces, codec)
	if e != nil {
		return e
	}
	o := cloneObject(old)
	releaseData(t, old)
	o.Spans = spans
	o.ListBlocks = nil
	o.ListHead = 0
	o.ListTail = 0
	o.Info.Compression = codec
	t.sb.ArenaUnused = arenaAfter(t.sb.ArenaUnused, old, o)
	if e = t.saveObject(k, o); e != nil {
		return e
	}
	if e = t.commitReserved(opts.UseGuaranteed, opts.InFlightAllowance, opts.GuaranteedAllowance); e != nil {
		return e
	}
	v.cache.remove(k)
	return nil
}
func (v *Volume) recompressLocked(k Key, codec Compression, opts Options) error {
	if busy, err := v.pending(k); err != nil {
		return err
	} else if busy {
		return ErrBusy
	}
	if !codec.valid() {
		return ErrRange
	}
	o, e := v.loadObject(k)
	if e != nil {
		return e
	}
	if o.Info.Deleted {
		return ErrNotFound
	}
	return v.rewriteObject(k, o, codec, opts)
}
func (v *Volume) scanLocked(bucket ID, start, end ObjectID, fn func(Key, Info) error) error {
	lower := objectKey(Key{Bucket: bucket, Object: start})
	upper := objectKey(Key{Bucket: bucket, Object: end})
	if end == (ObjectID{}) {
		for i := 16; i >= 0; i-- {
			upper[i]++
			if upper[i] != 0 {
				break
			}
		}
	}
	return v.walkIndexBounds(lower, upper, func(x indexEntry) error {
		if x.Key[0] != 0 {
			return nil
		}
		k := x.Key.object()
		if k.Bucket != bucket || bytes.Compare(k.Object[:], start[:]) < 0 || end != (ObjectID{}) && bytes.Compare(k.Object[:], end[:]) >= 0 {
			return nil
		}
		o, e := v.loadObject(k)
		if e != nil {
			return e
		}
		if o.Info.Deleted {
			return nil
		}
		return fn(k, o.Info)
	})
}

// Snapshot frames carry logical ranges, never physical offsets. Keeping a fixed
// chunk size also makes semantic export digests stable across format revisions.
type snapshotFrame struct {
	Kind         string
	Key          Key           `json:",omitzero"`
	Info         Info          `json:",omitzero"`
	Offset       uint64        `json:",omitzero"`
	Data         []byte        `json:",omitzero"`
	Request      RequestRecord `json:",omitzero"`
	Segmented    bool          `json:",omitzero"`
	ImportShadow bool          `json:",omitzero"`
}

func (v *Volume) copyToLocked(k Key, offset, length uint64, dst io.Writer) (uint64, error) {
	o, e := v.loadObject(k)
	if e != nil {
		return 0, e
	}
	if o.Info.Deleted {
		return 0, ErrNotFound
	}
	if offset > o.Info.Length {
		return 0, ErrRange
	}
	length = min(length, o.Info.Length-offset)
	var done uint64
	for done < length {
		n := min(uint64(BlockSize), length-done)
		view, err := v.objectReadView(o, offset+done, n)
		if err != nil {
			return done, err
		}
		written, err := view.WriteTo(dst)
		done += uint64(written)
		if err != nil {
			return done, err
		}
	}

	return done, nil
}
