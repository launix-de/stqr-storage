// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"encoding/json"
	"errors"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"io"
	"sync"
)

// importBudgetReader reserves a conservative high-water envelope before a JSON
// decoder grows/reads its next buffer. Consumed frames do not accumulate charges;
// the decoder's largest reusable buffer remains charged until parsing finishes.
type importBudgetReader struct {
	source                  io.Reader
	volume                  *Volume
	read, consumed, charged uint64
	credits                 []*memorybudget.Credit
}

func (r *importBudgetReader) Read(dst []byte) (int, error) {
	n := min(len(dst), 64<<10)
	target := (r.read - r.consumed + uint64(n) + 512) * 4
	if target > r.charged {
		c, err := r.volume.reserveControl(target - r.charged)
		if err != nil {
			return 0, err
		}
		if c != nil {
			r.credits = append(r.credits, c)
		}
		r.charged = target
	}
	got, err := r.source.Read(dst[:n])
	r.read += uint64(got)
	return got, err
}
func (r *importBudgetReader) close() {
	for _, c := range r.credits {
		c.Release()
	}
	r.credits = nil
}

type nativeSnapshotObject struct {
	key         Key
	info        Info
	opts        Options
	reservation *ImportReservation
}

// Import validates the complete JSON snapshot into final private native extent
// reservations. Its terminal metadata transaction publishes all records together;
// malformed/cancelled input releases every claim and cannot expose partial data.
// Payload never passes through a second RAM volume or a temporary file.
func (v *Volume) Import(source io.Reader, codec *Compression) (err error) {
	if source == nil || codec != nil && !codec.valid() {
		return ErrRange
	}
	v.mu.Lock()
	if err = v.check(true); err != nil {
		v.mu.Unlock()
		return err
	}
	if v.sb.Objects != 0 || v.sb.Sequence != 0 || v.maintenance != 0 || v.compacting {
		v.mu.Unlock()
		return ErrBusy
	}
	if v.prepareCond == nil {
		v.prepareCond = sync.NewCond(&v.mu)
	}
	v.preparing = true
	v.mu.Unlock()
	defer func() { v.mu.Lock(); v.preparing = false; v.prepareCond.Broadcast(); v.mu.Unlock() }()
	input := &importBudgetReader{source: source, volume: v}
	defer input.close()
	decoder := json.NewDecoder(input)
	decode := func(frame *snapshotFrame) error {
		err := decoder.Decode(frame)
		input.consumed = uint64(decoder.InputOffset())
		if err != nil {
			if errors.Is(err, ErrBusy) {
				return err
			}
			return ErrCorrupt
		}
		return nil
	}
	var credits []*memorybudget.Credit
	charge := func(n uint64) error {
		c, e := v.reserveControl(n)
		if c != nil {
			credits = append(credits, c)
		}
		return e
	}
	defer func() {
		for _, c := range credits {
			c.Release()
		}
	}()
	var objects []nativeSnapshotObject
	var requests []snapshotFrame
	defer func() {
		for _, object := range objects {
			object.reservation.Abort()
		}
	}()
	seen := make(map[Key]bool)
	requestIDs := make(map[ID]bool)
	var metadata []byte
	var frame snapshotFrame
	if err = decode(&frame); err != nil || frame.Kind != "STQR-SNAPSHOT-2" {
		if err != nil {
			return err
		}
		return ErrCorrupt
	}
	current := -1
	for {
		frame = snapshotFrame{}
		if err = decode(&frame); err != nil {
			return err
		}
		switch frame.Kind {
		case "complete":
			if current != -1 {
				return ErrCorrupt
			}
			var extra any
			if e := decoder.Decode(&extra); e != io.EOF {
				if errors.Is(e, ErrBusy) {
					return e
				}
				return ErrCorrupt
			}
			return v.publishNativeSnapshot(objects, requests, metadata)
		case "local-metadata":
			if current != -1 || len(frame.Data) > MaxLocalMetadataBytes {
				return ErrCorrupt
			}
			if err = charge(uint64(len(frame.Data))); err != nil {
				return err
			}
			metadata = frame.Data
		case "object":
			if current != -1 || seen[frame.Key] || !frame.Info.Compression.valid() || frame.Info.Deleted && frame.Info.Length != 0 {
				return ErrCorrupt
			}
			if err = charge(2048); err != nil {
				return err
			}
			info := frame.Info
			if codec != nil {
				info.Compression = *codec
			}
			opts := Options{nativeImport: true, Compression: Codec(info.Compression), ImportShadow: frame.ImportShadow, restoreSegmented: frame.Segmented}
			reservation, e := v.BeginImport(frame.Key, info, opts, nil)
			if e != nil {
				return e
			}
			seen[frame.Key] = true
			objects = append(objects, nativeSnapshotObject{frame.Key, info, opts, reservation})
			current = len(objects) - 1
		case "data":
			if current < 0 || len(frame.Data) == 0 {
				return ErrCorrupt
			}
			part, e := objects[current].reservation.BeginExtent(frame.Offset, uint64(len(frame.Data)))
			if e != nil {
				return e
			}
			if _, e = part.WriteAt(frame.Data, 0); e != nil {
				return e
			}
		case "end":
			if current < 0 {
				return ErrCorrupt
			}
			if err = objects[current].reservation.Seal(); err != nil {
				return err
			}
			current = -1
		case "request":
			if current != -1 || frame.Request.ID == (ID{}) || requestIDs[frame.Request.ID] || !frame.Request.Result.Info.Compression.valid() {
				return ErrCorrupt
			}
			if err = charge(1024); err != nil {
				return err
			}
			requestIDs[frame.Request.ID] = true
			requests = append(requests, frame)
		default:
			return ErrCorrupt
		}
	}
}

func (v *Volume) publishNativeSnapshot(objects []nativeSnapshotObject, requests []snapshotFrame, metadata []byte) error {
	var set stripelock.Set
	for _, object := range objects {
		set.Add(stripelock.Object(object.key.Bucket, object.key.Object), true)
	}
	for _, frame := range requests {
		set.Add(stripelock.Identity(frame.Request.ID[:]), true)
	}
	guard := stripelock.Acquire(set)
	defer guard.Close()
	for _, object := range objects {
		if err := object.reservation.preparePublication(guard); err != nil {
			return err
		}
	}
	defer func() {
		for _, object := range objects {
			object.reservation.clearPrepared()
		}
	}()
	scratch, err := v.reserveControl(uint64(len(objects)+len(requests))*1024 + uint64(len(metadata))*2 + 64<<10)
	if err != nil {
		return err
	}
	if scratch != nil {
		defer scratch.Release()
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if err = v.check(false); err != nil {
		return err
	}
	if v.sb.Objects != 0 || v.sb.Sequence != 0 {
		return ErrBusy
	}
	var acquired []*ImportReservation
	defer func() {
		for _, reservation := range acquired {
			reservation.finish(false)
		}
	}()
	doneMetadata := v.scopedMetadata()
	defer doneMetadata()
	t := v.transaction()
	defer t.close()
	v.operationGuard = guard
	defer func() { v.operationGuard = nil }()
	for _, entry := range objects {
		if err = entry.reservation.acquire(v, entry.key, entry.info, entry.opts); err != nil {
			return err
		}
		// The enclosing Import owns every reservation until publication completes.
		// Drop only the transient adoption use; Abort retains/releases final claims.
		acquired = append(acquired, entry.reservation)
		spans, e := t.adoptImport(entry.reservation)
		if e != nil {
			return e
		}
		object := &object{Info: entry.info, Spans: spans, Segmented: entry.opts.restoreSegmented, importShadow: entry.opts.ImportShadow}
		if err = t.saveObject(entry.key, object); err != nil {
			return err
		}
		if !object.Info.Deleted {
			t.sb.Objects++
			t.sb.LogicalBytes, err = add(t.sb.LogicalBytes, object.Info.Length)
			if err != nil {
				return err
			}
		}
	}
	for _, frame := range requests {
		record := frame.Request
		if err = t.saveReceipt(record.ID, dedupe{Key: record.Key, Fingerprint: record.Fingerprint, Result: record.Result, importShadow: frame.ImportShadow}); err != nil {
			return err
		}
	}
	if err = t.replaceSnapshotMetadata(metadata); err != nil {
		return err
	}
	v.invalidateKeyMembership()
	return t.commit(false)
}

func (t *transaction) replaceSnapshotMetadata(data []byte) error {
	_, old, err := t.v.localMetadataLocked()
	if err != nil {
		return err
	}
	for _, off := range old {
		t.release(off, PageSize, true)
	}
	count := (len(data) + localMetadataPayload - 1) / localMetadataPayload
	offsets := make([]uint64, count)
	for i := range offsets {
		offsets[i], err = t.alloc(PageSize, true)
		if err != nil {
			return err
		}
	}
	for i, off := range offsets {
		page := make([]byte, PageSize)
		copy(page, "STQRMET1")
		copy(page[8:24], t.sb.Identity.VolumeID[:])
		if i+1 < len(offsets) {
			diskOrder.PutUint64(page[24:], offsets[i+1])
		}
		from := i * localMetadataPayload
		n := min(localMetadataPayload, len(data)-from)
		diskOrder.PutUint32(page[32:], uint32(n))
		copy(page[40:], data[from:from+n])
		diskOrder.PutUint32(page[PageSize-4:], checksum(page[:PageSize-4]))
		t.pages[off] = page
	}
	t.sb.LocalMetadataRoot = 0
	t.sb.LocalMetadataSize = uint64(len(data))
	if count > 0 {
		t.sb.LocalMetadataRoot = offsets[0]
	}
	return nil
}
