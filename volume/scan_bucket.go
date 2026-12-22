// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"context"
	"errors"
	"sort"
)

// ScanBucketObjects pages live objects and tombstones in one bucket, strictly
// after the optional cursor. A nil cursor includes the zero object address.
func (h *Handle) ScanBucketObjects(bucket ID, after *ObjectID, limit int) ([]ObjectRecord, error) {
	return h.ScanBucketObjectsContext(context.Background(), bucket, after, limit)
}

// ScanBucketObjectsContext is the cancellable form of ScanBucketObjects.
// A cancelled scan returns no partial page. The caller still owns the handle
// and must close it; cancellation never releases another operation's lock.
func (h *Handle) ScanBucketObjectsContext(ctx context.Context, bucket ID, after *ObjectID, limit int) ([]ObjectRecord, error) {
	return h.ScanBucketRangeContext(ctx, bucket, ObjectID{}, ObjectID{}, true, after, limit)
}

// ScanBucketRange seeks directly to [start,end), avoiding unrelated object
// descriptors. toEnd denotes the end of this bucket's 256-bit address space.
func (h *Handle) ScanBucketRange(bucket ID, start, end ObjectID, toEnd bool, after *ObjectID, limit int) ([]ObjectRecord, error) {
	return h.ScanBucketRangeContext(context.Background(), bucket, start, end, toEnd, after, limit)
}

// ScanBucketRangeContext reads only the requested bounded metadata page. The
// original handle pins all borrowed mmap and overlay bytes. A separate metadata
// view avoids payload read-ahead and checks cancellation before backend reads;
// it neither starts a census nor changes the foreground mapping's advice.
func (h *Handle) ScanBucketRangeContext(ctx context.Context, bucket ID, start, end ObjectID, toEnd bool, after *ObjectID, limit int) ([]ObjectRecord, error) {
	if ctx == nil {
		return nil, ErrRange
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return withReadResolver(h, func(v *Volume) ([]ObjectRecord, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if limit < 1 || limit > 4096 || !toEnd && !lessKey(objectKey(Key{Bucket: bucket, Object: start}), objectKey(Key{Bucket: bucket, Object: end})) {
			return nil, ErrRange
		}
		lower := objectKey(Key{Bucket: bucket, Object: start})
		upper := objectKey(Key{Bucket: bucket, Object: end})
		if toEnd {
			upper = objectKey(Key{Bucket: bucket})
			for i := 16; i >= 0; i-- {
				upper[i]++
				if upper[i] != 0 {
					break
				}
			}
		}
		exclusive := false
		if after != nil {
			cursor := objectKey(Key{Bucket: bucket, Object: *after})
			if !lessKey(cursor, lower) {
				lower = cursor
				exclusive = true
			}
		}
		if !lessKey(lower, upper) {
			return nil, nil
		}
		return v.scanObjectPage(ctx, lower, upper, exclusive, limit)
	})
}

// ScanRequestRecords pages retry metadata without scanning preceding requests
// or the payload-object namespace. The optional cursor is strictly exclusive.
func (h *Handle) ScanRequestRecords(after *ID, limit int) ([]RequestRecord, error) {
	return withReadResolver(h, func(v *Volume) ([]RequestRecord, error) {
		if limit < 1 || limit > 4096 {
			return nil, ErrRange
		}
		var out []RequestRecord
		if v.sb.Format >= 6 && v.sb.ReceiptRoot != 0 {
			var lower indexKey
			if after != nil {
				lower = receiptKey(*after)
			}
			var upper indexKey
			for i := range upper {
				upper[i] = 0xff
			}
			stop := errors.New("receipt page complete")
			err := treeWalkBounds(v.node, v.sb.ReceiptRoot, lower, upper, 0, func(x treeEntry) error {
				if after != nil && !lessKey(lower, x.key) {
					return nil
				}
				var id ID
				copy(id[:], x.key[:16])
				if id == (ID{}) {
					return ErrCorrupt
				}
				receipt, err := v.dedupeAt(x.value)
				if err != nil {
					return err
				}
				out = append(out, RequestRecord{ID: id, Key: receipt.Key, Fingerprint: receipt.Fingerprint, Result: receipt.Result})
				if len(out) == limit {
					return stop
				}
				return nil
			})
			if errors.Is(err, stop) {
				err = nil
			}
			if err != nil || !v.sb.UpgradePending {
				return out, err
			}
		} else if v.sb.Format >= 6 && !v.sb.UpgradePending {
			return nil, nil
		}
		lower, upper := indexKey{1}, indexKey{2}
		if after != nil {
			lower = requestKey(*after)
		}
		legacy := make([]RequestRecord, 0, limit)
		stop := errors.New("request scan page complete")
		err := v.walkIndexBounds(lower, upper, func(x indexEntry) error {
			if after != nil && !lessKey(lower, x.Key) {
				return nil
			}
			var id ID
			copy(id[:], x.Key[1:17])
			if id == (ID{}) {
				return ErrCorrupt
			}
			receipt, err := v.dedupeAt(x.Value)
			if err != nil {
				return err
			}
			legacy = append(legacy, RequestRecord{ID: id, Key: receipt.Key, Fingerprint: receipt.Fingerprint, Result: receipt.Result})
			if len(legacy) == limit {
				return stop
			}
			return nil
		})
		if errors.Is(err, stop) {
			err = nil
		}
		if err != nil {
			return nil, err
		}
		out = append(out, legacy...)
		if v.sb.UpgradePending && v.sb.ReceiptRoot != 0 {
			sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].ID[:], out[j].ID[:]) < 0 })
		}
		if len(out) > limit {
			out = out[:limit]
		}
		return out, nil
	})
}

func (h *Handle) ScanReplicaRecords(after *ID, limit int) ([]ReplicaRecord, error) {
	return withReadResolver(h, func(v *Volume) ([]ReplicaRecord, error) {
		if limit < 1 || limit > 4096 {
			return nil, ErrRange
		}
		lower, upper := indexKey{2}, indexKey{3}
		if after != nil {
			lower = replicaKey(*after)
		}
		var out []ReplicaRecord
		stop := errors.New("replica scan page complete")
		err := v.walkIndexBounds(lower, upper, func(x indexEntry) error {
			if after != nil && !lessKey(lower, x.Key) {
				return nil
			}
			record, err := v.replicaAt(x.Value)
			if err != nil {
				return err
			}
			if x.Key != replicaKey(record.Request.ID) {
				return ErrCorrupt
			}
			out = append(out, record)
			if len(out) == limit {
				return stop
			}
			return nil
		})
		if errors.Is(err, stop) {
			err = nil
		}
		return out, err
	})
}

// Object keys occupy the first index namespace. Read only the fields
// exposed by inventory, without retaining spans or populating the object LRU.
func (v *Volume) scanObjectPage(ctx context.Context, lower, upper indexKey, exclusive bool, limit int) ([]ObjectRecord, error) {
	scan := metadataResolver(v, v.metadataLease)
	scan.dev = &meteredIO{VolumeIO: &accountingContextIO{VolumeIO: v.dev, ctx: ctx}}
	rows := make([]ObjectRecord, limit)
	n := 0
	stop := errors.New("scan complete")
	err := scan.walkRawIndex(&lower, &upper, func(key []byte, ptr uint64) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if exclusive && bytes.Equal(key, lower[:len(key)]) {
			return nil
		}
		info, err := scan.decodeLocatedObject(ptr, nil, &rows[n].readOffset)
		if err != nil {
			return err
		}
		row := &rows[n]
		copy(row.Key.Bucket[:], key[1:17])
		copy(row.Key.Object[:], key[17:])
		row.Info = info
		n++
		if n == limit {
			return stop
		}
		return nil
	})
	if err != nil && err != stop {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	return rows[:n], nil
}

// OrderForRead reorders a bounded page after its logical cursor has been
// captured. Explicit priority records (no scan hint) come first. The caller
// must still pin by key because a concurrent mutation can move the payload.
func OrderForRead(rows []ObjectRecord) {
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].readOffset < rows[j].readOffset })
}
