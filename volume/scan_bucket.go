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
		scan := &Volume{sb: v.sb, limit: v.limit,
			dev:   &meteredIO{VolumeIO: &accountingContextIO{VolumeIO: v.dev, ctx: ctx}},
			cache: v.cache, nodes: v.nodes, overlay: v.overlay, deferred: v.deferred,
			staging: v.staging, stageStore: v.stageStore, fence: v.fence, checkpointing: v.checkpointing, pinnedLayers: v.pinnedLayers, immutableMetadata: v.immutableMetadata, canonicalMetadataGeneration: v.canonicalMetadataGeneration, metadataLease: v.metadataLease}
		scan.memoryBudget.Store(v.memoryBudget.Load())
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
		out := make([]ObjectRecord, 0, limit)
		stop := errors.New("range scan page complete")
		err := scan.walkIndexBounds(lower, upper, func(x indexEntry) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if x.Key[0] != 0 || exclusive && !lessKey(lower, x.Key) {
				return nil
			}
			k := x.Key.object()
			o, e := scan.loadIndexedObject(k, x.Value)
			if e != nil {
				return e
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			out = append(out, ObjectRecord{Key: k, Info: o.Info})
			if len(out) == limit {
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
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return out, nil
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

// loadIndexedObject reuses an entry already located by the checked index walk.
// The caller holds a read handle (or an immutable transaction view), so its
// pointer and the bounded object cache describe the same published snapshot.
// Cache misses retain the ordinary descriptor bounds and checksum validation.
func (v *Volume) loadIndexedObject(k Key, pointer uint64) (*object, error) {
	tag := v.metadataIdentity(pointer)
	if o := v.cache.getTagged(k, tag); o != nil {
		return o, nil
	}
	o, err := v.loadObjectAt(pointer)
	if err == nil {
		v.cache.putTagged(k, o, tag)
	}
	return o, err
}
