// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"context"
	"errors"
)

// The secondary tree references the same descriptors as the request-ID
// indexes. It never owns the record and participates in the same redo commit.
func outcomeKey(kind byte, k Key, id ID) (x indexKey) {
	x[0] = kind
	copy(x[1:17], k.Bucket[:])
	copy(x[17:49], k.Object[:])
	copy(x[49:], id[:])
	return
}
func (t *transaction) linkOutcome(kind byte, k Key, id ID, ptr uint64) error {
	if t.sb.Format < 8 {
		return nil
	}
	if t.sb.OutcomeRoot == 0 {
		root, err := t.metaPage()
		if err != nil {
			return err
		}
		t.putNode(root, treeNode{kind: treeOutcomes})
		t.sb.OutcomeRoot = root
	}
	return t.set(&t.sb.OutcomeRoot, outcomeKey(kind, k, id), ptr)
}
func (t *transaction) unlinkOutcome(kind byte, k Key, id ID) error {
	if t.sb.OutcomeRoot == 0 {
		return nil
	}
	x := outcomeKey(kind, k, id)
	if t.sb.OutcomeBackfill != 0 {
		ptr, err := treeLookup(t.node, t.sb.OutcomeRoot, x)
		if err != nil || ptr == 0 {
			return err
		}
	}
	return t.remove(&t.sb.OutcomeRoot, x)
}

// A pre-v8 volume builds this index only when a handoff first needs it.
// Each batch advances the durable cursor in the same transaction. New writes
// and removals maintain both sides even behind the cursor.
func (v *Volume) EnsureOutcomeIndex(ctx context.Context) error {
	if v.Header().OutcomeBackfill == 0 {
		return nil
	}
	h, err := v.Open(true)
	if err != nil {
		return err
	}
	defer h.Close()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		done, err := withHandle(h, true, func(v *Volume) (bool, error) {
			kind := v.sb.OutcomeBackfill
			if kind == 0 {
				return true, nil
			}
			if v.sb.UpgradePending {
				return false, ErrBusy
			}
			t := v.transaction()
			defer t.close()
			n := 0
			stop := errors.New("outcome index batch complete")
			lower := requestKey(v.sb.OutcomeCursor)
			lower[0] = kind
			err := v.walkIndexBounds(lower, indexKey{kind + 1}, func(e indexEntry) error {
				if e.Key == lower {
					return nil
				}
				id := ID(e.Key[1:17])
				t.sb.OutcomeCursor = id
				n++
				if kind == 1 {
					rec, err := v.dedupeAt(e.Value)
					if err != nil {
						return err
					}
					if err = t.linkOutcome(kind, rec.Key, id, e.Value); err != nil {
						return err
					}
				} else {
					rec, err := v.replicaAt(e.Value)
					if err != nil {
						return err
					}
					if rec.State == ReplicaAborted {
						if err = t.linkOutcome(kind, rec.Request.Key, id, e.Value); err != nil {
							return err
						}
					}
				}
				if n == 64 {
					return stop
				}
				return nil
			})
			if err == nil {
				t.sb.OutcomeCursor = ID{}
				t.sb.OutcomeBackfill = (kind + 1) % 3
			} else if err != stop {
				return false, err
			}
			return t.sb.OutcomeBackfill == 0, t.commit(false)
		})
		if err != nil || done {
			return err
		}
	}
}

func outcomePage[T any](h *Handle, r AccountingRange, kind byte, after *RequestRecord, limit int, decode func(*Volume, treeEntry) (T, error)) ([]T, error) {
	if !validAccountingRange(r) || limit < 1 || limit > 4096 {
		return nil, ErrRange
	}
	return withReadResolver(h, func(v *Volume) ([]T, error) {
		if v.sb.OutcomeBackfill != 0 || v.sb.Format < 8 {
			return nil, ErrBusy
		}
		if v.sb.OutcomeRoot == 0 {
			return nil, nil
		}
		lower := outcomeKey(kind, Key{Bucket: r.Bucket, Object: r.Start}, ID{})
		upper := lower
		for bit := 136 + int(r.PrefixBits); bit < len(upper)*8; bit++ {
			upper[bit/8] |= 128 >> uint(bit%8)
		}
		for i := len(upper) - 1; i >= 0; i-- {
			upper[i]++
			if upper[i] != 0 {
				break
			}
		}
		if after != nil {
			if after.Key.Bucket != r.Bucket || !accountingRangeContains(r, after.Key.Object) {
				return nil, ErrRange
			}
			lower = outcomeKey(kind, after.Key, after.ID)
		}
		var out []T
		stop := errors.New("outcome page complete")
		err := treeWalkBounds(v.node, v.sb.OutcomeRoot, lower, upper, 0, func(e treeEntry) error {
			if after != nil && e.key == lower {
				return nil
			}
			record, err := decode(v, e)
			if err != nil {
				return err
			}
			out = append(out, record)
			if len(out) == limit {
				return stop
			}
			return nil
		})
		if err == stop {
			err = nil
		}
		return out, err
	})
}

func (h *Handle) ScanRequestRange(r AccountingRange, after *RequestRecord, limit int) ([]RequestRecord, error) {
	return outcomePage(h, r, 1, after, limit, func(v *Volume, e treeEntry) (RequestRecord, error) {
		d, err := v.dedupeAt(e.value)
		if err == nil && d.Key != e.key.object() {
			err = ErrCorrupt
		}
		return RequestRecord{ID: ID(e.key[49:]), Key: d.Key, Fingerprint: d.Fingerprint, Result: d.Result}, err
	})
}
func (h *Handle) ScanAbortRange(r AccountingRange, after *RequestRecord, limit int) ([]ReplicaRecord, error) {
	return outcomePage(h, r, 2, after, limit, func(v *Volume, e treeEntry) (ReplicaRecord, error) {
		d, err := v.replicaAt(e.value)
		if err == nil && (d.State != ReplicaAborted || d.Request.Key != e.key.object() || d.Request.ID != ID(e.key[49:])) {
			err = ErrCorrupt
		}
		return d, err
	})
}
