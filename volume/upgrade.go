// SPDX-License-Identifier: GPL-3.0-only
package volume

import "errors"

// upgradeFormat makes the new superblock durable before publishing any compact
// records. Every batch is a normal redo transaction. A crash resumes from the
// remaining old entries; no object or receipt-sized in-memory directory is built.
func (v *Volume) upgradeFormat() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.flushDeferred(); err != nil {
		return err
	}
	if v.sb.Format < FormatVersion {
		prior := v.sb
		t := v.transaction()
		t.sb.Format = FormatVersion
		if prior.Format < 8 {
			t.sb.OutcomeBackfill = 1
		}
		// Format 7 retires payload CRCs without rewriting existing objects.
		t.sb.UpgradePending = t.sb.UpgradePending || v.sb.Format < 6
		if err := t.commit(false); err != nil {
			t.close()
			return err
		}
		v.rememberAccountingUpgrade(prior)
	}
	if !v.sb.UpgradePending {
		return nil
	}
	var after *indexKey
	batchLimit := 64
objectBatches:
	for {
		var entries []indexEntry
		stop := errors.New("upgrade object batch complete")
		lower, upper := indexKey{}, indexKey{1}
		if after != nil {
			lower = *after
		}
		err := v.walkIndexBounds(lower, upper, func(x indexEntry) error {
			if after != nil && !lessKey(*after, x.Key) {
				return nil
			}
			entries = append(entries, x)
			if len(entries) == batchLimit {
				return stop
			}
			return nil
		})
		if err != nil && !errors.Is(err, stop) {
			return err
		}
		if len(entries) == 0 {
			break
		}
		t := v.transaction()
		changed := false
		for _, entry := range entries {
			o, err := v.loadObjectAt(entry.Value)
			if err != nil {
				t.close()
				return err
			}
			if o.Size < objectHeader || o.Segmented || o.Info.Deleted || o.importShadow || len(o.Spans) > 1 || len(o.Spans) == 0 && o.Info.Length != 0 {
				continue
			}
			if len(o.Spans) == 1 {
				s := o.Spans[0]
				if s.Offset != 0 || s.Length != o.Info.Length || s.Stored != s.Length || s.Checksums != 0 || s.Skip != 0 || s.Direct || s.Capacity > uint64(^uint32(0)) {
					continue
				}
			}
			if err := t.saveObject(entry.Key.object(), o); err != nil {
				t.close()
				if errors.Is(err, ErrFull) && batchLimit > 1 {
					batchLimit = max(1, batchLimit/2)
					continue objectBatches
				}
				if errors.Is(err, ErrFull) {
					cursor := entries[0].Key
					after = &cursor
					continue objectBatches // Legacy OBJ2 stays readable until rewritten.
				}
				return err
			}
			changed = true
		}
		if changed {
			if err := t.commit(false); err != nil {
				t.close()
				if errors.Is(err, ErrFull) && batchLimit > 1 {
					batchLimit = max(1, batchLimit/2)
					continue objectBatches
				}
				if errors.Is(err, ErrFull) {
					cursor := entries[0].Key
					after = &cursor
					continue objectBatches // No metadata page is available for this shrink.
				}
				return err
			}
			for _, entry := range entries {
				v.cache.remove(entry.Key.object())
			}
		} else {
			t.close()
		}
		cursor := entries[len(entries)-1].Key
		after = &cursor
	}
	for {
		var entries []indexEntry
		stop := errors.New("upgrade receipt batch complete")
		err := v.walkIndexBounds(indexKey{1}, indexKey{2}, func(x indexEntry) error {
			entries = append(entries, x)
			if len(entries) == 64 {
				return stop
			}
			return nil
		})
		if err != nil && !errors.Is(err, stop) {
			return err
		}
		if len(entries) == 0 {
			break
		}
		t := v.transaction()
		for _, entry := range entries {
			var id ID
			copy(id[:], entry.Key[1:17])
			if id == (ID{}) {
				t.close()
				return ErrCorrupt
			}
			d, e := v.dedupeAt(entry.Value)
			if e != nil {
				t.close()
				return e
			}
			if err := t.linkReceipt(id, entry.Value, d.Key); err != nil {
				t.close()
				return err
			}
			if err := t.remove(&t.sb.ObjectRoot, entry.Key); err != nil {
				t.close()
				return err
			}
		}
		if err := t.commit(false); err != nil {
			t.close()
			return err
		}
	}
	t := v.transaction()
	t.sb.UpgradePending = false
	if err := t.commit(false); err != nil {
		t.close()
		return err
	}
	return nil
}

// Both a live upgrade and recovery after an interrupted deployment have the
// same proof: an actual prior header and its exact header-only successor.
// Never synthesize a predecessor from the current allocation counters.
func (v *Volume) rememberAccountingUpgrade(prior Superblock) {
	if (prior.Format != 6 && prior.Format != 7 && prior.Format != 8) || prior.UpgradePending || prior.Moving || v.sb.Format != FormatVersion {
		return
	}
	expected := prior
	expected.Format = FormatVersion
	if prior.Format < 8 {
		expected.OutcomeBackfill = 1
	}
	expected.Generation++
	expected.Sequence++
	if v.sb != expected {
		return
	}
	before, err1 := accountingDigestFor(prior)
	after, err2 := v.accountingDigest()
	if err1 == nil && err2 == nil {
		v.accountUpgrade = &struct{ before, after [32]byte }{before, after}
	}
}
