// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"github.com/launix-de/stqr-storage/internal/stripelock"
)

// beginMove reserves only the free prefix of a leftward move. Source/destination
// may overlap: each page and the move cursor commit in one redo transaction.
// A power cut resumes the cursor before any client can access the volume.
func (v *Volume) beginMove(k Key, index int, destination uint64) error {
	o, e := v.loadObject(k)
	if e != nil {
		return e
	}
	s := o.Spans[index]
	if destination >= s.Location || s.Capacity == 0 {
		return ErrRange
	}
	reserve := min(s.Capacity, s.Location-destination)
	t := v.transaction()
	t.busy = append(t.busy, allocation{destination, reserve, false})
	if e = t.claim(destination, reserve); e != nil {
		return e
	}
	t.sb.FreeBytes -= reserve
	t.sb.PayloadBytes += reserve
	t.sb.Moving = true
	t.sb.MoveKey = k
	t.sb.MoveFrom = s.Location
	t.sb.MoveTo = destination
	t.sb.MoveLength = s.Capacity
	t.sb.MoveDone = 0
	t.sb.MoveSpan = uint64(index)
	if e = t.commit(true); e != nil {
		return e
	}
	return nil
}

// Startup owns the unopened volume exclusively; live compaction instead
// releases/reacquires its object mask between bounded moveStepLocked calls.
func (v *Volume) resumeMoveLocked() error {
	for v.sb.Moving {
		var mask stripelock.Set
		mask.Add(stripelock.Object(v.sb.MoveKey.Bucket, v.sb.MoveKey.Object), true)
		for {
			ownMetadata := v.metadataLease
			v.metadataLease = nil
			v.mu.Unlock()
			guard := stripelock.Acquire(mask)
			v.mu.Lock()
			v.metadataLease = ownMetadata
			oldGuard := v.operationGuard
			v.operationGuard = guard
			err := v.moveStepLocked()
			v.operationGuard = oldGuard
			guard.Close()
			var required *StripeRequirementsError
			var published *PublicationError
			if errors.As(err, &required) && !errors.As(err, &published) {
				for _, index := range required.Writes {
					mask.Add(index, true)
				}
				continue
			}
			if err != nil {
				return err
			}
			break
		}
	}
	return nil
}

func (v *Volume) moveStepLocked() error {
	if v.sb.Moving && v.sb.MoveDone < v.sb.MoveLength {
		s := v.sb
		n := min(uint64(PageSize), s.MoveLength-s.MoveDone)
		scratch, err := v.reserveControl(n + 3*PageSize)
		if err != nil {
			return err
		}
		if scratch != nil {
			defer scratch.Release()
		}
		shadow, err := v.pinPayloadResolver(nil, 0, 0)
		if err != nil {
			return err
		}
		defer func() {
			for _, root := range shadow.pinnedLayers {
				pageRelease(root)
			}
		}()
		shadow.operationParentGuard = v.operationGuard
		shadow.metadataLease = v.metadataLease
		shadow.memoryBudget.Store(v.memoryBudget.Load())
		sourcePin := v.readPins.add([]allocation{{s.MoveFrom + s.MoveDone, n, false}})
		ownedMetadata := v.metadataLease
		v.metadataLease = nil
		v.mu.Unlock()
		bytes := make([]byte, n)
		err = shadow.readBytes(bytes, s.MoveFrom+s.MoveDone)
		private := shadow.transaction()
		if err == nil {
			err = private.patch(s.MoveTo+s.MoveDone, bytes)
		}
		v.mu.Lock()
		v.metadataLease = ownedMetadata
		v.readPins.release(sourcePin)
		defer private.close()
		if err != nil {
			return err
		}
		if err = v.check(false); err != nil {
			return err
		}
		if v.sb.MoveKey != s.MoveKey || v.sb.MoveDone != s.MoveDone || v.sb.MoveFrom != s.MoveFrom || v.sb.MoveTo != s.MoveTo || !v.sb.Moving {
			return ErrBusy
		}
		t := v.transaction()
		defer t.close()
		t.pages = private.pages
		private.pages = nil
		t.pageGuard = private.pageGuard
		private.pageGuard = nil
		t.sb.MoveDone += n
		return t.commit(true)
	}

	if !v.sb.Moving {
		return nil
	}
	s := v.sb
	o, e := v.loadObject(s.MoveKey)
	if e != nil {
		return e
	}
	if s.MoveSpan >= uint64(len(o.Spans)) || o.Spans[s.MoveSpan].Location != s.MoveFrom {
		return ErrCorrupt
	}
	o = cloneObject(o)
	o.Spans[s.MoveSpan].Location = s.MoveTo
	o.dirtyFrom = int(s.MoveSpan)
	o.dirtyUntil = int(s.MoveSpan) + 1
	t := v.transaction()
	freed := min(s.MoveLength, s.MoveFrom-s.MoveTo)
	off := max(s.MoveFrom, s.MoveTo+s.MoveLength)
	t.reusable = allocation{off, freed, false}
	t.release(off, freed, false)
	t.sb.Moving = false
	t.sb.MoveKey = Key{}
	t.sb.MoveFrom = 0
	t.sb.MoveTo = 0
	t.sb.MoveLength = 0
	t.sb.MoveDone = 0
	t.sb.MoveSpan = 0
	if e = t.saveObject(s.MoveKey, o); e != nil {
		return e
	}
	if e = t.commit(true); e != nil {
		return e
	}
	v.cache.remove(s.MoveKey)
	return nil
}

// moveTarget prefers the earliest fitting hole, including an adjacent hole too
// small for a full duplicate. Thus defrag needs page-sized redo scratch, not a
// free second copy of the largest object or a permanent second bank.
func (v *Volume) moveTarget(s dataSpan) (uint64, bool, error) {
	var target uint64
	found := false
	e := treeWalk(v.node, v.sb.FreeRoot, func(x treeEntry) error {
		// Compaction must preserve the same payload bounds as allocation.
		start := max(keyOffset(x.key), dataStart)
		if s.Capacity >= PageSize {
			start = align(start)
		}
		end := keyOffset(x.key) + x.value
		if start >= s.Location {
			return stopTree
		}
		if start < end && (s.Capacity <= end-start || end == s.Location) {
			reserve := min(s.Capacity, s.Location-start)
			if len(v.readPins.overlaps(start, reserve, ^uint64(0))) > 0 || len(v.payloads.overlaps(start, reserve, ^uint64(0))) > 0 {
				return nil
			}
			if start+s.Capacity > s.Location && len(v.readPins.overlaps(s.Location, s.Stored, ^uint64(0))) > 0 {
				return nil
			}
			target = start
			found = true
			return stopTree
		}
		return nil
	})
	if e == stopTree {
		e = nil
	}
	return target, found, e
}
