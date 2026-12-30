// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"crypto/sha256"
	"runtime"
)

// A clean close is a single-use certificate for one exact object index.
// Its absence means "check". Never consume or publish a redo record here.
// The slot opposite the durable checkpoint is stale after successful replay.
// Optional writeback may itself occupy that slot and always takes priority.
func (v *Volume) mountCertificate() (uint64, []byte, error) {
	header, err := v.sb.MarshalBinary()
	if err != nil {
		return 0, nil, err
	}
	sum := sha256.Sum256(header)
	b := make([]byte, PageSize)
	copy(b, "STQROK09")
	copy(b[8:], sum[:])
	diskOrder.PutUint64(b[40:], v.durableGeneration)
	return (3 - v.durableGeneration%2) * PageSize, b, nil
}

func (v *Volume) markClosed(fact WritebackFact) error {
	if v.failed != nil || v.checkedIndex == nil || !v.checkedIndex.Load() || v.sb.Format != 9 || v.sb.Moving || v.sb.UpgradePending {
		return nil
	}
	if _, ok := v.dev.(*meteredIO).VolumeIO.(*FileIO); !ok {
		return nil
	}
	if fact.Complete && fact.AcceptedGeneration%2 != v.durableGeneration%2 {
		return nil
	}
	at, b, err := v.mountCertificate()
	if err != nil {
		return err
	}
	// A torn or lost certificate just selects the checked path next time.
	// Close still offers no implicit durability guarantee for buffered writes.
	return writeFullAt(v.dev, b, at)
}

func (v *Volume) checkMount() error {
	if _, ok := v.dev.(*meteredIO).VolumeIO.(*FileIO); !ok || v.sb.Format != 9 {
		return nil
	}
	at, want, err := v.mountCertificate()
	if err != nil {
		return err
	}
	b := make([]byte, PageSize)
	if err = readFullAt(v.dev, b, at); err != nil {
		return err
	}
	if bytes.Equal(b, want) {
		clear(b)
		if err = writeFullAt(v.dev, b, at); err != nil {
			return err
		}
		if err = v.dev.Sync(); err != nil {
			return err
		}
		v.checkedIndex.Store(true)
	} else {
		go v.checkObjectIndex()
	}
	return nil
}

// Validate one root-to-leaf path per read epoch. A checkpoint never waits for
// a full scan. Mutations validate the pages they edit and publish only sealed
// replacements. A concurrent split therefore cannot introduce unchecked bytes.
func (v *Volume) checkObjectIndex() {
	var cursor indexKey
	for {
		p, err := v.acquirePublishedRead()
		if err != nil {
			return
		}
		next, more, err := p.view.checkIndexPath(cursor)
		if err == nil && !more {
			v.checkedIndex.Store(true)
		}
		p.release()
		if err != nil || !more || !lessKey(cursor, next) {
			return
		}
		cursor = next
		runtime.Gosched()
	}
}

func (v *Volume) checkIndexPath(cursor indexKey) (next indexKey, more bool, err error) {
	p, err := v.rawTreePage(v.sb.ObjectRoot)
	if err != nil {
		return next, false, err
	}
	if p.kind != treeObjects {
		return next, false, ErrCorrupt
	}
	for p.level != 0 {
		i := max(0, p.lower(cursor, true)-1)
		if i+1 < p.count {
			next, more = p.entry(i+1).key, true
		}
		child, e := v.rawTreePage(p.value(i))
		if e != nil {
			return next, false, e
		}
		if !rawChildValid(p, child) {
			return next, false, ErrCorrupt
		}
		p = child
	}
	return next, more, nil
}
