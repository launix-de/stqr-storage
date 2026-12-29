// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"testing"
)

func TestPinnedSmallObjectDoesNotRetainUnrelatedOverlayPages(t *testing.T) {
	v, err := New(t.TempDir()+"/volume", 16<<20, SSD)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	small, big := testKey(1193), testKey(1194)
	if _, err = testPut(v, small, []byte("small"), Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err = testPut(v, big, bytes.Repeat([]byte("b"), BlockSize), Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err = testPutRange(v, small, 0, []byte("S"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if _, err = testPutRange(v, big, 0, []byte("B"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	oldBig, err := v.loadObject(big)
	if err != nil {
		t.Fatal(err)
	}
	page := oldBig.Spans[0].Location / PageSize * PageSize
	owner := pageLookupNode(v.deferred.store.root, page).owner
	refs := owner.refs.Load()
	pin, err := v.PinRead(small, 0, ^uint64(0), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	count := 0
	for _, root := range pin.shadow.pinnedLayers {
		walkExtents(root, 0, ^uint64(0), func(p *immutablePages) error { count += int((p.end() - p.off) / PageSize); return nil })
	}
	if count > 3 {
		t.Fatal("small pin retained unrelated overlay", count)
	}
	if owner.refs.Load() != refs {
		t.Fatal("small pin retained unrelated page owner", refs, owner.refs.Load())
	}
	if _, err = testPutRange(v, big, 1, []byte("C"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if owner.refs.Load() != 0 {
		t.Fatal("unrelated obsolete bytes remain pinned", owner.refs.Load())
	}
	got := make([]byte, 5)
	if _, err = pin.ReadAt(got, 0); err != nil || string(got) != "Small" {
		t.Fatal(string(got), err)
	}
}
