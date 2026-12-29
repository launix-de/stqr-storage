// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"testing"
)

func TestDirectPageMasksOlderOverlayInLiveAndPinnedReads(t *testing.T) {
	v, _ := mappedTestVolume(t, 16<<20)
	off := uint64(12 << 20)
	physical := bytes.Repeat([]byte{'N'}, PageSize)
	stale := bytes.Repeat([]byte{'O'}, PageSize)
	if err := writeFullAt(v.dev, physical, off); err != nil {
		t.Fatal(err)
	}
	older := newDirtyStore(2, false)
	if err := older.put(off, stale, dirtyFree); err != nil {
		t.Fatal(err)
	}
	defer older.close()
	newer := newDirtyStore(2, false)
	if err := newer.put(off, nil, dirtyDirect); err != nil {
		t.Fatal(err)
	}
	defer newer.close()
	check := func(name string, view *Volume) {
		t.Helper()
		got := make([]byte, PageSize)
		if err := view.readBytes(got, off); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !bytes.Equal(got, physical) {
			t.Fatalf("%s returned stale overlay bytes", name)
		}
	}
	check("staging over deferred", &Volume{dev: v.dev, limit: v.limit,
		staging: newer.pages, stageStore: newer, deferred: &deferredGroup{store: older}})
	check("deferred over fence", &Volume{dev: v.dev, limit: v.limit,
		deferred: &deferredGroup{store: newer}, fence: &writeFence{group: &deferredGroup{store: older}}})

	source := &Volume{dev: v.dev, limit: v.limit, pinnedLayers: []*immutablePages{newer.root, older.root}}
	o := &object{Spans: []dataSpan{{Location: off, Stored: PageSize, Length: PageSize}}}
	layers, err := source.pinObjectLayers(payloadReadAllocations(o))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		for _, root := range layers {
			pageRelease(root)
		}
	}()
	if node := pageLookupNode(layers[0], off); node == nil || node.flag != dirtyDirect {
		t.Fatal("direct marker was lost while projecting the pinned read")
	}
	check("pinned snapshot", &Volume{dev: v.dev, limit: v.limit, pinnedLayers: layers})
}
