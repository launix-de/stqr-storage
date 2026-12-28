// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"testing"
)

func TestDirectMarkersKeepPublishedRootsImmutable(t *testing.T) {
	var root *immutablePages
	for i := uint64(0); i < 512; i += 2 {
		if err := updateWorkingPage(&root, i*PageSize, nil, dirtyDirect, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	old := pageRetain(root)
	defer pageRelease(old)
	for i := uint64(1); i < 512; i += 2 {
		if err := updateWorkingPage(&root, i*PageSize, nil, dirtyDirect, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	defer pageRelease(root)
	for i := uint64(0); i < 512; i++ {
		if pageLookupNode(root, i*PageSize) == nil || (pageLookupNode(old, i*PageSize) != nil) != (i%2 == 0) {
			t.Fatal(i)
		}
	}
}

func TestWorkingPagePreservesPinnedOwnersAndRollsBackPressure(t *testing.T) {
	pool := memorybudget.New(8 << 20)
	var root *immutablePages
	for i := uint64(0); i < 256; i++ {
		data := make([]byte, PageSize)
		data[0] = byte(i)
		if err := updateWorkingPage(&root, i*PageSize, data, dirtyFree, nil, pool); err != nil {
			t.Fatal(err)
		}
	}
	pinned := pageRetain(root)
	used, _ := pool.Usage()
	pool.SetLimit(used + PageSize + PageSize/8)
	if err := updateWorkingPage(&root, root.off, make([]byte, PageSize), dirtyProtected, nil, pool); err != ErrWritebackPressure {
		t.Fatal(err)
	}
	if after, _ := pool.Usage(); after != used || root != pinned {
		t.Fatal("failed admission changed root or credit", after, used)
	}
	pool.SetLimit(8 << 20)
	for i := uint64(0); i < 256; i++ {
		data := make([]byte, PageSize)
		data[0] = ^byte(i)
		if err := updateWorkingPage(&root, i*PageSize, data, dirtyProtected, nil, pool); err != nil {
			t.Fatal(err)
		}
	}
	for i := uint64(0); i < 256; i++ {
		old, newPage := pageLookupNode(pinned, i*PageSize), pageLookupNode(root, i*PageSize)
		if old.page[0] != byte(i) || old.flag != dirtyFree || newPage.page[0] != ^byte(i) || newPage.flag != dirtyProtected || old.owner == newPage.owner {
			t.Fatal(i)
		}
	}
	pageRelease(pinned)
	pageRelease(root)
	if used, _ := pool.Usage(); used != 0 {
		t.Fatal("leaked credits", used)
	}
}
