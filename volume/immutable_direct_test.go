// SPDX-License-Identifier: GPL-3.0-only
package volume

import "testing"

func TestDirectMarkersKeepPublishedRootsImmutable(t *testing.T) {
	var root *immutablePages
	for i := uint64(0); i < 512; i += 2 {
		if err := setDirectPage(&root, i*PageSize, nil); err != nil {
			t.Fatal(err)
		}
	}
	old := pageRetain(root)
	defer pageRelease(old)
	for i := uint64(1); i < 512; i += 2 {
		if err := setDirectPage(&root, i*PageSize, nil); err != nil {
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
