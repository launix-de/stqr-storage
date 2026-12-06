// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"encoding/binary"
	"testing"
)

func TestFSCheckVisitsGrowKeepsMarks(t *testing.T) {
	v, err := newFSCheckVisits()
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	for n := uint64(0); n < 4096; n++ {
		var id ObjectID
		binary.LittleEndian.PutUint64(id[:], n)
		if old, err := v.add(id, 1); err != nil || old != 0 {
			t.Fatalf("add %d: %d %v", n, old, err)
		}
		if n%3 == 0 {
			if old, err := v.add(id, 2); err != nil || old != 1 {
				t.Fatalf("directory mark %d: %d %v", n, old, err)
			}
		}
	}
	for n := uint64(0); n < 4096; n++ {
		var id ObjectID
		binary.LittleEndian.PutUint64(id[:], n)
		seen, err := v.has(id, 1)
		if err != nil || !seen {
			t.Fatalf("lost inode %d: %v", n, err)
		}
		dir, err := v.has(id, 2)
		if err != nil || dir != (n%3 == 0) {
			t.Fatalf("directory flag %d: %t %v", n, dir, err)
		}
	}
}
