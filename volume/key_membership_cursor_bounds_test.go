// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"context"
	"encoding/binary"
	"testing"
)

// A valid depth-three index whose values need no descriptors: the optional
// membership census promises to read index keys only. Keep the fixture compact
// while including many completed prefixes before the final cursor position.
func TestKeyMembershipCursorHasBoundedPageVisits(t *testing.T) {
	const keys = 8192
	mem, err := NewMemory(4 << 20)
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	id := testID(81)
	var offset, next uint64
	next = 1
	var build func(uint8) (uint64, indexKey)
	build = func(level uint8) (uint64, indexKey) {
		node := treeNode{kind: treeObjects, level: level}
		count := 4
		if level == 0 {
			count = 32
		} else if level == 3 {
			count = 16
		}
		for i := 0; i < count; i++ {
			var entry treeEntry
			if level == 0 {
				binary.BigEndian.PutUint64(entry.key[1:9], next)
				next++
				entry.value = 1
			} else {
				entry.value, entry.key = build(level - 1)
			}
			node.entries = append(node.entries, entry)
		}
		at := offset
		offset += PageSize
		if _, err := mem.WriteAt(encodeNode(node, id, 1), int64(at)); err != nil {
			t.Fatal(err)
		}
		return at, node.entries[0].key
	}
	root, _ := build(3)
	if next != keys+1 {
		t.Fatal("wrong index fixture size", next)
	}
	v := &Volume{dev: &meteredIO{VolumeIO: mem}, sb: Superblock{Identity: Identity{VolumeID: id}, ObjectRoot: root}, limit: 4 << 20, state: Active}
	var last, total, maxPages uint64
	batches := 0
	err = v.warmKeyMembership(context.Background(), func() {
		now := v.IOStats().ViewReadOps
		pages := now - last
		if pages > maxPages {
			maxPages = pages
		}
		total += pages
		last = now
		batches++
	})
	if err != nil {
		t.Fatal(err)
	}
	if batches != keys/keyMembershipBatch+1 {
		t.Fatal("cursor failed to advance by bounded key batches", batches)
	}
	// Each batch needs its seek path plus the next sixteen leaves and a few
	// branch crossings, regardless of how much earlier index is behind it.
	if maxPages > 64 || total > uint64(batches*64) {
		t.Fatalf("cursor revisited unbounded completed prefixes: %d batches, max %d pages, total %d", batches, maxPages, total)
	}
	for _, n := range []uint64{1, 512, 513, 4096, 8192} {
		var key indexKey
		binary.BigEndian.PutUint64(key[1:9], n)
		if !v.MayContainObject(key.object()) {
			t.Fatal("bounded cursor omitted key", n)
		}
	}
	t.Logf("%d keys, depth3, %d index pages, %d batches, max %d pages/batch, %d total page views", keys, offset/PageSize, batches, maxPages, total)
}
