// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"testing"
)

func TestBlindPatchReadsOnlyPackedEdges(t *testing.T) {
	v, err := NewRAM(8 << 20)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	tx := v.transaction()
	defer tx.close()
	const base = 4 << 20
	const second = base + (1 << 20)
	before := v.IOStats()
	body := bytes.Repeat([]byte{7}, PageSize*16)
	if err := tx.patch(base, body); err != nil {
		t.Fatal(err)
	}
	after := v.IOStats()
	if after.ReadOps != before.ReadOps || after.ViewReadOps != before.ViewReadOps || after.SyncOps != before.SyncOps {
		t.Fatal("blind overwrite touched backend", before, after)
	}
	for i := 0; i < len(body); i += PageSize {
		if !bytes.Equal(tx.pages[base+uint64(i)], body[i:i+PageSize]) {
			t.Fatal("missing replacement page", i)
		}
	}
	if err := tx.patch(second+1, body); err != nil {
		t.Fatal(err)
	}
	after = v.IOStats()
	if got := after.ReadBytes + after.ViewReadBytes - before.ReadBytes - before.ViewReadBytes; got != 2*PageSize {
		t.Fatal("unaligned overwrite read", got)
	}
	if tx.pages[second][0] != 0 || tx.pages[second][1] != 7 || tx.pages[second+uint64(len(body))][0] != 7 || tx.pages[second+uint64(len(body))][1] != 0 {
		t.Fatal("packed neighbours changed")
	}
}

func TestBlindStagedPageRetainsPrivateCopy(t *testing.T) {
	v, err := NewRAM(8 << 20)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	v.beginStaging()
	defer v.endStaging()
	const base = 4 << 20
	body := bytes.Repeat([]byte{7}, PageSize)
	before := v.IOStats()
	if err := v.stageWrite(body, base); err != nil {
		t.Fatal(err)
	}
	after := v.IOStats()
	if after.ReadOps != before.ReadOps || after.ViewReadOps != before.ViewReadOps || after.SyncOps != before.SyncOps {
		t.Fatal("staging read old bytes", before, after)
	}
	clear(body)
	page, ok, err := v.stageStore.get(base)
	if err != nil || !ok || page[0] != 7 {
		t.Fatal("caller buffer retained", ok, err)
	}
}
