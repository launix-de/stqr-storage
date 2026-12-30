// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"testing"

	"github.com/launix-de/stqr-storage/internal/stripelock"
)

// Reproduce the interleaving without timing or scheduler assumptions. A and B
// have independent key stripes and share one physical payload page.
func TestPreparedPatchPreservesAdjacentCAS(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	defer v.Close()
	a, b := testKey(21), testKey(22)
	before := bytes.Repeat([]byte{1}, 1280)
	after := bytes.Repeat([]byte{2}, len(before))
	for _, k := range []Key{a, b} {
		if _, err := testPut(v, k, before, Options{}); err != nil {
			t.Fatal(err)
		}
	}
	other, err := v.loadObject(b)
	if err != nil {
		t.Fatal(err)
	}
	at := other.Spans[0].Location
	pin, err := v.pinRead(a, 0, 0, Options{}, nil, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	start := pin.object.Spans[0].Location
	page := start / PageSize * PageSize
	if at < page || at+uint64(len(after)) > page+PageSize {
		t.Fatalf("fixture not packed: %d %d", start, at)
	}
	if _, err = testCAS(v, b, 0, before, after, Options{WholeObject: true, Accepted: true}); err != nil {
		t.Fatal(err)
	}
	// A now obtains its page stripe. Its original snapshot predates B's CAS.
	guard := stripelock.Lock(physicalStripe(v.sb.Identity.VolumeID, page))
	defer guard.Close()
	tx := pin.shadow.transaction()
	tx.prepaid = true
	defer tx.close()
	if err := tx.patchGuarded(start, 1, bytes.NewReader([]byte{3}), v); err != nil {
		t.Fatal(err)
	}
	data := tx.pages[page]
	if data[start-page] != 3 || !bytes.Equal(data[at-page:at-page+uint64(len(after))], after) {
		t.Fatal("prepared page reverted the neighbouring CAS")
	}
}
