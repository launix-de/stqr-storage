// SPDX-License-Identifier: GPL-3.0-only
package volume

import "testing"

func TestHandoffPinTracksOnlyItsKey(t *testing.T) {
	v, _ := memoryVolume(t, 8<<20)
	a, b := testKey(1), testKey(2)
	put := func(k Key, data string) {
		t.Helper()
		if _, err := testPut(v, k, []byte(data), Options{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	put(a, "old")
	pin, err := v.PinRead(a, 0, ^uint64(0), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	put(b, "new")
	if !pin.Valid() {
		t.Fatal("unrelated write invalidated transfer")
	}
	put(a, "new")
	if pin.Valid() {
		t.Fatal("same-size overwrite left a stale transfer valid")
	}
	put(a, "old")
	if pin.Valid() {
		t.Fatal("restoring the bytes revived an old transfer")
	}
}
