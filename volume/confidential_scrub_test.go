// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"context"
	"testing"
)

func TestScrubFreeSpaceErasesRetiredPayloadAndKeepsLiveData(t *testing.T) {
	v, device := memoryVolume(t, 4<<20)
	secret := bytes.Repeat([]byte("retired-cleartext-payload-"), 1024)
	live := bytes.Repeat([]byte("live-other-bucket-"), 1024)
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	retiredKey, liveKey := testKey(1), Key{Bucket: testID(2), Object: ObjectID{2}}
	if _, err = h.Put(retiredKey, secret, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err = h.Put(liveKey, live, Options{}); err != nil {
		t.Fatal(err)
	}
	if err = h.Purge(retiredKey); err != nil {
		t.Fatal(err)
	}
	h.Close()
	if err = v.ScrubFreeSpace(context.Background()); err != nil {
		t.Fatal(err)
	}
	dump := make([]byte, 4<<20)
	if _, err = device.ReadAt(dump, 0); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(dump, secret) {
		t.Fatal("retired plaintext remains in volume dump")
	}
	h, err = v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := h.Get(liveKey)
	h.Close()
	if err != nil || !bytes.Equal(got, live) {
		t.Fatal("scrub changed a live object", err)
	}
}
