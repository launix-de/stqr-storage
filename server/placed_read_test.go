// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestPlacedReadUsesOneNativeLookup(t *testing.T) {
	s := storageTestServer(t)
	v := addReplicaDataVolume(t, s, "direct-read", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, s, "placed-read")
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{0x41}}
	patch, ok := s.objectPatch(b.ID(), key.Object)
	if !ok || patch.Entries[0].Locations[0].Volume != client.ID(v.Identity().VolumeID) {
		t.Fatal("fixture requires a solver-assigned volume")
	}
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Put(key, []byte("fixture"), volume.Options{Accepted: true})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	if err = s.ensureVolumeAuthority(); err != nil {
		t.Fatal(err)
	}
	p := quotaPrincipal(t, s)
	reads := func() uint64 { i := v.IOStats(); return i.ReadBytes + i.ViewReadBytes }
	native, err := v.PinRead(key, 1, 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	native.Close()
	before := reads()
	native, err = v.PinRead(key, 1, 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	native.Close()
	want := reads() - before
	before = reads()
	pin, _, _, err := b.pinLocalRead(context.Background(), p, key.Object, 1, 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	got := reads() - before
	if got != want {
		t.Fatalf("placed GET read %d backend bytes, one native lookup read %d", got, want)
	}
	var out [3]byte
	if _, err = pin.ReadAt(out[:], 0); err != nil || string(out[:]) != "ixt" {
		t.Fatal(string(out[:]), err)
	}
}
