// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"path/filepath"

	"testing"
	"time"

	"github.com/launix-de/stqr-storage/volume"
)

func TestMembershipAttachAndRestartSkipIndexWarmup(t *testing.T) {
	n := startDaemonTestNode(t, t.TempDir()+"/attach.yaml", nil, false)
	s := n.node
	path := filepath.Join(s.volumesDir, "membership-existing")
	v, err := volume.New(path, 8<<20, volume.HDD)
	if err != nil {
		t.Fatal(err)
	}
	key := volume.Key{Bucket: volume.ID{0x44}, Object: volume.ObjectID{1}}
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Put(key, []byte("existing data"), volume.Options{})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	if err = v.Close(); err != nil {
		t.Fatal(err)
	}
	op, err := s.AddVolume(newID(), AddVolumeRequest{Name: "membership-existing", Class: "hdd"})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if i == 1 {
			n = restartDaemonTestNode(t, n)
			s = n.node
		}
		s.mu.RLock()
		v = s.volumes[op.VolumeID].store
		s.mu.RUnlock()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err = s.WaitStorageReady(ctx)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		h, err := v.Open(false)
		if err != nil {
			t.Fatal(err)
		}
		got, _, err := h.Get(key)
		h.Close()
		if err != nil || string(got) != "existing data" {
			t.Fatal(string(got), err)
		}
		if err = s.ensureVolumeAuthority(); err != nil {
			t.Fatal(err)
		}
		before := v.IOStats()
		time.Sleep(100 * time.Millisecond)
		if testStorageReadOps(v.IOStats()) != testStorageReadOps(before) {
			t.Fatal("idle storage read", i, before, v.IOStats())
		}
		if !v.MayContainObject(volume.Key{Bucket: key.Bucket, Object: volume.ObjectID{2}}) {
			t.Fatal("unrequested membership census")
		}
	}
}
