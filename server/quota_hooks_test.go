// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/volume"
	"testing"
)

func TestQuotaVolumeHookSameIdentityReplacesNativeInstance(t *testing.T) {
	makeStore := func(id volume.ID) *volume.Volume {
		dev, err := volume.NewMemory(1 << 20)
		if err != nil {
			t.Fatal(err)
		}
		v, err := volume.Format(dev, volume.FormatOptions{VolumeID: id, Class: volume.HDD})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { v.Close() })
		return v
	}
	old := makeStore(volume.ID{1})
	replacement := makeStore(volume.ID{1})
	other := makeStore(volume.ID{2})
	s := &Server{}
	s.publishQuotaVolumeHook(old)
	s.publishQuotaVolumeHook(other)
	before := s.quotaHooked.Load()
	s.publishQuotaVolumeHook(replacement)
	if !s.quotaVolumeHooked(replacement.Identity().VolumeID, replacement) || s.quotaVolumeHooked(old.Identity().VolumeID, old) {
		t.Fatal("same-ID replacement retained old admission callback owner")
	}
	if !s.quotaVolumeHooked(other.Identity().VolumeID, other) {
		t.Fatal("replacement lost unrelated hook")
	}
	if before.stores[old.Identity().VolumeID] != old {
		t.Fatal("replacement mutated an already published hook image")
	}
}
