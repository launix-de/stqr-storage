// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"testing"
	"time"
)

func TestUnchangedGuaranteedReserveDoesNotQueueWriter(t *testing.T) {
	disk, err := NewMemory(MinVolumeSize)
	if err != nil {
		t.Fatal(err)
	}
	v, err := Format(disk, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	before := v.IOStats()
	same := make(chan error, 1)
	go func() { same <- v.SetGuaranteedReserve(0) }()
	select {
	case err := <-same:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("unchanged reserve waited behind native read handle")
	}
	v.mu.RLock() // Exercise an actual short native metadata snapshot, not an idle handle.
	changed := make(chan error, 1)
	go func() { changed <- v.SetGuaranteedReserve(PageSize) }()
	select {
	case err := <-changed:
		t.Fatalf("changed reserve passed native read handle: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	v.mu.RUnlock()
	h.Close()
	select {
	case err := <-changed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("changed reserve did not resume after native read handle")
	}
	if v.Stats().GuaranteedRemainingPhysical != PageSize {
		t.Fatal("changed reservation was not installed")
	}
	after := v.IOStats()
	if after.ReadOps != before.ReadOps || after.WriteOps != before.WriteOps || after.SyncOps != before.SyncOps {
		t.Fatal("reserve refresh performed storage I/O")
	}
	// The shared no-op is still admission: unchanged values do not waive a
	// capacity constraint or the existing recovery fence.
	v.mu.Lock()
	v.inFlightReserved = v.sb.FreeBytes
	v.mu.Unlock()
	if err := v.SetGuaranteedReserve(PageSize); !errors.Is(err, ErrFull) {
		t.Fatal("unchanged reservation bypassed capacity check", err)
	}
	v.mu.Lock()
	v.inFlightReserved = 0
	v.failed = errors.New("test backend failure")
	v.mu.Unlock()
	if err := v.SetGuaranteedReserve(PageSize); !errors.Is(err, ErrRecovery) {
		t.Fatal("unchanged reservation bypassed failure fence", err)
	}
}
