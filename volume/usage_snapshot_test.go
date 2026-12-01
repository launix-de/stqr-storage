// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestUsageSnapshotIsNonblockingAndNeverBootstraps(t *testing.T) {
	v, err := New(filepath.Join(t.TempDir(), "data"), 4<<20, HDD)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	before := v.IOStats()
	if _, err = v.TryUsageSnapshot(1); !errors.Is(err, ErrAccountingNotReady) {
		t.Fatal("cold accounting became known", err)
	}
	if after := v.IOStats(); testReadWorkOps(after) != testReadWorkOps(before) {
		t.Fatal("snapshot reconstructed accounting")
	}
	if err = v.SetOwnershipFilter(1, func(Key, bool) bool { return true }); err != nil {
		t.Fatal(err)
	}
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = v.TryUsageSnapshot(1); !errors.Is(err, ErrBusy) {
		h.Close()
		t.Fatal("snapshot queued for volume", err)
	}
	if err = v.TryRefreshGuaranteedReserve(1, func([]BucketStorage) uint64 { return 0 }); !errors.Is(err, ErrBusy) {
		h.Close()
		t.Fatal(err)
	}
	h.Close()
	if _, err = v.TryUsageSnapshot(2); !errors.Is(err, ErrAccountingNotReady) {
		t.Fatal("stale ownership silently accepted", err)
	}
	before = v.IOStats()
	if _, err = v.TryUsageSnapshot(1); err != nil {
		t.Fatal(err)
	}
	if err = v.TryRefreshGuaranteedReserve(1, func([]BucketStorage) uint64 { return ^uint64(0) }); !errors.Is(err, ErrFull) {
		t.Fatal("reserve capacity failure lost", err)
	}
	if after := v.IOStats(); testReadWorkOps(after) != testReadWorkOps(before) {
		t.Fatal("maintained snapshot performed IO")
	}
	v.accountMu.Lock()
	if _, err = v.TryUsageSnapshot(1); !errors.Is(err, ErrBusy) {
		v.accountMu.Unlock()
		t.Fatal("accounting contention blocked snapshot", err)
	}
	v.accountMu.Unlock()
}
