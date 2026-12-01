// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"errors"
	"io"
	"syscall"
	"testing"

	"github.com/launix-de/stqr-storage/volume"
)

// Fail an actual native publication, rather than constructing the wrapped error:
// subsequent admissions must retain both the recovery fence and its I/O cause.
type objectFailureIO struct {
	volume.VolumeIO
	failure       error
	writes, syncs int
}

func (d *objectFailureIO) WriteAt(p []byte, off int64) (int, error) {
	d.writes++
	if d.failure != nil {
		return 0, d.failure
	}
	return d.VolumeIO.WriteAt(p, off)
}
func (d *objectFailureIO) Sync() error {
	d.syncs++
	return d.VolumeIO.Sync()
}

func TestObjectStatusFencedNativeFailure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cause  error
		status int
	}{
		{"space", syscall.ENOSPC, 507},
		{"quota", syscall.EDQUOT, 507},
		{"generic", io.ErrUnexpectedEOF, 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			memory, err := volume.NewMemory(volume.MinVolumeSize)
			if err != nil {
				t.Fatal(err)
			}
			disk := &objectFailureIO{VolumeIO: memory}
			v, err := volume.Format(disk, volume.FormatOptions{Class: volume.SSD})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { v.Close() })
			disk.failure = tc.cause
			if err = v.Bind(volume.ID{1}, volume.ID{2}); !errors.Is(err, volume.ErrRecovery) {
				t.Fatalf("native failure did not fence volume: %v", err)
			}
			writes, syncs := disk.writes, disk.syncs
			for _, write := range []bool{false, true} {
				h, err := v.Open(write)
				if h != nil {
					h.Close()
					t.Fatal("fenced volume returned a handle")
				}
				if !errors.Is(err, volume.ErrRecovery) || !errors.Is(err, tc.cause) {
					t.Fatalf("recovery admission lost fence/cause: %v", err)
				}
				if got := objectStatus(err); got != tc.status {
					t.Fatalf("fenced status = %d, want %d: %v", got, tc.status, err)
				}
			}
			if disk.writes != writes || disk.syncs != syncs {
				t.Fatal("failed admission retried I/O or implicitly synced")
			}
		})
	}
}
