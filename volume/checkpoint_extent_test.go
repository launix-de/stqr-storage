// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"testing"

	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

// Includes the accepting mutation and its explicit durability barrier.
// The sparse backend measures CPU and positioned calls, not disk latency.
func BenchmarkExtentCheckpoint(b *testing.B) {
	for _, tt := range []struct {
		name string
		size int
	}{{"4KiB", PageSize}, {"1MiB", 1 << 20}} {
		b.Run(tt.name, func(b *testing.B) {
			dev, err := NewMemory(32 << 20)
			if err != nil {
				b.Fatal(err)
			}
			v, err := Format(dev, FormatOptions{Class: SSD})
			if err != nil {
				b.Fatal(err)
			}
			defer v.Close()
			if err = v.SetMemoryBudget(memorybudget.New(64 << 20)); err != nil {
				b.Fatal(err)
			}
			key := testKey(71)
			frame := bytes.Repeat([]byte{'a'}, tt.size+97)
			data := frame[97:]
			if _, err = testPut(v, key, data, Options{}); err != nil {
				b.Fatal(err)
			}
			before := v.IOStats()
			b.SetBytes(int64(tt.size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err = testPutRange(v, key, 0, data, Options{Accepted: true}.WithImmutableFrame(frame)); err != nil {
					b.Fatal(err)
				}
				if err = v.Sync(); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			after := v.IOStats()
			b.ReportMetric(float64(after.WriteOps-before.WriteOps)/float64(b.N), "writes/op")
			b.ReportMetric(float64(after.SyncOps-before.SyncOps)/float64(b.N), "syncs/op")
		})
	}
}

type tornExtentIO struct {
	*crashIO
	armed    bool
	barriers int
	torn     bool
}

func (d *tornExtentIO) WriteAt(p []byte, off int64) (int, error) {
	if d.armed && len(p) == 1<<20 {
		d.torn = true
		d.writeThrough = true
		d.fail = d.steps + 1
	}
	return d.crashIO.WriteAt(p, off)
}
func (d *tornExtentIO) Sync() error {
	if d.armed {
		d.barriers++
	}
	return d.crashIO.Sync()
}

// A torn application after a durable anchor must replay the entire extent.
func TestCheckpointTornExtent(t *testing.T) {
	disk := &tornExtentIO{crashIO: newCrash(8 << 20)}
	v, err := Format(disk, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	if err = v.SetMemoryBudget(memorybudget.New(16 << 20)); err != nil {
		t.Fatal(err)
	}
	key := testKey(72)
	old := bytes.Repeat([]byte{'a'}, 1<<20)
	if _, err = testPut(v, key, old, Options{}); err != nil {
		t.Fatal(err)
	}
	next := bytes.Repeat([]byte{'b'}, len(old))
	if _, err = testPutRange(v, key, 0, next, Options{Accepted: true}.WithImmutableFrame(next)); err != nil {
		t.Fatal(err)
	}
	disk.armed = true
	if err = v.Sync(); !errors.Is(err, ErrRecovery) || !disk.torn || disk.barriers != 2 {
		t.Fatalf("expected torn extent after the anchor: err=%v torn=%t barriers=%d", err, disk.torn, disk.barriers)
	}
	recovered, err := Open(disk.crash(), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	mustGet(t, recovered, key, next)
}
