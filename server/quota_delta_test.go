// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"encoding/binary"
	"slices"
	"strconv"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func (q *quotaUsageStore) Store(image *quotaUsageImage) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.current, q.snapshot = image.clone(), image
}

func quotaOverwriteFixture(t testing.TB, count int) (*Server, *volume.Handle, volume.Key, *int) {
	t.Helper()
	v, err := volume.NewRAM(48 << 20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { v.Close() })
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	policy := DefaultBucketPolicy()
	policy.Limits = BucketLimits{Accounting: "physical", Absolute: 1 << 20}
	image := &quotaPolicyImage{physical: map[volume.ID]BucketPolicy{}}
	key := volume.Key{Object: volume.ObjectID{17}}
	for i := 1; i <= count; i++ {
		binary.BigEndian.PutUint64(key.Bucket[:], uint64(i))
		image.physical[key.Bucket] = policy
		if _, err = h.Put(key, []byte("seed"), volume.Options{}); err != nil {
			t.Fatal(err)
		}
	}
	s := &Server{}
	s.quotaPolicies.Store(image)
	id := v.Identity().VolumeID
	admit := s.quotaAdmission(v, client.ID(id))
	var deltas int
	if err = v.SetCompactAdmission(func(c volume.StorageChange) (uint64, error) {
		if c.Delta != nil {
			deltas++
		}
		return admit(c)
	}, func(snapshot volume.StorageSnapshot) { s.publishQuotaUsageSnapshot(id, snapshot) }); err != nil {
		t.Fatal(err)
	}
	return s, h, key, &deltas
}

func TestQuotaSingleBucketDeltas(t *testing.T) {
	s, h, key, deltas := quotaOverwriteFixture(t, 128)
	original := s.quotaUsage.Load()
	var device volume.ID
	for device = range original.all {
	}
	prior := slices.Clone(original.all[device])
	for _, n := range []int{12000, 5000, 35000, 12, 12000} {
		if _, err := h.Put(key, make([]byte, n), volume.Options{}); err != nil {
			t.Fatal(err)
		}
		rows, err := h.StorageUsage()
		now := s.quotaUsage.Load()
		if err != nil || !slices.Equal(now.all[device], rows) || !slices.Equal(now.volumes[device], rows) || !slices.Equal(original.all[device], prior) {
			t.Fatal("quota image differs from full allocation", n, err)
		}
	}
	if *deltas == 0 {
		t.Fatal("no private changes delivered")
	}
	before := s.quotaUsage.Load()
	if _, err := h.Put(key, make([]byte, 2<<20), volume.Options{}); err == nil {
		t.Fatal("quota bypass")
	}
	if s.quotaUsage.Load() != before {
		t.Fatal("rejected growth changed quota image")
	}
}

func BenchmarkQuotaSingleBucketDeltas(b *testing.B) {
	for _, count := range []int{1, 64, 1024} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			_, h, key, deltas := quotaOverwriteFixture(b, count)
			data := make([]byte, 8192)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := h.Put(key, data[:4096+(i%2)*4096], volume.Options{}); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if *deltas < b.N*9/10 {
				b.Fatalf("only %d deltas in %d overwrites", *deltas, b.N)
			}
			b.ReportMetric(float64(*deltas)/float64(b.N), "delta/op")
		})
	}
}

func BenchmarkQuotaReserveUnchanged(b *testing.B) {
	for _, count := range []int{1, 64, 1024, 8192} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			s := new(Server)
			device := client.ID{1}
			usage := make([]volume.BucketStorage, count)
			view := new(systemView)
			for i := range usage {
				binary.BigEndian.PutUint64(usage[i].Bucket[8:], uint64(i+1))
				usage[i].Physical = 1024
				view.manifest.QuotaReserves = append(view.manifest.QuotaReserves, quotaPhysicalReservation{Bucket: client.ID(usage[i].Bucket), Volume: device, Backing: 2048})
			}
			s.currentSystem.Store(view)
			pending := *view
			pending.manifest.QuotaReserves = slices.Clone(view.manifest.QuotaReserves)
			s.pendingQuotas.Store(&pending)
			s.publishQuotaUsageSnapshot(volume.ID(device), volume.StorageSnapshot{All: usage})
			admit := s.quotaAdmission(nil, device)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if n, err := admit(volume.StorageChange{Unchanged: true}); err != nil || n != uint64(count)*1024 {
					b.Fatal(n, err)
				}
			}
		})
	}
}

func TestQuotaReserveUnchangedInvalidation(t *testing.T) {
	s := new(Server)
	device, bucket := client.ID{1}, client.ID{2}
	view := func(backing uint64) *systemView {
		v := new(systemView)
		v.manifest.QuotaReserves = []quotaPhysicalReservation{{Bucket: bucket, Volume: device, Backing: backing}}
		return v
	}
	admit := s.quotaAdmission(nil, device)
	check := func(want uint64) {
		t.Helper()
		for range 2 {
			if n, err := admit(volume.StorageChange{Unchanged: true}); err != nil || n != want {
				t.Fatalf("reserve %d want %d err %v", n, want, err)
			}
		}
	}
	publish := func(n uint64) {
		s.publishQuotaUsageSnapshot(volume.ID(device), volume.StorageSnapshot{All: []volume.BucketStorage{{Bucket: volume.ID(bucket), Physical: n}}})
	}
	publish(10)
	s.currentSystem.Store(view(100))
	check(90)
	s.pendingQuotas.Store(view(130))
	check(120)
	s.quotaImports.Store(&quotaImportImage{reserved: map[quotaImportKey]uint64{{bucket, device}: 20}})
	check(100)
	publish(30)
	check(80)
	s.pendingQuotas.Store(nil)
	check(50)
	s.currentSystem.Store(view(60))
	check(10)
}
