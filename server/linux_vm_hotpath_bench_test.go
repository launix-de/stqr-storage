// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func hotpathNativeIO(s *Server) (out volume.IOStats) {
	s.mu.RLock()
	stores := make([]*volume.Volume, 0, len(s.volumes))
	for _, m := range s.volumes {
		if !m.config.System {
			stores = append(stores, m.store)
		}
	}
	s.mu.RUnlock()
	for _, v := range stores {
		x := v.IOStats()
		out.ReadBytes += x.ReadBytes
		out.ViewReadBytes += x.ViewReadBytes
		out.WriteBytes += x.WriteBytes
		out.SyncOps += x.SyncOps
		out.SyncNanoseconds += x.SyncNanoseconds
	}
	return
}

// Isolated real SDK/WebSocket/placement/native-volume measurements. Data volumes
// are RAM-backed to expose engine and format amplification independently of disk
// latency. ReadAt/view bytes are engine accesses, NOT physical device traffic.
// Every variant publishes all its writes before the timer stops. Only explicitly
// named Sync variants request durability; buffered publication itself does not.
func BenchmarkFilesystemWriteAmplification(b *testing.B) {
	for _, mode := range []string{"object-range", "fs-direct", "fs-buffered", "fs-sync-each", "fs-sync-end"} {
		b.Run(mode, func(b *testing.B) {
			ctx := context.Background()
			c, s := nativeReadBenchmarkState(b, "fs-bench")
			payload := bytes.Repeat([]byte{0x5a}, 4096)
			var write func(int) error
			finish := func() error { return nil }
			if mode == "object-range" {
				id := client.ObjectID{17}
				if _, err := c.Put(ctx, id, make([]byte, 1<<20), client.PutOptions{Accepted: true}); err != nil {
					b.Fatal(err)
				}
				write = func(n int) error {
					_, err := c.PutRange(ctx, id, uint64(n%256)*4096, payload, client.PutOptions{Accepted: true})
					return err
				}
			} else {
				fs, err := client.OpenFilesystem(ctx, c, client.FSOptions{})
				if err != nil {
					b.Fatal(err)
				}
				file, err := fs.Create(ctx, client.FilesystemRootID(), "data", 0600, 0, 0, false)
				if err != nil {
					b.Fatal(err)
				}
				if _, err = fs.WriteAt(ctx, file.ID, make([]byte, 1<<20), 0); err != nil {
					b.Fatal(err)
				}
				write = func(n int) error {
					_, err := fs.WriteAt(ctx, file.ID, payload, int64(n%256)*4096)
					if err == nil && mode == "fs-sync-each" {
						err = c.Sync(ctx)
					}
					return err
				}
				if mode == "fs-buffered" {
					buffer := client.NewFileWriteBuffer(fs.WriteAt)
					write = func(n int) error { _, err := buffer.Write(ctx, file.ID, payload, int64(n%256)*4096); return err }
					finish = func() error { return buffer.FlushAll(ctx) }
				}
				if mode == "fs-sync-end" {
					finish = func() error { return c.Sync(ctx) }
				}
			}
			if err := c.Sync(ctx); err != nil {
				b.Fatal(err)
			}
			before := hotpathNativeIO(s)
			b.SetBytes(4096)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := write(i); err != nil {
					b.Fatal(err)
				}
			}
			if err := finish(); err != nil {
				b.Fatal(err)
			}
			b.StopTimer()
			after := hotpathNativeIO(s)
			n := float64(b.N)
			b.ReportMetric(float64(after.ReadBytes-before.ReadBytes)/n, "backend-read-B/op")
			b.ReportMetric(float64(after.ViewReadBytes-before.ViewReadBytes)/n, "view-read-B/op")
			b.ReportMetric(float64(after.WriteBytes-before.WriteBytes)/n, "backend-write-B/op")
			b.ReportMetric(float64(after.SyncOps-before.SyncOps)/n, "physical-sync/op")
			b.ReportMetric(float64(after.SyncNanoseconds-before.SyncNanoseconds)/n, "sync-ns/op")
		})
	}
}

// Keep the small-write optimization honest for full client-sized objects too.
func BenchmarkNativeRangePayloadSize(b *testing.B) {
	for _, size := range []int{4096, 65536, 1 << 20} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			ctx := context.Background()
			c, _ := nativeReadBenchmarkState(b, "range-bench")
			id := client.ObjectID{18}
			if _, err := c.Put(ctx, id, make([]byte, 1<<20), client.PutOptions{Accepted: true}); err != nil {
				b.Fatal(err)
			}
			if err := c.Sync(ctx); err != nil {
				b.Fatal(err)
			}
			payload := bytes.Repeat([]byte{0x7a}, size)
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := c.PutRange(ctx, id, 0, payload, client.PutOptions{Accepted: true}); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			got, _, err := c.GetRange(ctx, id, 0, uint64(size))
			if err != nil || !bytes.Equal(got, payload) {
				b.Fatal("range readback", err)
			}
		})
	}
}

// Exercise the same sixteen keys at every depth through one SDK client.
// A lane submits the next request only after receiving its previous result.
func BenchmarkNativeQueueDepth(b *testing.B) {
	for _, size := range []int{4096, 1 << 20} {
		for _, op := range []string{"GET", "PUT_RANGE"} {
			for _, depth := range []int{1, 4, 16} {
				b.Run(fmt.Sprintf("%s/%d/QD%d", op, size, depth), func(b *testing.B) {
					ctx := context.Background()
					c, _ := nativeReadBenchmarkState(b, "range-bench")
					id := func(i int) client.ObjectID { return client.ObjectID{byte((i%16)*16 + 2)} }
					opt := client.PutOptions{Accepted: true}
					data := bytes.Repeat([]byte{92}, size)
					initial := make([]byte, size)
					if op == "GET" {
						initial = data
					}
					for i := 0; i < 16; i++ {
						if _, err := c.Put(ctx, id(i), initial, opt); err != nil {
							b.Fatal(err)
						}
					}
					if err := c.Sync(ctx); err != nil {
						b.Fatal(err)
					}
					samples := make([]time.Duration, b.N)
					var wg sync.WaitGroup
					b.SetBytes(int64(size))
					b.ReportAllocs()
					b.ResetTimer()
					for lane := 0; lane < depth; lane++ {
						wg.Add(1)
						go func() {
							defer wg.Done()
							for i := lane; i < b.N; i += depth {
								start := time.Now()
								if op == "GET" {
									got, _, err := c.Get(ctx, id(i))
									if err != nil || len(got) != size {
										b.Errorf("GET returned %d bytes, err %v", len(got), err)
										return
									}
								} else if _, err := c.PutRange(ctx, id(i), 0, data, opt); err != nil {
									b.Error(err)
									return
								}
								samples[i] = time.Since(start)
							}
						}()
					}
					wg.Wait()
					b.StopTimer()
					slices.Sort(samples)
					b.ReportMetric(float64(samples[b.N/2].Nanoseconds()), "p50-ns")
					b.ReportMetric(float64(samples[b.N*99/100].Nanoseconds()), "p99-ns")
					if err := c.Sync(ctx); err != nil {
						b.Fatal(err)
					}
					for i := 0; i < min(b.N, 16); i++ {
						if got, _, err := c.Get(ctx, id(i)); err != nil || !bytes.Equal(got, data) {
							b.Fatalf("readback %d: %v", i, err)
						}
					}
				})
			}
		}
	}
}
