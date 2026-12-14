// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"path/filepath"
	"testing"
)

func BenchmarkVolumeIO(b *testing.B) {
	for _, op := range []string{"Put", "PutWithID", "PutRange", "ReadAt", "Scan128"} {
		b.Run(op, func(b *testing.B) {
			v, err := New(filepath.Join(b.TempDir(), "bench"), 64<<20, HDD)
			if err != nil {
				b.Fatal(err)
			}
			defer v.Close()
			h, err := v.Open(true)
			if err != nil {
				b.Fatal(err)
			}
			defer h.Close()
			size, count := BlockSize, 1
			if op == "Scan128" {
				size, count = 4096, 128
				v.SetCacheLimits(-1, 1)
			}
			data := bytes.Repeat([]byte{21}, size)
			for i := 1; i <= count; i++ {
				if _, err = h.Put(testKey(uint64(i)), data, Options{}); err != nil {
					b.Fatal(err)
				}
			}
			key := testKey(1)
			if op == "PutRange" {
				data = data[:4096]
			}
			if op != "Scan128" {
				b.SetBytes(int64(len(data)))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				data[0]++
				switch op {
				case "ReadAt":
					_, err = h.ReadAt(key, data, 0)
				case "Put", "PutWithID":
					opts := Options{Accepted: true}
					if op == "PutWithID" {
						opts.RequestID = testID(uint64(i) + 1)
					}
					_, err = h.Put(key, data, opts)
				case "PutRange":
					_, err = h.PutRange(key, 0, data, Options{Accepted: true})
				case "Scan128":
					var rows []ObjectRecord
					rows, err = h.ScanObjects(nil, 128)
					if len(rows) != count {
						b.Fatal(len(rows), err)
					}
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
		})
	}
}
