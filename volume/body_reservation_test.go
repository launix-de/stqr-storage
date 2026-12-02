// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"io"
	"testing"
)

func TestBodyReservationPrefixBoundaryAndRebind(t *testing.T) {
	for _, codec := range []Compression{Raw, Gzip, LZ4, XZ} {
		t.Run(codec.String(), func(t *testing.T) {
			v, _ := memoryVolume(t, 32<<20)
			body := bytes.Repeat([]byte("body payload"), BlockSize/6)
			prefix := bytes.Repeat([]byte("header"), BlockSize/3)
			key := testKey(81)
			r, err := v.BeginBody(key, uint64(len(body)), uint64(len(prefix)+9), Options{Accepted: true, Compression: &codec}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Abort()
			if _, err = r.WriteAt(body, 0); err != nil {
				t.Fatal(err)
			}
			initial := r.bodyStart
			for attempt := 0; attempt < 2; attempt++ {
				current := append(bytes.Clone(prefix), bytes.Repeat([]byte{'x'}, attempt)...)
				opts := Options{Accepted: true, Compression: &codec, RequestID: testID(uint64(80 + attempt))}
				if err = r.SetPrefix(current, opts); err != nil {
					t.Fatal(err)
				}
				if r.bodyStart != initial {
					t.Fatal("body moved")
				}
				got := make([]byte, len(body))
				if _, err = r.ReadBodyAt(got, 0); err != nil || !bytes.Equal(got, body) {
					t.Fatal("body reader", err)
				}
				if attempt == 1 {
					if _, err = r.Publish(nil); err != nil {
						t.Fatal(err)
					}
					mustGet(t, v, key, append(current, body...))
					got, err = io.ReadAll(io.NewSectionReader(r, 0, int64(r.Length())))
					if err != nil || !bytes.Equal(got, append(current, body...)) {
						t.Fatal("replication reader", err)
					}
				}
			}
		})
	}
}
