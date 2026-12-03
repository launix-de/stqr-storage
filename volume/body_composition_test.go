// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"io"
	"testing"
)

func TestBodyCompositionRetainsOldPhysicalPayload(t *testing.T) {
	for _, codec := range []Compression{Raw, Gzip, LZ4, XZ} {
		t.Run(codec.String(), func(t *testing.T) {
			v, _ := memoryVolume(t, 16<<20)
			key := testKey(314)
			old := bytes.Repeat([]byte("old content"), BlockSize/5)
			if _, err := testPut(v, key, old, Options{Accepted: true, Compression: &codec}); err != nil {
				t.Fatal(err)
			}
			pin, err := v.PinRead(key, 0, uint64(len(old)), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer pin.Close()
			body := []byte("new part")
			r, err := v.BeginBody(key, uint64(len(body)), 64, Options{Accepted: true, Compression: &codec}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Abort()
			if _, err = r.WriteAt(body, 0); err != nil {
				t.Fatal(err)
			}
			before := v.IOStats().WriteBytes
			oldLength := uint64(len(old))
			opts := Options{Accepted: true, Compression: &codec, ExpectedLength: &oldLength, RequestID: testID(314)}
			if err = r.SetComposition([]byte("head"), pin, []BodyRange{{Offset: 13, Length: uint64(len(old) - 19)}, {Body: true, Length: uint64(len(body))}}, opts); err != nil {
				t.Fatal(err)
			}
			pin.Close() // The native composition owns an independent source lease.
			want := append([]byte("head"), old[13:len(old)-6]...)
			want = append(want, body...)
			if _, err = r.Publish(nil); err != nil {
				t.Fatal(err)
			}
			if writes := v.IOStats().WriteBytes - before; writes > uint64(len(body)+4*PageSize) {
				t.Fatal("old payload rewritten", writes)
			}
			mustGet(t, v, key, want)
			data, err := io.ReadAll(io.NewSectionReader(r, 0, int64(len(want))))
			if err != nil || !bytes.Equal(data, want) {
				t.Fatal("replication composition", err)
			}
			pin.Close()
			r.Abort()
			if err = v.Sync(); err != nil {
				t.Fatal(err)
			}
			mustGet(t, v, key, want)
		})
	}
}
