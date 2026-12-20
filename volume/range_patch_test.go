// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"
)

func TestRangePatchScratchTracksReplacement(t *testing.T) {
	for _, size := range []int{PageSize - 3, BlockSize, BlockSize + PageSize + 17} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			v, _ := memoryVolume(t, 16<<20)
			defer v.Close()
			key := testKey(72)
			want := bytes.Repeat([]byte("x"), size)
			if _, err := testPut(v, key, want, Options{}); err != nil {
				t.Fatal(err)
			}
			before, err := v.loadObject(key)
			if err != nil {
				t.Fatal(err)
			}
			for _, off := range []uint64{0, uint64(size / 2), uint64(size - 17)} {
				n := min(uint64(PageSize), uint64(size)-off)
				data := bytes.Repeat([]byte{byte(off % 251)}, int(n))
				input := &scratchObservingReader{src: bytes.NewReader(data)}
				h, err := v.Open(true)
				if err != nil {
					t.Fatal(err)
				}
				_, err = h.PutRangeReader(key, off, input, n, Options{Accepted: true})
				h.Close()
				if err != nil {
					t.Fatal(err)
				}
				if input.capacity > int(n) {
					t.Fatalf("%d-byte range borrowed%d-byte mutable scratch", n, input.capacity)
				}
				copy(want[off:], data)
				mustGet(t, v, key, want)
			}
			after, err := v.loadObject(key)
			if err != nil || before.Spans[0].Location != after.Spans[0].Location {
				t.Fatal("range moved payload", err)
			}
		})
	}
}

func TestSmallRangeIOAvoidsPayloadScan(t *testing.T) {
	v, _ := memoryVolume(t, 8<<20)
	defer v.Close()
	key := testKey(73)
	payload := bytes.Repeat([]byte("x"), 2*BlockSize)
	if _, err := testPut(v, key, payload, Options{}); err != nil {
		t.Fatal(err)
	}
	o, err := v.loadObject(key)
	if err != nil || len(o.Spans) != 1 || o.Spans[0].Checksums != 0 {
		t.Fatal("unexpected checksum table", err)
	}
	before := testReadWorkBytes(v.IOStats())
	data, _, err := testGetRange(v, key, BlockSize-1, 65)
	if err != nil || !bytes.Equal(data, payload[:65]) {
		t.Fatal("range", err)
	}
	if _, err := testPutRange(v, key, 0, []byte("new"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if n := testReadWorkBytes(v.IOStats()) - before; n > 32*PageSize {
		t.Fatalf("small range read and write touched %d bytes", n)
	}
	copy(payload, "new")
	mustGet(t, v, key, payload)
}

func TestRangePatchPrivatePagesAndReaderFailure(t *testing.T) {
	v, _ := memoryVolume(t, 8<<20)
	defer v.Close()
	key := testKey(74)
	want := bytes.Repeat([]byte("x"), BlockSize)
	if _, err := testPut(v, key, want, Options{}); err != nil {
		t.Fatal(err)
	}
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	tx := v.transaction()
	defer tx.close()
	cached, err := v.loadObject(key)
	if err != nil {
		t.Fatal(err)
	}
	o := cloneObject(cached)
	for _, off := range []uint64{7, PageSize - 1, BlockSize - 19} {
		data := bytes.Repeat([]byte("z"), 17)
		if err = tx.patchRaw(&o.Spans[0], off, uint64(len(data)), bytes.NewReader(data)); err != nil {
			t.Fatal("private page overlay", err)
		}
		copy(want[off:], data)
	}
	got := make([]byte, len(want))
	if err = tx.readBytes(got, o.Spans[0].Location); err != nil || !bytes.Equal(got, want) {
		t.Fatal("private bytes", err)
	}
	prior := bytes.Clone(got)
	if err = tx.patchRaw(&o.Spans[0], 0, 4, bytes.NewReader([]byte("x"))); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal("short source", err)
	}
	if err = tx.readBytes(got, o.Spans[0].Location); err != nil || !bytes.Equal(got, prior) {
		t.Fatal("failed reader modified transaction", err)
	}
	// None of the private page calculations may mutate borrowed baseline data.
	original := make([]byte, len(want))
	if err = v.readBytes(original, o.Spans[0].Location); err != nil || !bytes.Equal(original, bytes.Repeat([]byte("x"), BlockSize)) {
		t.Fatal("borrowed payload changed before publication", err)
	}
	tx.close()
	h.Close()
	mustGet(t, v, key, bytes.Repeat([]byte("x"), BlockSize))
}
