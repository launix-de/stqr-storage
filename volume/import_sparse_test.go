// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"io"
	"testing"
)

func TestNativeImportSparseTailRemainsWritable(t *testing.T) {
	v, _ := memoryVolume(t, 32<<20)
	key := testKey(903)
	const length = uint64(2) << 40
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if err = h.Restore(key, Info{Length: length}, func(yield func(uint64, io.Reader, uint64) error) error {
		return yield(length-4, bytes.NewReader([]byte("tail")), 4)
	}, Options{}); err != nil {
		t.Fatal("restore", err)
	}
	if _, err = h.PutRange(key, length-4, []byte("COPY"), Options{RequestID: testID(61)}); err != nil {
		t.Fatal("ranged write", err)
	}
	p, err := v.PinRead(key, length-4, 4, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	got := make([]byte, 4)
	if _, err = p.ReadAt(got, 0); err != nil || string(got) != "COPY" {
		t.Fatal(string(got), err)
	}
}
