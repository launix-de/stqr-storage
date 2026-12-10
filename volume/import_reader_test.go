// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"io"
	"testing"
)

func TestNativeImportReaderAtSparseLogicalOffsets(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	const length = uint64(2) << 40
	r, err := v.BeginImport(testKey(1190), Info{Length: length}, Options{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Abort()
	for _, x := range []struct {
		off  uint64
		data string
	}{{7, "abc"}, {length - 4, "tail"}} {
		part, e := r.BeginExtent(x.off, uint64(len(x.data)))
		if e != nil {
			t.Fatal(e)
		}
		if _, e = part.WriteAt([]byte(x.data), 0); e != nil {
			t.Fatal(e)
		}
	}
	if err = r.Seal(); err != nil {
		t.Fatal(err)
	}
	dst := bytes.Repeat([]byte{255}, 12)
	n, err := r.ReadAt(dst, 0)
	if err != nil || n != 12 || !bytes.Equal(dst, append(append(make([]byte, 7), []byte("abc")...), 0, 0)) {
		t.Fatal(n, dst, err)
	}
	before := v.IOStats()
	clear(dst)
	if _, err = r.ReadAt(dst, 1<<30); err != nil {
		t.Fatal(err)
	}
	after := v.IOStats()
	if after.ReadBytes != before.ReadBytes {
		t.Fatal("sparse gap touched physical storage")
	}
	dst = make([]byte, 8)
	n, err = r.ReadAt(dst, int64(length-4))
	if n != 4 || err != io.EOF || string(dst[:4]) != "tail" {
		t.Fatal(n, dst, err)
	}
}
