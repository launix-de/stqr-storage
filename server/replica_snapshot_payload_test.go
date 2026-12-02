// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/launix-de/stqr-storage/volume"
)

func TestReplicaSnapshotPayloadSplitFramesAndSparseHoles(t *testing.T) {
	v, err := volume.NewRAM(8 << 20)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	key := volume.Key{Bucket: volume.ID{1}, Object: volume.ObjectID{2}}
	info := volume.Info{Length: 1 << 40}
	parent, err := v.BeginImport(key, info, volume.Options{Accepted: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Abort()
	payload := &replicaSnapshotPayload{reservation: parent}
	var wire bytes.Buffer
	for _, offset := range []uint64{3, (1 << 40) - 3} {
		var descriptor [16]byte
		binary.LittleEndian.PutUint64(descriptor[:8], offset)
		binary.LittleEndian.PutUint64(descriptor[8:], 3)
		wire.Write(descriptor[:])
		wire.WriteString("abc")
	}
	for _, b := range wire.Bytes() {
		if n, err := payload.Write([]byte{b}); n != 1 || err != nil {
			t.Fatalf("write %d %v", n, err)
		}
	}
	if err := payload.Seal(); err != nil {
		t.Fatal(err)
	}
	count := 0
	err = parent.Source()(func(offset uint64, r io.Reader, n uint64) error {
		body, e := io.ReadAll(r)
		if e != nil {
			return e
		}
		want := uint64(3)
		if count == 1 {
			want = (1 << 40) - 3
		}
		if offset != want || n != 3 || string(body) != "abc" {
			t.Fatalf("extent %d %d %q", offset, n, body)
		}
		count++
		return nil
	})
	if err != nil || count != 2 {
		t.Fatalf("source %d %v", count, err)
	}
}

func TestReplicaSnapshotPayloadRejectsTruncationAndInvalidExtent(t *testing.T) {
	for _, tc := range []struct {
		name           string
		offset, length uint64
		bytes          int
		want           error
	}{
		{"header", 0, 3, 7, io.ErrUnexpectedEOF},
		{"body", 0, 3, 17, io.ErrUnexpectedEOF},
		{"outside", 8, 3, 16, volume.ErrRange},
		{"empty", 0, 0, 16, volume.ErrRange},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, err := volume.NewRAM(8 << 20)
			if err != nil {
				t.Fatal(err)
			}
			defer v.Close()
			parent, err := v.BeginImport(volume.Key{}, volume.Info{Length: 10}, volume.Options{Accepted: true}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer parent.Abort()
			payload := &replicaSnapshotPayload{reservation: parent}
			var wire [19]byte
			binary.LittleEndian.PutUint64(wire[:8], tc.offset)
			binary.LittleEndian.PutUint64(wire[8:16], tc.length)
			_, err = payload.Write(wire[:tc.bytes])
			if err == nil {
				err = payload.Seal()
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v want %v", err, tc.want)
			}
		})
	}
}
