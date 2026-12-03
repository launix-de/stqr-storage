// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"testing"
)

func TestReplicaPutOwnerResultAndReplay(t *testing.T) {
	for _, operation := range []uint8{opAppend, opCAS} {
		t.Run(string(rune('0'+operation)), func(t *testing.T) {
			disk := newCrash(16 << 20)
			v, err := Format(disk, FormatOptions{Class: SSD})
			if err != nil {
				t.Fatal(err)
			}
			key := testKey(1)
			if _, err = testPut(v, key, []byte("divergent replica"), Options{}); err != nil {
				t.Fatal(err)
			}
			record := RequestRecord{ID: testID(71), Key: key, Fingerprint: sha256.Sum256([]byte("original owner operation")), Result: Result{Info: Info{Length: 5, Compression: Raw}, Offset: 4}}
			binding := ReplicaBinding{Epoch: 1, Sequence: 1, SetHash: [32]byte{1}}
			source := ExtentSource(func(yield func(uint64, io.Reader, uint64) error) error {
				return yield(0, bytes.NewReader([]byte("base!")), 5)
			})
			opts := Options{ExpectedLength: new(uint64), Compare: []byte("never matches"), CreateOnly: true}
			h, e := v.Open(true)
			if e != nil {
				t.Fatal(e)
			}
			result, e := h.PrepareReplicaPut(record, operation, source, opts, binding)
			h.Close()
			if e != nil || result != record.Result {
				t.Fatal(result, e)
			}
			mustGet(t, v, key, []byte("divergent replica"))
			v = reopen(t, v, disk)
			h, _ = v.Open(true)
			if e = h.DecideReplica(record.ID, binding); e != nil {
				t.Fatal(e)
			}
			if result, e = h.PublishReplica(record.ID, binding); e != nil || result != record.Result {
				t.Fatal(result, e)
			}
			h.Close()
			v = reopen(t, v, disk)
			mustGet(t, v, key, []byte("base!"))
			if _, e = testPut(v, key, []byte("newer"), Options{}); e != nil {
				t.Fatal(e)
			}
			h, _ = v.Open(true)
			if result, e = h.PrepareReplicaPut(record, operation, source, Options{}, binding); e != nil || result != record.Result {
				t.Fatal(result, e)
			}
			if _, e = h.PublishReplica(record.ID, binding); e != nil {
				t.Fatal(e)
			}
			changed := record
			changed.Result.Offset++
			if _, e = h.PrepareReplicaPut(changed, operation, source, Options{}, binding); !errors.Is(e, ErrRequestID) {
				t.Fatal("changed proof accepted", e)
			}
			h.Close()
			mustGet(t, v, key, []byte("newer"))
			if e = v.Scrub(); e != nil {
				t.Fatal(e)
			}
			v.Close()
		})
	}
}

func TestReplicaPutSparseResult(t *testing.T) {
	v, e := NewRAM(16 << 20)
	if e != nil {
		t.Fatal(e)
	}
	defer v.Close()
	key := testKey(3)
	length := uint64(1 << 40)
	record := RequestRecord{ID: testID(72), Key: key, Fingerprint: sha256.Sum256([]byte("sparse append")), Result: Result{Info: Info{Length: length, Compression: Raw}, Offset: length - 3}}
	binding := ReplicaBinding{Epoch: 1, Sequence: 2, SetHash: [32]byte{1}}
	source := ExtentSource(func(yield func(uint64, io.Reader, uint64) error) error {
		return yield(length-3, bytes.NewReader([]byte("end")), 3)
	})
	h, e := v.Open(true)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = h.PrepareReplicaPut(record, opAppend, source, Options{}, binding); e != nil {
		t.Fatal(e)
	}
	if e = h.DecideReplica(record.ID, binding); e != nil {
		t.Fatal(e)
	}
	if _, e = h.PublishReplica(record.ID, binding); e != nil {
		t.Fatal(e)
	}
	data, info, e := h.GetRange(key, length-6, 6)
	h.Close()
	if e != nil || info.Length != length || !bytes.Equal(data, []byte{0, 0, 0, 'e', 'n', 'd'}) {
		t.Fatal(data, info, e)
	}
	if v.Stats().DataPhysical > 128<<10 {
		t.Fatal("sparse replacement materialized holes", v.Stats())
	}
}

func TestReplicaPutCompressedResult(t *testing.T) {
	for _, codec := range []Compression{Gzip, LZ4, XZ} {
		t.Run(codec.String(), func(t *testing.T) {
			v, e := NewRAM(8 << 20)
			if e != nil {
				t.Fatal(e)
			}
			defer v.Close()
			data := bytes.Repeat([]byte("owner-result"), 4096)
			record := RequestRecord{ID: testID(73), Key: testKey(4), Fingerprint: sha256.Sum256([]byte("owner CAS")), Result: Result{Info: Info{Length: uint64(len(data)), Compression: codec}}}
			source := ExtentSource(func(yield func(uint64, io.Reader, uint64) error) error {
				return yield(0, bytes.NewReader(data), uint64(len(data)))
			})
			binding := ReplicaBinding{Epoch: 1, Sequence: 3, SetHash: [32]byte{1}}
			h, e := v.Open(true)
			if e != nil {
				t.Fatal(e)
			}
			if _, e = h.PrepareReplicaPut(record, opCAS, source, Options{}, binding); e != nil {
				t.Fatal(e)
			}
			if e = h.DecideReplica(record.ID, binding); e != nil {
				t.Fatal(e)
			}
			if _, e = h.PublishReplica(record.ID, binding); e != nil {
				t.Fatal(e)
			}
			got, info, e := h.Get(record.Key)
			h.Close()
			if e != nil || info != record.Result.Info || !bytes.Equal(got, data) {
				t.Fatal(info, e)
			}
		})
	}
}
