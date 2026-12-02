// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestPayloadReservationDisjointAndReversePublication(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	a, b := testKey(11), testKey(12)
	first, err := v.BeginPayload(a, PayloadPut, 0, 5000, Options{Accepted: true}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Abort()
	second, err := v.BeginPayload(b, PayloadPut, 0, 5000, Options{Accepted: true}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Abort()
	if overlap(first.region, second.region) {
		t.Fatal("overlapping final reservations")
	}
	for _, r := range []*PayloadReservation{first, second} {
		if _, err := r.WriteAt(bytes.Repeat([]byte{r.key.Object[0]}, 5000), 0); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := second.Publish(nil); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Publish(nil); err != nil {
		t.Fatal(err)
	}
	mustGet(t, v, a, bytes.Repeat([]byte{a.Object[0]}, 5000))
	mustGet(t, v, b, bytes.Repeat([]byte{b.Object[0]}, 5000))
	first.Abort()
	second.Abort()
	if v.readPins.any() || v.payloads.any() {
		t.Fatal("reservation ownership leaked")
	}
}
func TestPayloadReservationCoverageCompressionAndRange(t *testing.T) {
	for _, codec := range []Compression{Raw, Gzip, LZ4, XZ} {
		t.Run(codec.String(), func(t *testing.T) {
			v, _ := memoryVolume(t, 16<<20)
			key := testKey(21)
			data := bytes.Repeat([]byte("data"), 10000)
			r, err := v.BeginPayload(key, PayloadPut, 0, uint64(len(data)), Options{Accepted: true, Compression: &codec, RequestID: testID(66)}, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Abort()
			if _, err := r.WriteAt(data[len(data)/2:], int64(len(data)/2)); err != nil {
				t.Fatal(err)
			}
			if err := r.Seal(); err != io.ErrUnexpectedEOF {
				t.Fatal("uninitialized payload accepted", err)
			}
			if _, err := r.WriteAt(data[:len(data)/2], 0); err != nil {
				t.Fatal(err)
			}
			if err := r.Seal(); err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len(data))
			if n, err := r.ReadAt(got, 0); err != nil || n != len(data) || !bytes.Equal(got, data) {
				t.Fatal("replication read", n, err)
			}
			if _, err := r.Publish(nil); err != nil {
				t.Fatal(err)
			}
			mustGet(t, v, key, data)
			rangeData := []byte("tail")
			next, err := v.BeginPayload(key, PayloadPutRange, uint64(len(data)+10), 4, Options{Accepted: true}, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer next.Abort()
			if _, err := next.WriteAt(rangeData, 0); err != nil {
				t.Fatal(err)
			}
			if _, err := next.Publish(nil); err != nil {
				t.Fatal(err)
			}
			want := append(bytes.Clone(data), make([]byte, 10)...)
			want = append(want, rangeData...)
			mustGet(t, v, key, want)
		})
	}
}

func TestPayloadReservationReceiptElisionAndAppendIdentity(t *testing.T) {
	v, _ := memoryVolume(t, 8<<20)
	for _, operation := range []PayloadOperation{PayloadPut, PayloadAppend} {
		key := testKey(uint64(operation) + 30)
		r, err := v.BeginPayload(key, operation, 0, 3, Options{Accepted: true, RequestID: testID(80)}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Abort()
		if _, err := r.WriteAt([]byte("new"), 0); err != nil {
			t.Fatal(err)
		}
		if err := r.Seal(); err != nil {
			t.Fatal(err)
		}
		h, err := v.Open(true)
		if err != nil {
			t.Fatal(err)
		}
		opts := Options{Accepted: true}.WithPayloadReservation(r)
		if operation == PayloadPut {
			_, err = h.PutReader(key, bytes.NewReader([]byte("new")), 3, opts)
		} else {
			_, err = h.AppendReader(key, bytes.NewReader([]byte("new")), 3, opts)
		}
		h.Close()
		if operation == PayloadPut && err != nil {
			t.Fatal(err)
		}
		if operation == PayloadAppend && !errors.Is(err, ErrPrecondition) {
			t.Fatal("append receipt identity was elided", err)
		}
	}
}

func TestPayloadReservationCannotSpendAnotherBucketsGuarantee(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	free := v.AdmissionFreePhysical()
	if err := v.SetGuaranteedReserve(free); err != nil {
		t.Fatal(err)
	}
	first, err := v.BeginPayload(testKey(201), PayloadPut, 0, 100, Options{Accepted: true, GuaranteedAllowance: 100}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Abort()
	if _, err := v.BeginPayload(testKey(202), PayloadPut, 0, 100, Options{Accepted: true, GuaranteedAllowance: 100}, nil, nil); !errors.Is(err, ErrFull) {
		t.Fatal("same guarantee spent twice", err)
	}
	stranger := testKey(203)
	stranger.Bucket[1] = 7
	if _, err := v.BeginPayload(stranger, PayloadPut, 0, 100, Options{Accepted: true}, nil, nil); !errors.Is(err, ErrFull) {
		t.Fatal("another bucket spent protected capacity", err)
	}
	first.Abort()
	next, err := v.BeginPayload(testKey(202), PayloadPut, 0, 100, Options{Accepted: true, GuaranteedAllowance: 100}, nil, nil)
	if err != nil {
		t.Fatal("abort leaked guarantee claim", err)
	}
	next.Abort()
}

func TestPayloadReservationAppendReplayChecksFingerprintBeforePredicate(t *testing.T) {
	v, _ := memoryVolume(t, 8<<20)
	key := testKey(231)
	if _, err := testPut(v, key, []byte("old"), Options{}); err != nil {
		t.Fatal(err)
	}
	oldLength := uint64(3)
	opts := Options{Accepted: true, ExpectedLength: &oldLength, RequestID: testID(99)}
	original, err := testAppend(v, key, []byte("!"), opts)
	if err != nil {
		t.Fatal(err)
	}
	for _, data := range []string{"!", "?"} {
		r, err := v.BeginPayload(key, PayloadAppend, 0, 1, opts, nil, nil)
		if err != nil {
			t.Fatal("replay rejected stale original predicate before hashing", err)
		}
		if _, err = r.WriteAt([]byte(data), 0); err != nil {
			t.Fatal(err)
		}
		result, err := r.Publish(nil)
		if data == "!" && (err != nil || result != original) {
			t.Fatal(result, err)
		}
		if data == "?" && !errors.Is(err, ErrRequestID) {
			t.Fatal("wrong replay payload accepted", err)
		}
		r.Abort()
	}
	mustGet(t, v, key, []byte("old!"))
}

func TestPayloadReservationPreparedAppendRetainsExistingSpans(t *testing.T) {
	v, device := memoryVolume(t, 4<<20)
	key := testKey(451)
	if _, err := testPut(v, key, []byte("base"), Options{}); err != nil {
		t.Fatal(err)
	}
	opts := Options{RequestID: testID(451)}
	reservation, err := v.BeginPayload(key, PayloadAppend, 0, 1, opts, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reservation.Abort()
	if _, err = reservation.WriteAt([]byte("!"), 0); err != nil {
		t.Fatal(err)
	}
	if err = reservation.Seal(); err != nil {
		t.Fatal(err)
	}
	binding := ReplicaBinding{Epoch: 1, Sequence: 1, SetHash: [32]byte{1}}
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	result, err := h.PrepareMutation(opAppend, key, 0, 1, io.NewSectionReader(reservation, 0, 1), nil, opts.WithPayloadReservation(reservation), binding)
	if err != nil || result.Offset != 4 {
		t.Fatal(result, err)
	}
	mustGet(t, v, key, []byte("base"))
	if err = h.DecideReplica(opts.RequestID, binding); err != nil {
		t.Fatal(err)
	}
	if _, err = h.PublishReplica(opts.RequestID, binding); err != nil {
		t.Fatal(err)
	}
	reservation.Abort()
	h.Close()
	mustGet(t, v, key, []byte("base!"))
	mustGet(t, reopen(t, v, device), key, []byte("base!"))
}
