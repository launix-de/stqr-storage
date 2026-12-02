// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"testing"
)

func TestTruncRetainsCompleteChunksAndPreparesBoundaryOffMutex(t *testing.T) {
	for _, codec := range []Compression{Raw, Gzip, LZ4, XZ} {
		t.Run(codec.String(), func(t *testing.T) {
			v, _ := memoryVolume(t, 32<<20)
			key := testKey(1191)
			payload := bytes.Repeat([]byte("abcdefgh"), (3*BlockSize+123)/8+1)
			payload = payload[:3*BlockSize+123]
			if _, err := testPut(v, key, payload, Options{Compression: Codec(codec)}); err != nil {
				t.Fatal(err)
			}
			prior, err := v.PinRead(key, 0, ^uint64(0), nil)
			if err != nil {
				t.Fatal(err)
			}
			before := prior.object.Spans[0]
			meter := v.dev.(*meteredIO)
			probe := &conditionLockProbe{VolumeIO: meter.VolumeIO, volume: v, start: before.Location, end: before.Location + before.Stored}
			meter.VolumeIO = probe
			h, err := v.Open(true)
			if err != nil {
				t.Fatal(err)
			}
			length := uint64(2*BlockSize + 17)
			_, err = h.Trunc(key, length, Options{Accepted: true})
			h.Close()
			if err != nil || probe.blocked.Load() {
				t.Fatal("payload work under metadata mutex", err)
			}
			pin, err := v.PinRead(key, 0, ^uint64(0), nil)
			if err != nil {
				t.Fatal(err)
			}
			got := make([]byte, length)
			if _, err = pin.ReadAt(got, 0); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, payload[:length]) {
				t.Fatal("truncated content changed")
			}
			if pin.object.Spans[0].Location != before.Location {
				t.Fatal("untouched prefix rewritten")
			}
			old := make([]byte, len(payload))
			if _, err = prior.ReadAt(old, 0); err != nil || !bytes.Equal(old, payload) {
				t.Fatal("old pin changed", err)
			}
			pin.Close()
			prior.Close()
			if err := v.Scrub(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestGrowingTruncNeverReadsOrRewritesAliasedPayload(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	key := testKey(1192)
	data := bytes.Repeat([]byte("x"), 2*BlockSize)
	if _, err := testPut(v, key, data, Options{Compression: Codec(Gzip)}); err != nil {
		t.Fatal(err)
	}
	if _, err := testPutRange(v, key, 7, []byte("abc"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	old, err := v.PinRead(key, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	span := old.object.Spans[0]
	old.Close()
	meter := v.dev.(*meteredIO)
	probe := &conditionLockProbe{VolumeIO: meter.VolumeIO, volume: v, start: span.Location, end: span.Location + span.Stored}
	meter.VolumeIO = probe
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Trunc(key, 1<<40, Options{Accepted: true})
	h.Close()
	if err != nil || probe.reads.Load() != 0 {
		t.Fatal("logical zero growth read physical payload", err, probe.reads.Load())
	}
	pin, err := v.PinRead(key, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	if pin.Info().Length != 1<<40 || pin.object.Spans[0].Location != span.Location {
		t.Fatal("growing trunc changed payload")
	}
}
