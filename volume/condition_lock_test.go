// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"sync/atomic"
	"testing"
)

type conditionLockProbe struct {
	VolumeIO
	volume     *Volume
	start, end uint64
	blocked    atomic.Bool
	reads      atomic.Uint64
}

func (d *conditionLockProbe) ReadAt(data []byte, off int64) (int, error) {
	if off >= 0 && uint64(off) < d.end && d.start < uint64(off)+uint64(len(data)) {
		d.reads.Add(1)
		if !d.volume.mu.TryLock() {
			d.blocked.Store(true)
			return 0, errors.New("payload comparison retained metadata mutex")
		}
		d.volume.mu.Unlock()
	}
	return d.VolumeIO.ReadAt(data, off)
}
func TestMutationConditionsReadPayloadOutsideMetadataMutex(t *testing.T) {
	for _, kind := range []string{"whole-cas", "range-cas", "put-compare"} {
		t.Run(kind, func(t *testing.T) {
			v, _ := memoryVolume(t, 16<<20)
			key := testKey(1140)
			payload := bytes.Repeat([]byte("x"), 64<<10)
			if _, err := testPut(v, key, payload, Options{}); err != nil {
				t.Fatal(err)
			}
			old, err := v.loadObject(key)
			if err != nil {
				t.Fatal(err)
			}
			meter := v.dev.(*meteredIO)
			probe := &conditionLockProbe{VolumeIO: meter.VolumeIO, volume: v, start: old.Spans[0].Location, end: old.Spans[0].Location + old.Spans[0].Stored}
			meter.VolumeIO = probe
			switch kind {
			case "whole-cas":
				_, err = testCAS(v, key, 0, payload, []byte("new"), Options{WholeObject: true})
			case "range-cas":
				_, err = testCAS(v, key, 40, []byte("xx"), []byte("OK"), Options{})
			case "put-compare":
				_, err = testPut(v, key, []byte("new"), Options{CompareOffset: 40, Compare: []byte("xx")})
			}
			if err != nil || probe.blocked.Load() {
				t.Fatal("guarded predicate used metadata mutex for payload I/O", err)
			}
		})
	}
}
