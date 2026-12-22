// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"
)

// Fail exactly one physical operation. The stable image is independent of
// the volume cache, including on a failed flush that did reach the device.
type cutDevice struct {
	*crashIO
	fault   string
	hit     string
	observe func()
}

func (d *cutDevice) WriteAt(p []byte, off int64) (int, error) {
	if d.steps+1 != d.fail {
		return d.crashIO.WriteAt(p, off)
	}
	d.hit = fmt.Sprintf("write at %d length %d", off, len(p))
	if d.observe != nil {
		d.observe()
	}
	if d.fault == "error" {
		d.steps++
		return 0, io.ErrClosedPipe
	}
	n, _ := d.crashIO.WriteAt(p, off)
	return n, nil // even a device omitting ErrShortWrite must fail closed
}
func (d *cutDevice) Sync() error {
	if d.steps+1 == d.fail {
		d.hit = "flush"
	}
	return d.crashIO.Sync()
}

func TestCheckpointPowerCuts(t *testing.T) {
	base := newCrash(4 << 20)
	v, err := Format(base, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	key := testKey(1)
	old := bytes.Repeat([]byte{0x36}, 3*PageSize)
	next := bytes.Clone(old)
	patch := bytes.Repeat([]byte{0xda}, PageSize+17)
	copy(next[33:], patch)
	guard := []byte("confirmed neighbour")
	for i, data := range [][]byte{old, guard} {
		if _, err = testPut(v, testKey(uint64(i+1)), data, Options{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	confirmed := v.Header().Generation
	for _, mode := range []string{"short", "error"} {
		for _, through := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/through=%t", mode, through), func(t *testing.T) {
				writes, flushes := 0, 0
				for step := 1; step <= 128; step++ {
					d := &cutDevice{crashIO: base.crash(), fault: mode}
					d.writeThrough, d.persistFailedSync = through, through
					live, e := Open(d, OpenOptions{})
					if e != nil {
						t.Fatal(e)
					}
					if _, e = testPutRange(live, key, 33, patch, Options{Accepted: true}); e != nil {
						t.Fatal(e)
					}
					// Include a new index reference in the same checkpoint.
					marker := []byte("published with the patch")
					if _, e = testPut(live, testKey(3), marker, Options{Accepted: true}); e != nil {
						t.Fatal(e)
					}
					target := live.Header().Generation
					d.observe = func() { mustGet(t, live, key, next); mustGet(t, live, testKey(2), guard) }
					d.fail = d.steps + step
					barrier := live.CheckpointThrough(target)
					ack := d.hit == ""
					if (barrier == nil) != ack || live.IsDurableThrough(target) != ack {
						t.Fatalf("step %d %s checkpoint=%v durable=%t", step, d.hit, barrier, live.IsDurableThrough(target))
					}
					if d.hit == "flush" {
						flushes++
					} else if !ack {
						writes++
					}
					// Do not close the live handle before the simulated power loss.
					recovered, e := Open(d.crash(), OpenOptions{})
					if e != nil {
						t.Fatalf("step %d %s reopen: %v", step, d.hit, e)
					}
					got, _, e := testGet(recovered, key)
					gen := recovered.Header().Generation
					indexed, _, indexErr := testGet(recovered, testKey(3))
					baseline := gen == confirmed && bytes.Equal(got, old) && errors.Is(indexErr, ErrNotFound)
					committed := gen == target && bytes.Equal(got, next) && indexErr == nil && bytes.Equal(indexed, marker)
					if e != nil || !committed && (ack || !baseline) {
						t.Fatalf("step %d %s ack=%t recovered generation %d (baseline %d target %d), old=%t new=%t err=%v index=%v", step, d.hit, ack, gen, confirmed, target, bytes.Equal(got, old), bytes.Equal(got, next), e, indexErr)
					}
					if e = recovered.Scrub(); e != nil {
						t.Fatalf("step %d index validation: %v", step, e)
					}
					mustGet(t, recovered, testKey(2), guard)
					assertFreeTree(t, recovered)
					if _, e = testPutRange(recovered, key, 33, patch, Options{}); e != nil {
						t.Fatalf("healthy update at step %d: %v", step, e)
					}
					mustGet(t, recovered, key, next)
					recovered.Close()
					if ack {
						if writes == 0 || flushes == 0 {
							t.Fatal("missing writes or barriers", writes, flushes)
						}
						t.Logf("interrupted %d writes and %d flushes", writes, flushes)
						return
					}
				}
				t.Fatal("no successful checkpoint within step bound")
			})
		}
	}
}
