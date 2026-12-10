// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"fmt"
	"testing"
)

func TestRangePUTKeepsRawAllocationAndBoundsIO(t *testing.T) {
	v, d := memoryVolume(t, 24<<20)
	key := testKey(1)
	payload := bytes.Repeat([]byte("abcd"), 2<<20)
	if _, err := testPut(v, key, payload, Options{}); err != nil {
		t.Fatal(err)
	}
	old, _ := v.loadObject(key)
	location := old.Spans[0].Location
	before := v.IOStats()
	update := bytes.Repeat([]byte("!"), PageSize)
	if _, err := testPutRange(v, key, BlockSize+17, update, Options{RequestID: testID(2)}); err != nil {
		t.Fatal(err)
	}
	after := v.IOStats()
	next, _ := v.loadObject(key)
	if next.Spans[0].Location != location || next.Segmented || len(next.Spans) != 1 {
		t.Fatal("ranged PUT relocated raw payload")
	}
	if after.WriteBytes-before.WriteBytes > 20*PageSize {
		t.Fatal("ranged PUT wrote untouched payload", after.WriteBytes-before.WriteBytes)
	}
	if testReadWorkBytes(after)-testReadWorkBytes(before) > BlockSize+20*PageSize {
		t.Fatal("ranged PUT read unrelated checksum blocks", testReadWorkBytes(after)-testReadWorkBytes(before))
	}
	copy(payload[BlockSize+17:], update)
	mustGet(t, reopen(t, v, d), key, payload)
	assertFreeTree(t, v)
}
func TestRangePUTNearFullWithoutObjectCopy(t *testing.T) {
	v, _ := memoryVolume(t, 2<<20)
	key := testKey(1)
	payload := bytes.Repeat([]byte("a"), 1500<<10)
	if _, err := testPut(v, key, payload, Options{}); err != nil {
		t.Fatal(err)
	}
	if v.Stats().AdmissionFreePhysical >= uint64(len(payload)) {
		t.Fatal("fixture has space for duplicate")
	}
	if _, err := testPutRange(v, key, 70, []byte("new"), Options{}); err != nil {
		t.Fatal(err)
	}
	copy(payload[70:], "new")
	mustGet(t, v, key, payload)
	assertFreeTree(t, v)
}

func TestRangePUTSparseAndSegmented(t *testing.T) {
	v, d := memoryVolume(t, 4<<20)
	key := testKey(1)
	testAppend(v, key, []byte("abc"), Options{})
	testAppend(v, key, []byte("def"), Options{})
	if _, err := testPutRange(v, key, 2, []byte("012345"), Options{}); err != nil {
		t.Fatal(err)
	}
	mustGet(t, reopen(t, v, d), key, []byte("ab012345"))
	if _, err := testPutRange(v, key, 100, []byte("end"), Options{}); err != nil {
		t.Fatal(err)
	}
	want := make([]byte, 103)
	copy(want, "ab012345")
	copy(want[100:], "end")
	mustGet(t, reopen(t, v, d), key, want)
	assertFreeTree(t, v)
	before := append([]byte(nil), want...)
	if _, err := testPutRangeReader(v, key, 0, bytes.NewReader([]byte("short")), 10, Options{}); err == nil {
		t.Fatal("short stream accepted")
	}
	mustGet(t, reopen(t, v, d), key, before)
}
func TestRangePUTCrashIsAtomic(t *testing.T) {
	for _, variant := range []string{"raw"} {
		t.Run(variant, func(t *testing.T) {
			base := newCrash(2 << 20)
			v, err := Format(base, FormatOptions{Class: SSD})
			if err != nil {
				t.Fatal(err)
			}
			payload := bytes.Repeat([]byte("abcd"), 3000)
			key := testKey(1)
			testPut(v, key, payload, Options{})
			replacement := bytes.Repeat([]byte("!"), 5000)
			want := append([]byte(nil), payload...)
			copy(want[2000:], replacement)
			for _, through := range []bool{false, true} {
				for _, persist := range []bool{false, true} {
					for step := 1; step < 160; step++ {
						d := base.crash()
						d.fail = step
						d.writeThrough = through
						d.persistFailedSync = persist
						w, err := Open(d, OpenOptions{})
						if err != nil {
							t.Fatal(err)
						}
						_, writeErr := testPutRange(w, key, 2000, replacement, Options{RequestID: testID(1)})
						steps := d.steps
						recovered, err := Open(d.crash(), OpenOptions{})
						if err != nil {
							t.Fatalf("step %d: %v", step, err)
						}
						got, _, err := testGet(recovered, key)
						if err != nil {
							t.Fatal(err)
						}
						if !bytes.Equal(got, payload) && !bytes.Equal(got, want) {
							t.Fatalf("step %d: partially changed payload", step)
						}
						if writeErr == nil && !bytes.Equal(got, want) {
							t.Fatal("acknowledged range lost")
						}
						_, found, receiptErr := recovered.operationStatusLocked(testID(1))
						if receiptErr != nil || found != bytes.Equal(got, want) {
							t.Fatal("range and receipt disagree", found, receiptErr)
						}
						assertFreeTree(t, recovered)
						if writeErr == nil && step > steps {
							break
						}
						if step == 159 {
							t.Fatal("fault traversal did not finish")
						}
					}
				}
			}
		})
	}
}

func TestLargeRangePUTSpillsAndRecovers(t *testing.T) {
	base := newCrash(24 << 20)
	v, err := Format(base, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	key := testKey(1)
	original := bytes.Repeat([]byte("a"), 8<<20)
	if _, err = testPut(v, key, original, Options{}); err != nil {
		t.Fatal(err)
	}
	patch := bytes.Repeat([]byte("b"), 6<<20)
	want := append([]byte(nil), original...)
	copy(want[19:], patch)
	probe := base.crash()
	w, err := Open(probe, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = testPutRange(w, key, 19, patch, Options{RequestID: testID(1)}); err != nil {
		t.Fatal(err)
	}
	steps := probe.steps
	for _, step := range []int{1, 1025, 1550, 2000, steps - 2, steps} {
		if step <= 0 || step > steps {
			continue
		}
		t.Run(fmt.Sprint(step), func(t *testing.T) {
			d := base.crash()
			d.fail = step
			w, err := Open(d, OpenOptions{})
			if err != nil {
				t.Fatal(err)
			}
			_, writeErr := testPutRange(w, key, 19, patch, Options{RequestID: testID(1)})
			recovered, err := Open(d.crash(), OpenOptions{})
			if err != nil {
				t.Fatal(err)
			}
			got, _, err := testGet(recovered, key)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, original) && !bytes.Equal(got, want) {
				t.Fatal("partial spilled range visible")
			}
			if writeErr == nil && !bytes.Equal(got, want) {
				t.Fatal("acknowledged spilled range lost")
			}
			assertFreeTree(t, recovered)
		})
	}
}
