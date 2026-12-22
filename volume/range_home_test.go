// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
)

func homeAddresses(t *testing.T, v *Volume, k Key) []uint64 {
	t.Helper()
	v.mu.RLock()
	defer v.mu.RUnlock()
	o, e := v.loadObject(k)
	if e != nil {
		t.Fatal(e)
	}
	var result []uint64
	for _, s := range o.Spans {
		result = append(result, s.Location+s.Skip)
	}
	if len(result) == 0 {
		t.Fatal("missing payload")
	}
	return result
}
func TestRangeHomeAddresses(t *testing.T) {
	for _, n := range []int{4096, BlockSize, BlockSize + 1, 2 * BlockSize} {
		for _, op := range []uint8{opPutRange, opCAS} {
			for _, replica := range []bool{false, true} {
				t.Run(fmt.Sprintf("op%d/length%d/replica%t", op, n, replica), func(t *testing.T) {
					disk := newCrash(16 << 20)
					v, err := Format(disk, FormatOptions{Class: SSD})
					if err != nil {
						t.Fatal(err)
					}
					k := testKey(1)
					data := bytes.Repeat([]byte{1}, 3<<20)
					if _, err = testPut(v, k, data, Options{}); err != nil {
						t.Fatal(err)
					}
					before := homeAddresses(t, v, k)
					update := bytes.Repeat([]byte{2}, n)
					var expected []byte
					if op == opCAS {
						expected = data[:n]
					}
					h, err := v.Open(true)
					if err != nil {
						t.Fatal(err)
					}
					defer h.Close()
					if replica {
						for i := 1; i <= 2; i++ {
							id := testID(uint64(i + 20))
							binding := ReplicaBinding{Epoch: 2, Sequence: uint64(i), SetHash: [32]byte{2}}
							if _, err = h.PrepareMutation(op, k, 0, uint64(n), bytes.NewReader(update), expected, Options{RequestID: id}, binding); err != nil {
								t.Fatal("prepare", err)
							}
							mustGet(t, v, k, data)
							if i == 1 {
								if err = h.AbortReplica(id, binding); err != nil {
									t.Fatal(err)
								}
								mustGet(t, v, k, data)
								continue
							}
							if err = h.DecideReplica(id, binding); err != nil {
								t.Fatal(err)
							}
							if _, err = h.PublishReplicaWithOptions(id, binding, Options{Accepted: true}); err != nil {
								t.Fatal("publish", err)
							}
						}
					} else if op == opCAS {
						_, err = testCAS(v, k, 0, expected, update, Options{Accepted: true})
					} else {
						_, err = h.PutRangeReader(k, 0, bytes.NewReader(update), uint64(n), Options{Accepted: true})
					}
					if err != nil {
						t.Fatal(err)
					}
					copy(data, update)
					if err = v.Sync(); err != nil {
						t.Fatal(err)
					}
					recovered := reopen(t, v, disk.crash())
					if got := homeAddresses(t, recovered, k); !slices.Equal(got, before) {
						t.Fatalf("moved from %v to %v", before, got)
					}
					mustGet(t, recovered, k, data)
					assertFreeTree(t, recovered)
				})
			}
		}
	}
}

func TestRangeHomeWithNoAdmissionSpace(t *testing.T) {
	disk := newCrash(16 << 20)
	v, err := Format(disk, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	k := testKey(1)
	data := bytes.Repeat([]byte{1}, 3<<20)
	if _, err = testPut(v, k, data, Options{}); err != nil {
		t.Fatal(err)
	}
	before := homeAddresses(t, v, k)
	// Grow the dynamic redo reservation first. Protect every remaining
	// byte from new payload allocations, then edit the same pages again.
	if _, err = testPutRange(v, k, 97, bytes.Repeat([]byte{3}, BlockSize+1), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if err = v.SetGuaranteedReserve(v.Stats().AdmissionFreePhysical); err != nil {
		t.Fatal(err)
	}
	if v.Stats().AdmissionFreePhysical != 0 {
		t.Fatal("payload admission space remains")
	}
	update := bytes.Repeat([]byte{7}, BlockSize+1)
	if _, err = testPutRangeReader(v, k, 97, bytes.NewReader(update), uint64(len(update)), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if err = v.Sync(); err != nil {
		t.Fatal(err)
	}
	copy(data[97:], update)
	w := reopen(t, v, disk.crash())
	if got := homeAddresses(t, w, k); !slices.Equal(got, before) {
		t.Fatalf("moved from %v to %v", before, got)
	}
	mustGet(t, w, k, data)
}
