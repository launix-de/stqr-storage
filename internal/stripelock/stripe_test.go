// SPDX-License-Identifier: GPL-3.0-only
package stripelock

import (
	"encoding/binary"
	"sync"
	"testing"
	"time"
	"unsafe"
)

func TestObjectIdentity(t *testing.T) {
	var bucket [16]byte
	var object [32]byte
	binary.BigEndian.PutUint64(bucket[8:], 0x1234)
	binary.BigEndian.PutUint64(object[24:], 0xabcd)
	if got, want := Object(bucket, object), Index((0x1234^0xabcd)&1023); got != want {
		t.Fatalf("index %d != %d", got, want)
	}
	bucket[0], object[0] = 77, 99
	if Object(bucket, object) != Index((0x1234^0xabcd)&1023) {
		t.Fatal("placement prefix changed stripe")
	}
	if Identity(bucket[:]) != 0x234 || Identity([]byte{1, 2}) != 258 {
		t.Fatal("identity is not the numeric low word")
	}
	if unsafe.Sizeof(paddedStripe{}) != 128 {
		t.Fatal("stripes do not have the declared cache-line stride")
	}
}

func TestCollisionsAndMixedModes(t *testing.T) {
	var want Set
	want.Add(100, false)
	want.Add(100+Count, true)
	want.Add(100, false)
	g := Acquire(want)
	defer g.Close()
	if !g.Covers(100, true) || g.Covers(101, false) {
		t.Fatal("collision requirements not deduplicated/exclusive")
	}
	var collision Set
	collision.Add(100, false)
	other := &Guard{}
	if other.TryExtend(collision) {
		other.Close()
		t.Fatal("conflicting shared lock acquired")
	}
	var independent Set
	independent.Add(101, true)
	if !other.TryExtend(independent) {
		t.Fatal("unrelated object blocked")
	}
	other.Close()
	g.Close()
	g.Close()
}

func TestSharedReadersAndNonblockingUpgrade(t *testing.T) {
	a := RLock(200)
	b := RLock(200)
	defer a.Close()
	defer b.Close()
	var write Set
	write.Add(200, true)
	if a.TryExtend(write) {
		t.Fatal("unsafe shared upgrade succeeded")
	}
	if !a.Covers(200, false) || a.Covers(200, true) {
		t.Fatal("failed upgrade changed original guard")
	}
}

func TestExtensionRollback(t *testing.T) {
	blocked := Lock(302)
	defer blocked.Close()
	g := Lock(303)
	defer g.Close()
	var want Set
	want.Add(301, true)
	want.Add(302, true)
	if g.TryExtend(want) {
		t.Fatal("contended extension succeeded")
	}
	if !g.Covers(303, true) || g.Covers(301, false) {
		t.Fatal("failed extension did not preserve original guard")
	}
	var released Set
	released.Add(301, true)
	probe := &Guard{}
	if !probe.TryExtend(released) {
		t.Fatal("failed extension leaked earlier acquisition")
	}
	probe.Close()
}

func TestOppositeOrderAndConcurrentWriters(t *testing.T) {
	// Each goroutine presents opposite key order; Acquire must order/deduplicate
	// the actual mutexes. Accessing a plain counter exercises real exclusion
	// under the race detector rather than just inspecting guard metadata.
	var wg sync.WaitGroup
	var value int
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				var want Set
				if worker%2 == 0 {
					want.Add(401, true)
					want.Add(402, true)
				} else {
					want.Add(402, true)
					want.Add(401, true)
				}
				g := Acquire(want)
				value++
				g.Close()
			}
		}(worker)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("ordered locks deadlocked")
	}
	if value != 800 {
		t.Fatalf("lost updates: %d", value)
	}
}
