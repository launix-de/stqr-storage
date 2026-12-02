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

func TestEveryStripeMixedModesAndRelease(t *testing.T) {
	var want Set
	for i := 0; i < Count; i++ {
		want.Add(Index(i), i%3 == 0)
	}
	g := Acquire(want)
	defer g.Close()
	for i := 0; i < Count; i++ {
		index := Index(i)
		if !g.Covers(index, false) || g.Covers(index, true) != (i%3 == 0) {
			t.Fatalf("incorrect coverage at stripe %d", i)
		}
		var exclusive Set
		exclusive.Add(index, true)
		probe := &Guard{}
		if probe.TryExtend(exclusive) {
			probe.Close()
			t.Fatalf("stripe %d was not actually held", i)
		}
		var shared Set
		shared.Add(index, false)
		acquired := probe.TryExtend(shared)
		if acquired {
			probe.Close()
		}
		if acquired != (i%3 != 0) {
			t.Fatalf("stripe %d has wrong actual mutex mode", i)
		}
	}
	g.Close()
	g.Close()
	var exclusive Set
	for i := 0; i < Count; i++ {
		exclusive.Add(Index(i), true)
	}
	probe := &Guard{}
	if !probe.TryExtend(exclusive) {
		t.Fatal("dense release retained a stripe")
	}
	probe.Close()
}

func TestCrossWordUpgradeRollback(t *testing.T) {
	g := RLock(1023)
	defer g.Close()
	var upgrade Set
	upgrade.Add(0, true)
	upgrade.Add(63, false)
	upgrade.Add(64, true)
	upgrade.Add(511, false)
	upgrade.Add(512, true)
	upgrade.Add(1023, true)
	if g.TryExtend(upgrade) {
		t.Fatal("shared upgrade succeeded after crossing word boundaries")
	}
	var released Set
	for _, i := range []Index{0, 63, 64, 511, 512} {
		if g.Covers(i, false) {
			t.Fatal("failed upgrade changed original guard", i)
		}
		released.Add(i, true)
	}
	probe := &Guard{}
	if !probe.TryExtend(released) {
		t.Fatal("failed upgrade retained an earlier acquired word")
	}
	probe.Close()
	if !g.Covers(1023, false) || g.Covers(1023, true) {
		t.Fatal("failed upgrade changed original high-word reader")
	}
	g.Close()
	if !probe.TryExtend(upgrade) {
		t.Fatal("guard release did not make all requested words available")
	}
	probe.Close()
}

func TestCrossWordOppositeOrdering(t *testing.T) {
	keys := [...]Index{0, 63, 64, 127, 511, 512, 1023}
	var wg sync.WaitGroup
	var value int
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				var want Set
				for k := range keys {
					if worker%2 == 0 {
						want.Add(keys[k], true)
					} else {
						want.Add(keys[len(keys)-k-1], true)
					}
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
		t.Fatal("cross-word ascending acquisition deadlocked")
	}
	if value != 800 {
		t.Fatal("cross-word exclusion lost updates", value)
	}
}
