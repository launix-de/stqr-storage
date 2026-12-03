// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"runtime"
	"strings"
	"testing"
	"time"
)

func ownershipAdmissionFixture(t *testing.T) *Volume {
	t.Helper()
	v, err := NewRAM(4 << 20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { v.Close() })
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Put(testKey(1), []byte("seed"), Options{})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	if err = v.SetOwnershipFilter(1, func(Key, bool) bool { return true }); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestIdenticalOwnershipStampDoesNotQueueWriterBehindReadHandle(t *testing.T) {
	v := ownershipAdmissionFixture(t)
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	done := make(chan error, 1)
	go func() {
		done <- v.SetOwnershipFilter(1, func(Key, bool) bool { t.Error("identical stamp reevaluated ownership"); return false })
	}()
	var finished bool
	select {
	case err = <-done:
		finished = true
	case <-time.After(time.Second):
	}
	h.Close()
	if !finished {
		err = <-done
		t.Fatal("identical immutable ownership stamp queued an exclusive writer", err)
	}
	if err != nil {
		t.Fatal(err)
	}
}

//go:noinline
func changeOwnershipAdmissionProbe(v *Volume, done chan<- error) {
	done <- v.SetOwnershipFilter(2, func(Key, bool) bool { return false })
}
func TestChangedOwnershipStampStillWaitsForNativeSnapshot(t *testing.T) {
	v := ownershipAdmissionFixture(t)
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	v.mu.RLock() // Actual metadata snapshot lifetime.
	done := make(chan error, 1)
	go changeOwnershipAdmissionProbe(v, done)
	buf := make([]byte, 128<<10)
	deadline := time.Now().Add(3 * time.Second)
	observed := false
	for !observed && time.Now().Before(deadline) {
		n := runtime.Stack(buf, true)
		for _, stack := range strings.Split(string(buf[:n]), "\n\n") {
			if strings.Contains(stack, "changeOwnershipAdmissionProbe") && strings.Contains(stack, "sync.(*RWMutex).Lock(") {
				observed = true
				break
			}
		}
		runtime.Gosched()
	}
	v.mu.RUnlock()
	h.Close()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if !observed {
		t.Fatal("changed stamp bypassed the native snapshot writer barrier")
	}
	h, err = v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	owned, err := h.OwnedStorageUsage()
	h.Close()
	if err != nil || len(owned) != 0 {
		t.Fatal("changed ownership predicate not applied", owned, err)
	}
}
