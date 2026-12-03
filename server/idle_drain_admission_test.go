// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestIdleDrainCheckDoesNotQueueNodeOrVolumeAdmission(t *testing.T) {
	s := testServer(t)
	op := addTestVolume(t, s, "idle-data", "hdd", 8<<20)
	s.mu.RLock()
	v := s.volumes[op.VolumeID]
	s.mu.RUnlock()
	if v == nil {
		t.Fatal("missing data fixture")
	}
	// This unit measurement excludes background statistics and warmup reads.
	s.cancel()
	s.workers.Wait()
	before := v.store.IOStats()
	barrier := holdNativeMetadata(t, s, v.store)
	defer barrier.Close()
	var err error
	s.opMu.Lock()
	locked := true
	defer func() {
		if locked {
			s.opMu.Unlock()
		}
	}()
	r := &rangeManager{server: s}
	done := make(chan error, 1)
	go func() { done <- r.finishEmptyDrains() }()
	var finished bool
	select {
	case err = <-done:
		finished = true
	case <-time.After(time.Second):
	}
	s.opMu.Unlock()
	locked = false
	barrier.Close()
	if !finished {
		err = <-done
		t.Fatal("idle drain check waited for node admission despite no draining volume", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	after := v.store.IOStats()
	if after.ReadOps != before.ReadOps || after.ViewReadOps != before.ViewReadOps || after.WriteOps != before.WriteOps || after.SyncOps != before.SyncOps {
		t.Fatal("idle drain check touched native storage", before, after)
	}
}

func TestRealDrainStillRefreshesNativeQuotaProtection(t *testing.T) {
	s := testServer(t)
	op := addTestVolume(t, s, "draining-data", "hdd", 8<<20)
	s.mu.Lock()
	v := s.volumes[op.VolumeID]
	v.config.State = "draining"
	s.mu.Unlock()
	barrier := holdNativeMetadata(t, s, v.store)
	defer barrier.Close()
	var err error
	r := &rangeManager{server: s}
	done := make(chan error, 1)
	go func() { done <- r.finishEmptyDrains() }()
	buf := make([]byte, 128<<10)
	deadline := time.Now().Add(3 * time.Second)
	observed := false
	for !observed && time.Now().Before(deadline) {
		n := runtime.Stack(buf, true)
		for _, stack := range strings.Split(string(buf[:n]), "\n\n") {
			if strings.Contains(stack, "finishEmptyDrains") && strings.Contains(stack, "refreshQuotaProtectionLocked") && strings.Contains(stack, "sync.(*RWMutex)") {
				observed = true
				break
			}
		}
		runtime.Gosched()
	}
	barrier.Close()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if !observed {
		t.Fatal("a real drain bypassed native quota/guarantee protection")
	}
	s.mu.RLock()
	retained := s.volumes[op.VolumeID] == v
	s.mu.RUnlock()
	if !retained {
		t.Fatal("volume detached without a committed placement proof")
	}
}
