// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"testing"
	"time"
)

func TestCheckpointBurstSharesCapturedCut(t *testing.T) {
	v, dev := newCheckpointGate(t)
	if _, err := testPut(v, testKey(1), []byte("first"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	cut := v.Header().Generation
	before := v.IOStats().SyncOps
	entered, release := dev.arm(nil)
	defer release()
	results := make(chan error, 32)
	for range 32 {
		go func() { results <- v.CheckpointThrough(cut) }()
	}
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("checkpoint did not start")
	}
	if _, err := testPut(v, testKey(1), []byte("later"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	later := v.Header().Generation
	release()
	for range 32 {
		awaitCheckpointTest(t, results)
	}
	if delta := v.IOStats().SyncOps - before; delta != 4 {
		t.Fatalf("32 same-cut fences performed %d physical syncs, want4", delta)
	}
	if !v.IsDurableThrough(cut) || v.IsDurableThrough(later) {
		t.Fatal("captured cut included or failed to confirm the wrong generation")
	}
	for range 32 {
		if err := v.CheckpointThrough(cut); err != nil {
			t.Fatal(err)
		}
	}
	if delta := v.IOStats().SyncOps - before; delta != 4 {
		t.Fatalf("covered cut repeated storage work: %d", delta)
	}
	if err := v.CheckpointThrough(later); err != nil {
		t.Fatal(err)
	}
	if delta := v.IOStats().SyncOps - before; delta != 8 {
		t.Fatalf("later cut physical syncs: %d", delta)
	}
	t.Log("logical_fences=65 captured_cut_checkpoint=1 raw_syncs_for_captured_cut=4 later_checkpoint=1 later_raw_syncs=4 covered_repeats_raw_syncs=0")
}
func TestCheckpointBurstPropagatesPhysicalFailure(t *testing.T) {
	v, dev := newCheckpointGate(t)
	if _, err := testPut(v, testKey(1), []byte("accepted"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	cut := v.Header().Generation
	before := v.IOStats().SyncOps
	entered, release := dev.arm(errors.New("injected physical fence failure"))
	defer release()
	results := make(chan error, 32)
	for range 32 {
		go func() { results <- v.CheckpointThrough(cut) }()
	}
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("checkpoint did not start")
	}
	release()
	for range 32 {
		select {
		case err := <-results:
			if err == nil {
				t.Fatal("failed storage cut was acknowledged")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("failed checkpoint waiter did not complete")
		}
	}
	if v.IsDurableThrough(cut) {
		t.Fatal("failed fence advanced durability")
	}
	if delta := v.IOStats().SyncOps - before; delta != 1 {
		t.Fatalf("failed checkpoint was repeated: %d physical attempts", delta)
	}
}
