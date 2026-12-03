// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"testing"
)

func TestDirtyBudgetSnapshotsRetainExactPageOwnership(t *testing.T) {
	pool := memorybudget.New(1 << 20)
	store := newDirtyStore(10, false)
	store.pool = pool
	if err := store.put(0, bytes.Repeat([]byte("a"), PageSize), dirtyProtected); err != nil {
		t.Fatal(err)
	}
	pinned := pageRetain(store.root)
	if err := store.put(0, bytes.Repeat([]byte("b"), PageSize), dirtyProtected); err != nil {
		t.Fatal(err)
	}
	used, _ := pool.Usage()
	if used != 2*(PageSize+256) {
		t.Fatalf("wrong live allocation charge %d", used)
	}
	store.close()
	used, _ = pool.Usage()
	if used != PageSize+256 {
		t.Fatalf("pin did not retain original page charge %d", used)
	}
	pageRelease(pinned)
	used, _ = pool.Usage()
	if used != 0 {
		t.Fatal("credit leak", used)
	}
}
func TestDirtyBudgetFailureDoesNotPublishOrChangeCounters(t *testing.T) {
	pool := memorybudget.New(5000)
	store := newDirtyStore(10, false)
	store.pool = pool
	if err := store.put(0, make([]byte, PageSize), dirtyProtected); err != nil {
		t.Fatal(err)
	}
	before := store.root
	if err := store.put(PageSize, make([]byte, PageSize), dirtyProtected); !errors.Is(err, ErrWritebackPressure) {
		t.Fatal(err)
	}
	if store.root != before || store.count != 1 || store.held != 1 || store.failed != nil {
		t.Fatal("rejected page changed published state")
	}
	store.close()
	used, _ := pool.Usage()
	if used != 0 {
		t.Fatal("failed allocation leaked", used)
	}
}
func TestSharedDirtyPagesAreChargedOnce(t *testing.T) {
	pool := memorybudget.New(1 << 20)
	stage := newDirtyStore(10, false)
	stage.pool = pool
	accepted := newDirtyStore(10, false)
	accepted.pool = pool
	data := make([]byte, PageSize)
	if err := stage.put(0, data, dirtyProtected); err != nil {
		t.Fatal(err)
	}
	if err := accepted.putShared(0, data, dirtyProtected, pageLookupNode(stage.root, 0).owner); err != nil {
		t.Fatal(err)
	}
	used, _ := pool.Usage()
	if used != PageSize+512 {
		t.Fatal("aliased page charged twice", used)
	}
	stage.close()
	accepted.close()
	used, _ = pool.Usage()
	if used != 0 {
		t.Fatal(used)
	}
}
func TestRAMBudgetSurvivesCheckpointUntilCanonicalClose(t *testing.T) {
	v, _ := memoryVolume(t, 8<<20)
	pool := memorybudget.New(32 << 20)
	if err := v.SetMemoryBudget(pool); err != nil {
		t.Fatal(err)
	}
	if _, err := testPut(v, testKey(77), bytes.Repeat([]byte("x"), 10000), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	used, _ := pool.Usage()
	if used == 0 {
		t.Fatal("checkpoint forgot resident canonical RAM payload")
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	used, _ = pool.Usage()
	if used != 0 {
		t.Fatal("closed volume retained budget", used)
	}
}

func TestNativeExplicitSyncUsesBoundedRedoScratch(t *testing.T) {
	v, err := New(t.TempDir()+"/volume", 32<<20, SSD)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	key := testKey(444)
	data := bytes.Repeat([]byte("a"), 12<<20)
	if _, err = testPut(v, key, data, Options{}); err != nil {
		t.Fatal(err)
	}
	pool := memorybudget.New(16 << 20)
	if err = v.SetMemoryBudget(pool); err != nil {
		t.Fatal(err)
	}
	for off := 0; off < len(data); off += BlockSize / 2 {
		clear(data[off : off+BlockSize/2])
		if _, err = testPutRange(v, key, uint64(off), data[off:off+BlockSize/2], Options{Accepted: true}); err != nil {
			t.Fatalf("patch %d: %v", off, err)
		}
	}
	before, _ := pool.Usage()
	if before < 12<<20 {
		t.Fatal("accepted protected pages not charged", before)
	}
	if err = v.Sync(); err != nil {
		t.Fatal("explicit fence needed an entire second redo image", err)
	}
	after, limit := pool.Usage()
	if after >= before || after > limit {
		t.Fatal("redo/accepted ownership leaked", before, after, limit)
	}
	mustGet(t, v, key, data)
}
