// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func mountFile(t *testing.T, path string) *Volume {
	t.Helper()
	v, err := New(path, 16<<20, SSD)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { v.Close() })
	return v
}

func TestMountCleanOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "clean")
	v := mountFile(t, path)
	for i := 1; i <= 360; i++ {
		if _, err := testPut(v, testKey(uint64(i)), []byte("value"), Options{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	if !v.checkedIndex.Load() {
		t.Fatal("new index untrusted")
	}
	at, seal, err := v.mountCertificate()
	if err != nil {
		t.Fatal(err)
	}
	if err = v.Close(); err != nil {
		t.Fatal(err)
	}
	d, err := OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, PageSize)
	if err = readFullAt(d, b, at); err != nil || !bytes.Equal(b, seal) {
		t.Fatal("missing clean record", err)
	}
	v, err = Open(d, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	if !v.checkedIndex.Load() {
		t.Fatal("clean mount still checking")
	}
	if err = readFullAt(d, b, at); err != nil || !bytes.Equal(b, make([]byte, PageSize)) {
		t.Fatal("record survived mount", err)
	}
	mustGet(t, v, testKey(311), []byte("value"))
	// Simulate process loss after Open without running the unmount path.
	if err = d.Close(); err != nil {
		t.Fatal(err)
	}
	v.failed = ErrRecovery
	w := mountFile(t, path)
	deadline := time.Now().Add(5 * time.Second)
	for !w.checkedIndex.Load() {
		mustGet(t, w, testKey(311), []byte("value"))
		if time.Now().After(deadline) {
			t.Fatal("index check never finished")
		}
	}
	mustGet(t, w, testKey(311), []byte("value"))
}

func TestMountCheckedPathAndBounds(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	defer v.Close()
	tx := v.transaction()
	defer tx.close()
	for i := 0; i < 1200; i++ {
		if err := tx.set(&tx.sb.ObjectRoot, nativeKey(i), uint64(i+1)); err != nil {
			t.Fatal(err)
		}
	}
	view := &Volume{dev: v.dev, sb: tx.sb, limit: v.limit, overlay: tx, immutableMetadata: true, checkedIndex: v.checkedIndex}
	var cursor indexKey
	leaves := 0
	for {
		next, more, err := view.checkIndexPath(cursor)
		if err != nil {
			t.Fatal(err)
		}
		leaves++
		if !more {
			break
		}
		if !lessKey(cursor, next) {
			t.Fatal("cursor did not advance")
		}
		cursor = next
	}
	if leaves < 10 {
		t.Fatal("short scan", leaves)
	}
	for i := 0; i < 1200; i++ {
		k := nativeKey(i)
		got, err := view.lookup(k)
		if err != nil || got != uint64(i+1) {
			t.Fatal(i, got, err)
		}
	}
	root := tx.pages[tx.sb.ObjectRoot]
	root[PageSize-1] ^= 1
	view.checkedIndex.Store(false)
	if _, err := view.lookup(nativeKey(0)); !errors.Is(err, ErrCorrupt) {
		t.Fatal("unchecked after crash", err)
	}
	if _, _, err := view.checkIndexPath(indexKey{}); !errors.Is(err, ErrCorrupt) {
		t.Fatal("invalid index approved", err)
	}
	view.checkedIndex.Store(true)
	root[32] = 255
	if _, err := view.lookup(nativeKey(0)); !errors.Is(err, ErrCorrupt) {
		t.Fatal("unsafe prefix", err)
	}
}

func TestMountPreservesOptionalWriteback(t *testing.T) {
	path := filepath.Join(t.TempDir(), "optional")
	v := mountFile(t, path)
	if _, err := testPut(v, testKey(1), []byte("accepted"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	fact, err := v.CloseWithWritebackToken(testID(9))
	if err != nil || !fact.Complete {
		t.Fatal(fact, err)
	}
	w := mountFile(t, path)
	if w.restoredWriteback != fact {
		t.Fatal("optional recovery lost")
	}
	mustGet(t, w, testKey(1), []byte("accepted"))
}

// Tests shared by mmap and positioned I/O builds require a real volume file.
func mappedTestVolume(t *testing.T, size int64) (*Volume, *FileIO) {
	t.Helper()
	v, err := New(filepath.Join(t.TempDir(), "mapped-volume"), size, SSD)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { v.Close() })
	file, ok := v.dev.(*meteredIO).VolumeIO.(*FileIO)
	if !ok || (runtime.GOOS == "linux" && (!file.hasMapping() || len(file.mapping) != int(size))) {
		t.Fatal("file backend was not mapped")
	}
	return v, file
}
