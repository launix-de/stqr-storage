// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package volume

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
	"unsafe"
)

func mappingFlags(t *testing.T, data []byte) string {
	t.Helper()
	address := uintptr(unsafe.Pointer(&data[0]))
	raw, err := os.ReadFile("/proc/self/smaps")
	if err != nil {
		t.Fatal(err)
	}
	inside := false
	for _, line := range strings.Split(string(raw), "\n") {
		var begin, end uintptr
		if n, _ := fmt.Sscanf(line, "%x-%x", &begin, &end); n == 2 {
			inside = address >= begin && address < end
		} else if inside && strings.HasPrefix(line, "VmFlags:") {
			return " " + strings.TrimPrefix(line, "VmFlags:") + " "
		}
	}
	t.Fatal("mapping missing from smaps")
	return ""
}

func TestColdAccountingUsesRandomMapping(t *testing.T) {
	v, file := mappedTestVolume(t, 4<<20)
	for i := uint64(1); i <= 20; i++ {
		if _, err := testPut(v, testKey(i), bytes.Repeat([]byte{byte(i)}, 4096), Options{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	if len(file.mapping) == 0 || !strings.Contains(mappingFlags(t, file.mapping), " rr ") {
		t.Fatal("foreground tree access did not use random metadata advice")
	}
	if ready, err := v.ConfigureAccounting(AccountingOptions{}); err != nil || ready {
		t.Fatal(ready, err)
	}
	before := v.IOStats()
	if err := v.WarmAccounting(context.Background()); err != nil {
		t.Fatal(err)
	}
	after := v.IOStats()
	if after.SyncOps != before.SyncOps || after.WriteOps != before.WriteOps || after.ReadOps != before.ReadOps || after.ViewReadBytes <= before.ViewReadBytes {
		t.Fatal("census must borrow metadata without writes/syncs/positioned reads", before, after)
	}
	mustGet(t, v, testKey(1), bytes.Repeat([]byte{1}, 4096))
}

func TestMetadataMappingBorrowLifetimeAndResize(t *testing.T) {
	v, file := mappedTestVolume(t, 2<<20)
	key := testKey(1)
	if _, err := testPut(v, key, []byte("kept"), Options{}); err != nil {
		t.Fatal(err)
	}
	h, err := v.PinRead(key, 0, 4, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	borrowed, _, err := file.borrowAt(0, PageSize)
	if err != nil {
		t.Fatal(err)
	}
	want := append([]byte(nil), borrowed...)
	grew := make(chan error, 1)
	go func() { grew <- v.Grow(4 << 20) }()
	select {
	case err := <-grew:
		t.Fatal("Grow unmapped a retained metadata view", err)
	case <-time.After(20 * time.Millisecond):
	}
	if !bytes.Equal(borrowed, want) {
		t.Fatal("retained metadata changed before releasing handle")
	}
	h.Close()
	if err = <-grew; err != nil {
		t.Fatal(err)
	}
	checkExtent := func(size int) {
		t.Helper()
		h, err := v.Open(false)
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		if _, _, err = file.borrowAt(uint64(size-PageSize), PageSize); err != nil || len(file.mapping) != size || !strings.Contains(mappingFlags(t, file.mapping), " rr ") {
			t.Fatal("metadata extent mismatch", len(file.mapping), size, err)
		}
	}
	checkExtent(4 << 20)
	if err = file.file.Truncate(6 << 20); err != nil {
		t.Fatal(err)
	}
	if _, err = v.Rescan(); err != nil {
		t.Fatal(err)
	}
	checkExtent(6 << 20)
	if err = v.Shrink(2 << 20); err != nil {
		t.Fatal(err)
	}
	checkExtent(2 << 20)
	mustGet(t, v, key, []byte("kept"))
	if err = v.Close(); err != nil {
		t.Fatal(err)
	}
	if file.mapping != nil {
		t.Fatal("Close leaked the mapping")
	}
}

func TestAccountingWithoutMappingFallsBack(t *testing.T) {
	v, file := mappedTestVolume(t, 2<<20)
	key := testKey(1)
	if _, err := testPut(v, key, []byte("fallback"), Options{}); err != nil {
		t.Fatal(err)
	}
	file.mapMu.Lock()
	if err := unmapVolumeFile(file.mapping); err != nil {
		file.mapMu.Unlock()
		t.Fatal(err)
	}
	file.mapping = nil
	file.mapMu.Unlock()
	if ready, err := v.ConfigureAccounting(AccountingOptions{}); err != nil || ready {
		t.Fatal(ready, err)
	}
	before := v.IOStats()
	if err := v.WarmAccounting(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !v.AccountingReady() || file.mapping != nil || v.IOStats().SyncOps != before.SyncOps {
		t.Fatal("positioned reads prevented accounting or introduced sync")
	}
	mustGet(t, v, key, []byte("fallback"))
}
