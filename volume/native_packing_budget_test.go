// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"testing"
)

func TestNativeSmallPUTsPackByteExactPayloads(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	var unaligned int
	for i := uint64(1); i <= 100; i++ {
		k := testKey(1000 + i)
		if _, err := testPut(v, k, []byte{byte(i)}, Options{Accepted: true}); err != nil {
			t.Fatal(i, err)
		}
		v.mu.RLock()
		o, err := v.loadObject(k)
		if err == nil && len(o.Spans) == 1 && o.Spans[0].Location%PageSize != 0 {
			unaligned++
		}
		v.mu.RUnlock()
		if err != nil {
			t.Fatal(err)
		}
	}
	if unaligned < 90 {
		t.Fatalf("small PUTs unnecessarily page-aligned: %d of 100 packed", unaligned)
	}
	if v.sb.PayloadBytes != 100 {
		t.Fatal("payload padding leaked into ownership", v.sb.PayloadBytes)
	}
	for i := uint64(1); i <= 100; i++ {
		mustGet(t, v, testKey(1000+i), []byte{byte(i)})
	}
}

func TestPinnedReadScratchPressurePrecedesPayloadIO(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	key := testKey(1120)
	if _, err := testPut(v, key, bytes.Repeat([]byte("compressed"), 10000), Options{Compression: Codec(Gzip)}); err != nil {
		t.Fatal(err)
	}
	pool := memorybudget.New(32 << 20)
	if err := v.SetMemoryBudget(pool); err != nil {
		t.Fatal(err)
	}
	pin, err := v.PinRead(key, 0, 100, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	before, _ := pool.Usage()
	pool.SetLimit(before + 1024)
	ioBefore := v.IOStats()
	called := false
	err = pin.WithReadView(func(ReadView) error { called = true; return nil })
	if !errors.Is(err, ErrWritebackPressure) || called {
		t.Fatal("unbudgeted decode entered callback", err, called)
	}
	if after := v.IOStats(); after.ReadBytes != ioBefore.ReadBytes {
		t.Fatal("payload read before scratch admission", after.ReadBytes-ioBefore.ReadBytes)
	}
	after, _ := pool.Usage()
	if after != before {
		t.Fatal("failed scratch reservation leaked", before, after)
	}
	pool.SetLimit(32 << 20)
	if err = pin.WithReadView(func(view ReadView) error {
		if view.Length != 100 {
			t.Fatal(view.Length)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	after, _ = pool.Usage()
	if after != before {
		t.Fatal("scratch survived callback", before, after)
	}
}
