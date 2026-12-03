// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"io"
	"testing"
)

func TestUncachedDescriptorCreditOwnsConsumerLifetime(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	key := testKey(1200)
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	const count = 600
	err = h.Restore(key, Info{Length: count * 2}, func(yield func(uint64, io.Reader, uint64) error) error {
		for i := 0; i < count; i++ {
			if err := yield(uint64(i*2), bytes.NewReader([]byte{'x'}), 1); err != nil {
				return err
			}
		}
		return nil
	}, Options{})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	pool := memorybudget.New(16 << 20)
	if err = v.SetMemoryBudget(pool); err != nil {
		t.Fatal(err)
	}
	v.SetCacheLimits(-1, 1)
	before, _ := pool.Usage()
	h, err = v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	_, err = withPublishedObjectHandle(h, key, func(view *Volume, o *object) (Info, error) {
		if len(o.Spans) != count || view.metadataLease == nil {
			t.Fatal("not a scoped uncached descriptor", len(o.Spans))
		}
		during, _ := pool.Usage()
		if during < before+count*160 {
			t.Fatal("decoder returned an uncharged live descriptor", before, during)
		}
		return o.Info, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	after, _ := pool.Usage()
	if after != before {
		t.Fatal("descriptor lease escaped consumer", before, after)
	}
	pin, err := v.PinRead(key, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	retained, _ := pool.Usage()
	if retained < before+count*160 {
		t.Fatal("pin did not own detached descriptor", before, retained)
	}
	pin.Close()
	after, _ = pool.Usage()
	if after != before {
		t.Fatal("pin descriptor credit leaked", before, after)
	}
}
