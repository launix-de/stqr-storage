// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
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
