// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"math"
	"strings"
	"testing"
)

func TestPhysicalMemoryUsesTotalAndChecksMalformedInput(t *testing.T) {
	n, e := parsePhysicalMemory(strings.NewReader("MemAvailable: 4 kB\nMemTotal: 1048576 kB\n"))
	if e != nil || n != 1<<30 {
		t.Fatal(n, e)
	}
	for _, raw := range []string{"", "MemAvailable: 100 kB\n", "MemTotal: -1 kB\n", "MemTotal: 0 kB\n", "MemTotal: 10 MB\n", "MemTotal: 18446744073709551615 kB\n"} {
		if n, e := parsePhysicalMemory(strings.NewReader(raw)); e == nil {
			t.Fatal("bad input accepted", raw, n)
		}
	}
}
func TestMemoryPolicyPhysicalClampAndConnectionLimits(t *testing.T) {
	for _, q := range []struct{ physical, configured, effective, connection uint64 }{
		{0, 0, 0, 0}, {1 << 30, 0, 1 << 28, (1 << 30) / 10}, {1 << 30, 25, 1 << 28, (1 << 30) / 10},
		{1 << 30, 1, 16 << 20, 16 << 20}, {1 << 30, 50, 1 << 29, (1 << 30) / 10},
		{1 << 30, 51, 0, 0}, {1 << 30, math.MaxUint64, 0, 0},
		{math.MaxUint64, 25, math.MaxUint64 / 4, math.MaxUint64 / 10},
		{math.MaxUint64, 50, math.MaxUint64 / 2, math.MaxUint64 / 10},
		{32 << 20, 1, 16 << 20, (32 << 20) / 10}, {(32 << 20) - 1, 50, 0, 0},
	} {
		a, b := effectiveMemoryLimits(q.physical, q.configured)
		if a != q.effective || b != q.connection {
			t.Fatal(q, a, b)
		}
	}
	for n := uint64(32 << 20); n < (32<<20)+100; n++ {
		for p := uint64(1); p <= 50; p++ {
			if got := percentageBytes(n, p); got != n*p/100 {
				t.Fatal(n, p, got)
			}
		}
	}
}
