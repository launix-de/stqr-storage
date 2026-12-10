// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestMemoryBudgetBootstrapAndCommittedPolicy(t *testing.T) {
	s := &Server{cfg: Config{MaxRAMPercent: 1}, memory: memoryBudgetState{probe: func() (uint64, error) { return 1 << 30, nil }}}
	if e := s.initMemoryBudget(); e != nil {
		t.Fatal(e)
	}
	if physical, effective, connection := s.memoryLimits(); physical != 1<<30 || effective != 16<<20 || connection != 16<<20 {
		t.Fatal(physical, effective, connection)
	}
	// A committed automatic setting must override a nonzero YAML bootstrap.
	s.currentSystem.Store(&systemView{manifest: systemManifest{MaxRAMPercent: 0}})
	if e := s.initMemoryBudget(); e != nil {
		t.Fatal(e)
	}
	if _, effective, _ := s.memoryLimits(); effective != 1<<28 {
		t.Fatal("committed automatic lost", effective)
	}
	credit, ok := s.memoryBudgetPool().TryReserve(nil, 24<<20)
	if !ok {
		t.Fatal("legal write budget unavailable")
	}
	s.applyMemoryPolicy(1)
	if used, limit := s.memoryBudgetPool().Usage(); used != 24<<20 || limit != 16<<20 {
		t.Fatal("policy shrink discarded live credit", used, limit)
	}
	if _, ok = s.memoryBudgetPool().TryReserve(nil, 1); ok {
		t.Fatal("shrink admitted bytes")
	}
	credit.Release()
	if view := s.memoryBudgetView(); view["configured"] != "1" || view["used"] != "0" || view["maximum"] != "536870912" {
		t.Fatal(view)
	}
}
func TestMemoryProbeFailureIsFiniteAndRetryable(t *testing.T) {
	calls := 0
	s := &Server{memory: memoryBudgetState{probe: func() (uint64, error) {
		calls++
		if calls == 1 {
			return 0, errors.New("probe failed")
		}
		return 1 << 30, nil
	}}}
	if e := s.initMemoryBudget(); e == nil {
		t.Fatal("probe failure hidden")
	}
	if used, limit := s.memoryBudgetPool().Usage(); used != 0 || limit != 0 {
		t.Fatal("probe failed open", used, limit)
	}
	if _, e := s.memoryBudgetPool().Reserve(context.Background(), nil, 1); e == nil {
		t.Fatal("unknown capacity allocated")
	}
	if e := s.initMemoryBudget(); e != nil {
		t.Fatal("probe could not retry", e)
	}
	if _, effective, _ := s.memoryLimits(); effective != 1<<28 {
		t.Fatal(effective)
	}
}
func TestMaxRAMConfigPercentAndLocalUpdateRejection(t *testing.T) {
	o, e := ParseOptions([]string{"--maxram", "40", "--ram-bytes", "1048576"}, nil)
	if e != nil {
		t.Fatal(e)
	}
	o.values["bootstrap-public-key"] = testBootstrapPublicKey()
	c, e := loadConfig(filepath.Join(t.TempDir(), "config"), o)
	if e != nil || c.MaxRAMPercent != 40 || c.RAMBytes != 1<<20 {
		t.Fatal(c.MaxRAMPercent, c.RAMBytes, e)
	}
	for _, raw := range []string{"maxram: -1\n", "maxram: 18446744073709551616\n", "maxram: 1.5\n", "maxram: 51\n", "maxram: 8388608\n", "<<: &limits {maxram: 18446744073709551616}\n"} {
		path := filepath.Join(t.TempDir(), "config")
		if e := os.WriteFile(path, []byte(raw), 0600); e != nil {
			t.Fatal(e)
		}
		if _, e := loadConfig(path, Options{values: map[string]string{"bootstrap-public-key": testBootstrapPublicKey()}}); e == nil {
			t.Fatal("invalid maxram accepted", raw)
		}
	}
	for _, raw := range []string{"<<: &limits {maxram: 40}\n", "maxram: &percent 40\nram_bytes: *percent\n"} {
		path := filepath.Join(t.TempDir(), "config")
		if e := os.WriteFile(path, []byte(raw), 0600); e != nil {
			t.Fatal(e)
		}
		if cfg, e := loadConfig(path, Options{values: map[string]string{"bootstrap-public-key": testBootstrapPublicKey()}}); e != nil || cfg.MaxRAMPercent != 40 {
			t.Fatal("valid merged/aliased maxram rejected", cfg.MaxRAMPercent, e)
		}
	}
	for _, n := range []string{"51", "-1", "18446744073709551616"} {
		options, err := ParseOptions([]string{"--maxram", n}, nil)
		if err == nil {
			options.values["bootstrap-public-key"] = testBootstrapPublicKey()
			_, err = loadConfig(filepath.Join(t.TempDir(), "config"), options)
		}
		if err == nil {
			t.Fatal("invalid CLI percentage accepted", n)
		}
	}
	s := &Server{cfg: Config{MaxRAMPercent: 4}}
	if e := s.updateConfig(map[string]json.RawMessage{"maxram": json.RawMessage("8")}); statusOf(e) != 400 || s.cfg.MaxRAMPercent != 4 {
		t.Fatal("maxram was persisted as local config", e)
	}
}

func TestMemoryPolicyRejectsTooSmallPhysicalRAMAndInvalidPercent(t *testing.T) {
	for _, q := range []struct{ physical, percent uint64 }{{(32 << 20) - 1, 25}, {1 << 30, 51}} {
		s := &Server{cfg: Config{MaxRAMPercent: q.percent}, memory: memoryBudgetState{probe: func() (uint64, error) { return q.physical, nil }}}
		if e := s.initMemoryBudget(); e == nil {
			t.Fatal("invalid working-memory configuration accepted", q)
		}
		if _, limit := s.memoryBudgetPool().Usage(); limit != 0 {
			t.Fatal("failed open", limit)
		}
	}
}
