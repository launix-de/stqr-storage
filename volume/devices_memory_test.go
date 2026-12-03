// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package volume

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

var errDiscoveryPressure = errors.New("discovery test budget exhausted")

type discoveryTestBudget struct{ used, peak, limit uint64 }

func (b *discoveryTestBudget) reserve(n uint64) (func(), error) {
	if n > b.limit-b.used {
		return nil, errDiscoveryPressure
	}
	b.used += n
	b.peak = max(b.peak, b.used)
	var once sync.Once
	return func() { once.Do(func() { b.used -= n }) }, nil
}
func discoveryFixture(t *testing.T, devices int) linuxDevicePaths {
	t.Helper()
	root := t.TempDir()
	p := linuxDevicePaths{filepath.Join(root, "sys"), filepath.Join(root, "dev"), filepath.Join(root, "mapper"), filepath.Join(root, "mountinfo"), filepath.Join(root, "swaps")}
	for _, dir := range []string{p.sys, p.dev, p.mapper} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	fixtureFile(t, p.mountinfo, "23 1 8:1 / /mnt rw - ext4 /dev/other rw\n")
	fixtureFile(t, p.swaps, "Filename Type Size Used Priority\n")
	for i := 0; i < devices; i++ {
		name := fmt.Sprintf("dm-%04d", i)
		base := filepath.Join(p.sys, name)
		fixtureFile(t, filepath.Join(base, "dev"), fmt.Sprintf("253:%d", i))
		fixtureFile(t, filepath.Join(base, "size"), "8000")
		fixtureFile(t, filepath.Join(base, "ro"), "0")
		fixtureFile(t, filepath.Join(base, "queue/rotational"), "0")
		fixtureFile(t, filepath.Join(base, "dm/uuid"), "LVM-test")
		fixtureFile(t, filepath.Join(p.dev, name), "")
		if err := os.Symlink(filepath.Join(p.dev, name), filepath.Join(p.mapper, fmt.Sprintf("available-%04d", i))); err != nil {
			t.Fatal(err)
		}
	}
	return p
}
func TestDeviceDiscoveryBudgetsCumulativeCollectionsWithoutCandidateCap(t *testing.T) {
	p := discoveryFixture(t, 180)
	tiny := &discoveryTestBudget{limit: 32 << 10}
	m := &discoveryMemory{ctx: context.Background(), reserve: tiny.reserve}
	out, err := availableDevicePaths(p, m)
	m.close()
	if !errors.Is(err, errDiscoveryPressure) || out != nil || tiny.used != 0 {
		t.Fatal("pressure leaked/returned partial candidates", len(out), err, tiny.used)
	}
	large := &discoveryTestBudget{limit: 32 << 20}
	m = &discoveryMemory{ctx: context.Background(), reserve: large.reserve}
	out, err = availableDevicePaths(p, m)
	if err != nil || len(out) != 180 {
		m.close()
		t.Fatal("valid candidates capped", len(out), err)
	}
	for _, d := range out {
		if d.Type != "lvm" || d.Class != "ssd" || len(d.Aliases) != 1 {
			t.Fatal("LVM/alias semantics changed", d)
		}
	}
	if large.used == 0 {
		t.Fatal("producer collections not charged")
	}
	m.close()
	m.close()
	if large.used != 0 {
		t.Fatal("producer credits leaked", large.used)
	}
}
func TestDeviceDiscoveryMalformedAndCancelledRefundAllCredits(t *testing.T) {
	p := discoveryFixture(t, 1)
	fixtureFile(t, p.mountinfo, "malformed\n")
	budget := &discoveryTestBudget{limit: 1 << 20}
	m := &discoveryMemory{ctx: context.Background(), reserve: budget.reserve}
	_, err := availableDevicePaths(p, m)
	m.close()
	if !errors.Is(err, ErrCorrupt) || budget.used != 0 {
		t.Fatal("malformed mount table did not refund", err, budget.used)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	out, done, err := ListBlockdevicesContext(ctx, budget.reserve, t.TempDir())
	done()
	done()
	if !errors.Is(err, context.Canceled) || out != nil || budget.used != 0 {
		t.Fatal("cancelled discovery published/leaked", err, budget.used)
	}
}
func TestDeviceDiscoveryResultCreditsOutliveProducerAndRefundOnCleanup(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "free-candidate")
	fixtureFile(t, path, "test bytes")
	budget := &discoveryTestBudget{limit: 1 << 30}
	out, done, err := ListBlockdevicesContext(context.Background(), budget.reserve, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	found := false
	for _, d := range out {
		found = found || d.Path == path
	}
	if !found {
		t.Fatal("unclaimed file not offered")
	}
	if budget.used == 0 || budget.peak <= budget.used {
		t.Fatal("producer/result ownership not separated", budget.used, budget.peak)
	}
	done()
	done()
	if budget.used != 0 {
		t.Fatal("result credits not released", budget.used)
	}
}
func TestDeviceDiscoveryResultCancellationRefunds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	budget := &discoveryTestBudget{limit: 1 << 20}
	reserve := func(n uint64) (func(), error) { release, err := budget.reserve(n); cancel(); return release, err }
	out, done, err := ListBlockdevicesContext(ctx, reserve, t.TempDir())
	done()
	if !errors.Is(err, context.Canceled) || out != nil || budget.used != 0 {
		t.Fatal("late cancellation published/leaked", err, budget.used)
	}
}

func TestDeviceDiscoveryRejectsGrowingProcBeforeInputAllocation(t *testing.T) {
	p := discoveryFixture(t, 0)
	fixtureFile(t, p.mountinfo, "23 1 8:1 / /mnt "+strings.Repeat("x", 4<<20)+" - ext4 /dev/other rw\n")
	budget := &discoveryTestBudget{limit: 32 << 10}
	m := &discoveryMemory{ctx: context.Background(), reserve: budget.reserve}
	out, err := availableDevicePaths(p, m)
	m.close()
	if !errors.Is(err, errDiscoveryPressure) || out != nil || budget.used != 0 || budget.peak > budget.limit {
		t.Fatal("unbounded proc producer or leaked credit", err, budget.used, budget.peak)
	}
}

func TestDeviceDiscoveryStreamsProcWithBoundedScratch(t *testing.T) {
	p := discoveryFixture(t, 0)
	fixtureFile(t, p.mountinfo, strings.Repeat("23 1 8:1 / /mnt rw - ext4 /dev/other rw\n", 100000))
	budget := &discoveryTestBudget{limit: 32 << 10}
	m := &discoveryMemory{ctx: context.Background(), reserve: budget.reserve}
	out, err := availableDevicePaths(p, m)
	m.close()
	if err != nil || len(out) != 0 || budget.used != 0 || budget.peak > budget.limit {
		t.Fatal("proc input retained beyond current line", err, budget.used, budget.peak)
	}
}
