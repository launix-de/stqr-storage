// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package volume

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

func TestKeyMembershipUsesRandomMapping(t *testing.T) {
	v, file := mappedTestVolume(t, 4<<20)
	for i := uint64(1); i <= 96; i++ {
		if _, err := testPut(v, testKey(i), bytes.Repeat([]byte{byte(i)}, 128), Options{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	if len(file.mapping) == 0 || !strings.Contains(mappingFlags(t, file.mapping), " rr ") {
		t.Fatal("foreground tree access did not use random metadata advice")
	}
	meter := v.dev.(*meteredIO)
	probe := &scanMappingProbe{VolumeIO: file}
	meter.VolumeIO = probe
	before := v.IOStats()
	if err := v.WarmKeyMembership(context.Background()); err != nil {
		t.Fatal(err)
	}
	after := v.IOStats()
	if probe.reads == 0 {
		t.Fatal("membership bypassed volume mapping", probe.reads)
	}
	if after.ViewReadBytes <= before.ViewReadBytes || after.ReadOps != before.ReadOps || after.WriteOps != before.WriteOps || after.SyncOps != before.SyncOps {
		t.Fatal("membership lost original view metering or performed extra storage I/O", before, after)
	}
	mustGet(t, v, testKey(1), bytes.Repeat([]byte{1}, 128))
}

func TestKeyMembershipMetadataCancellationLeavesUnknown(t *testing.T) {
	v, file := mappedTestVolume(t, 4<<20)
	for i := uint64(1); i <= 96; i++ {
		if _, err := testPut(v, testKey(i), []byte("x"), Options{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	probe := &scanMappingProbe{VolumeIO: file, cancelAt: 1, cancel: cancel}
	v.dev.(*meteredIO).VolumeIO = probe
	err := v.WarmKeyMembership(ctx)
	if !errors.Is(err, context.Canceled) || probe.reads != 1 {
		t.Fatal("canceled metadata scan continued touching backend", err, probe.reads)
	}
	if v.keyMembership.Load() != nil || !v.MayContainObject(testKey(99999)) {
		t.Fatal("canceled census claimed absence")
	}
}
