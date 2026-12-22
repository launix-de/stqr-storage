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

type membershipMetadataProbe struct {
	VolumeIO
	metadata, ordinary int
	cancel             context.CancelFunc
}

func (p *membershipMetadataProbe) borrowAt(off uint64, n int) ([]byte, int, error) {
	p.ordinary++
	return p.VolumeIO.(interface {
		borrowAt(uint64, int) ([]byte, int, error)
	}).borrowAt(off, n)
}
func (p *membershipMetadataProbe) borrowMetadataAt(off uint64, n int) ([]byte, int, error) {
	p.metadata++
	data, read, err := p.VolumeIO.(interface {
		borrowMetadataAt(uint64, int) ([]byte, int, error)
	}).borrowMetadataAt(off, n)
	if p.cancel != nil {
		p.cancel()
	}
	return data, read, err
}

func TestKeyMembershipUsesIndependentRandomMetadataMapping(t *testing.T) {
	v, file := mappedTestVolume(t, 4<<20)
	for i := uint64(1); i <= 96; i++ {
		if _, err := testPut(v, testKey(i), bytes.Repeat([]byte{byte(i)}, 128), Options{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	if len(file.metadataMapping) != len(file.mapping) || !strings.Contains(mappingFlags(t, file.metadataMapping), " rr ") {
		t.Fatal("foreground tree access did not use random metadata advice")
	}
	meter := v.dev.(*meteredIO)
	probe := &membershipMetadataProbe{VolumeIO: file}
	meter.VolumeIO = probe
	before := v.IOStats()
	if err := v.WarmKeyMembership(context.Background()); err != nil {
		t.Fatal(err)
	}
	after := v.IOStats()
	if probe.metadata == 0 || probe.ordinary != 0 {
		t.Fatal("membership bypassed metadata-only mapping", probe.metadata, probe.ordinary)
	}
	if len(file.metadataMapping) != len(file.mapping) || &file.metadataMapping[0] == &file.mapping[0] {
		t.Fatal("membership lacks separate metadata VMA")
	}
	if !strings.Contains(mappingFlags(t, file.metadataMapping), " rr ") || strings.Contains(mappingFlags(t, file.mapping), " rr ") {
		t.Fatal("metadata advice absent or foreground advice changed")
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
	probe := &membershipMetadataProbe{VolumeIO: file, cancel: cancel}
	v.dev.(*meteredIO).VolumeIO = probe
	err := v.WarmKeyMembership(ctx)
	if !errors.Is(err, context.Canceled) || probe.metadata != 1 || probe.ordinary != 0 {
		t.Fatal("canceled metadata scan continued touching backend", err, probe.metadata, probe.ordinary)
	}
	if v.keyMembership.Load() != nil || !v.MayContainObject(testKey(99999)) {
		t.Fatal("canceled census claimed absence")
	}
}
