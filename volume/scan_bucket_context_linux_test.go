// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package volume

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type scanMetadataProbe struct {
	VolumeIO
	metadata, ordinary int
	cancelAt           int
	cancel             context.CancelFunc
}

func (p *scanMetadataProbe) borrowAt(off uint64, n int) ([]byte, int, error) {
	p.ordinary++
	return p.VolumeIO.(interface {
		borrowAt(uint64, int) ([]byte, int, error)
	}).borrowAt(off, n)
}
func (p *scanMetadataProbe) borrowMetadataAt(off uint64, n int) ([]byte, int, error) {
	p.metadata++
	b, k, e := p.VolumeIO.(interface {
		borrowMetadataAt(uint64, int) ([]byte, int, error)
	}).borrowMetadataAt(off, n)
	if p.cancel != nil && p.metadata == p.cancelAt {
		p.cancel()
	}
	return b, k, e
}

func TestScanBucketContextUsesMetadataMappingAndCancelsPartialPage(t *testing.T) {
	v, file := mappedTestVolume(t, 4<<20)
	bucket := testID(81)
	for n := byte(0); n < 20; n++ {
		if _, err := testPut(v, Key{Bucket: bucket, Object: ObjectID{n}}, []byte{n}, Options{Accepted: true}); err != nil {
			t.Fatal(err)
		}
	}
	if err := v.Sync(); err != nil {
		t.Fatal(err)
	}
	v.cache.clear()
	if len(file.metadataMapping) != len(file.mapping) || !strings.Contains(mappingFlags(t, file.metadataMapping), " rr ") {
		t.Fatal("foreground tree access did not use random metadata advice")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	probe := &scanMetadataProbe{VolumeIO: file, cancelAt: 4, cancel: cancel}
	v.dev.(*meteredIO).VolumeIO = probe
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	before := v.IOStats()
	rows, err := h.ScanBucketObjectsContext(ctx, bucket, nil, 20)
	if !errors.Is(err, context.Canceled) || rows != nil {
		t.Fatal("cancelled scan exposed partial page", len(rows), err)
	}
	if probe.metadata != 4 || probe.ordinary != 0 {
		t.Fatal("cancellation or metadata route failed", probe.metadata, probe.ordinary)
	}
	if len(file.metadataMapping) != len(file.mapping) || &file.metadataMapping[0] == &file.mapping[0] {
		t.Fatal("no separate metadata mapping")
	}
	if !strings.Contains(mappingFlags(t, file.metadataMapping), " rr ") || strings.Contains(mappingFlags(t, file.mapping), " rr ") {
		t.Fatal("metadata advice absent or changed foreground advice")
	}
	// The same protected view remains usable and includes all stable object IDs.
	rows, err = h.ScanBucketObjectsContext(context.Background(), bucket, nil, 20)
	if err != nil || len(rows) != 20 {
		t.Fatal(len(rows), err)
	}
	for n, r := range rows {
		if r.Key != (Key{Bucket: bucket, Object: ObjectID{byte(n)}}) || r.Info.Length != 1 {
			t.Fatal(n, r)
		}
	}
	after := v.IOStats()
	if after.ViewReadBytes <= before.ViewReadBytes || after.ReadOps != before.ReadOps || after.WriteOps != before.WriteOps || after.SyncOps != before.SyncOps {
		t.Fatal("lost metering or extra writes/syncs", before, after)
	}
}
