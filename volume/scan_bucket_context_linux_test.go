// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package volume

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type scanMappingProbe struct {
	VolumeIO
	reads, cancelAt int
	cancel          context.CancelFunc
}

func (p *scanMappingProbe) borrowAt(off uint64, n int) ([]byte, int, error) {
	p.reads++
	data, read, err := p.VolumeIO.(interface {
		borrowAt(uint64, int) ([]byte, int, error)
	}).borrowAt(off, n)
	if p.cancel != nil && p.reads == p.cancelAt {
		p.cancel()
	}
	return data, read, err
}

func TestScanBucketContextUsesRandomMappingAndCancelsPartialPage(t *testing.T) {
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
	if len(file.mapping) == 0 || !strings.Contains(mappingFlags(t, file.mapping), " rr ") {
		t.Fatal("foreground tree access did not use random metadata advice")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	probe := &scanMappingProbe{VolumeIO: file, cancelAt: 4, cancel: cancel}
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
	if probe.reads != 4 {
		t.Fatal("cancellation or metadata route failed", probe.reads)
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
