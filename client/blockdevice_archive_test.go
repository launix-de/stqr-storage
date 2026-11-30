// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
)

type archiveMemoryDevice struct {
	data  []byte
	calls int
	fail  error
}

func (d *archiveMemoryDevice) ReadAt(ctx context.Context, b []byte, o uint64) error {
	d.calls++
	if d.fail != nil {
		return d.fail
	}
	copy(b, d.data[o:o+uint64(len(b))])
	return ctx.Err()
}
func (d *archiveMemoryDevice) WriteAt(ctx context.Context, b []byte, o uint64) error {
	d.calls++
	if d.fail != nil {
		return d.fail
	}
	copy(d.data[o:o+uint64(len(b))], b)
	return ctx.Err()
}
func TestBlockDeviceArchiveRawRoundTripAndBounds(t *testing.T) {
	ctx := context.Background()
	payload := bytes.Repeat([]byte{3, 7, 0, 2}, (1<<20)/4+128)
	device := &archiveMemoryDevice{data: make([]byte, len(payload))}
	if e := ImportBlockDeviceRaw(ctx, device, uint64(len(payload)), bytes.NewReader(payload)); e != nil {
		t.Fatal(e)
	}
	var out bytes.Buffer
	if e := ExportBlockDeviceRaw(ctx, device, uint64(len(payload)), &out); e != nil || !bytes.Equal(out.Bytes(), payload) {
		t.Fatal(e)
	}
	if device.calls != 4 {
		t.Fatal("expected bounded1MiB chunks", device.calls)
	}
	if e := ImportBlockDeviceRaw(ctx, device, 512, bytes.NewReader(make([]byte, 511))); !errors.Is(e, io.ErrUnexpectedEOF) {
		t.Fatal(e)
	}
	if e := ImportBlockDeviceRaw(ctx, device, 512, bytes.NewReader(make([]byte, 513))); !errors.Is(e, ErrRange) {
		t.Fatal(e)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	before := device.calls
	if e := ImportBlockDeviceRaw(canceled, device, 512, bytes.NewReader(make([]byte, 512))); !errors.Is(e, context.Canceled) || device.calls != before {
		t.Fatal(e)
	}
	device.fail = ErrUnauthorized
	if e := ExportBlockDeviceRaw(ctx, device, 512, io.Discard); !errors.Is(e, ErrUnauthorized) {
		t.Fatal(e)
	}
}
