// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"runtime"
	"strings"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type serverCASReaderProbe struct {
	reader         io.ReadSeeker
	outsideBackend bool
	backend        bool
	bytes          int
}

// Keep the staged source rewindable when admission discovers a late stripe.
// Count bytes per attempt, but retain any out-of-backend read across retries.
func (p *serverCASReaderProbe) Seek(offset int64, whence int) (int64, error) {
	pos, err := p.reader.Seek(offset, whence)
	if err == nil && whence == io.SeekStart {
		p.bytes = 0
		p.backend = false
	}
	return pos, err
}

func (p *serverCASReaderProbe) Read(b []byte) (int, error) {
	inside := false
	pcs := make([]uintptr, 32)
	n := runtime.Callers(1, pcs)
	frames := runtime.CallersFrames(pcs[:n])
	for {
		f, more := frames.Next()
		if strings.Contains(f.Function, "volume.(*Handle).CASReader") {
			inside = true
		}
		if !more {
			break
		}
	}
	n, err := p.reader.Read(b)
	p.backend = p.backend || inside
	p.outsideBackend = p.outsideBackend || (!inside && n > 0)
	p.bytes += n
	return n, err
}
func TestServerCASStreamsReplacementAndSupportsLargeObjects(t *testing.T) {
	s, v, _, b, _ := authorityFenceFixture(t)
	p := quotaPrincipal(t, s)
	ctx := context.Background()
	id := volume.ObjectID{93}
	old := bytes.Repeat([]byte("o"), (1<<20)+87)
	next := bytes.Repeat([]byte("n"), len(old)+81)
	if _, err := b.Put(ctx, p, id, old, volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	probe := &serverCASReaderProbe{reader: bytes.NewReader(next)}
	before := v.IOStats()
	if _, err := b.mutateUnmetered(ctx, p, id, 0x0108, 0, uint64(len(next)), probe, old, volume.Options{Accepted: true, WholeObject: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if probe.outsideBackend || !probe.backend || probe.bytes != len(next) {
		t.Fatal("replacement copied before entering CASReader", probe.backend, probe.bytes)
	}
	got, _, err := b.Get(ctx, p, id)
	if err != nil || !bytes.Equal(got, next) {
		t.Fatal("large server CAS incorrect", len(got), err)
	}
	if v.IOStats().SyncOps != before.SyncOps {
		t.Fatal("accepted CAS implicitly synced")
	}
	if _, err = b.mutateUnmetered(ctx, p, id, 0x0108, 0, uint64(len(old)), bytes.NewReader([]byte("short")), next, volume.Options{Accepted: true, WholeObject: true, RequestID: volume.ID(client.NewRequestID())}); !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	got, _, err = b.Get(ctx, p, id)
	if err != nil || !bytes.Equal(got, next) {
		t.Fatal("short server CAS exposed intermediate bytes", err)
	}
}
func TestServerCASReaderEntersBackendBeforeConsumingSmallPayload(t *testing.T) {
	s, _, _, b, _ := authorityFenceFixture(t)
	p := quotaPrincipal(t, s)
	ctx := context.Background()
	id := volume.ObjectID{94}
	if _, err := b.Put(ctx, p, id, []byte("before"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	probe := &serverCASReaderProbe{reader: bytes.NewReader([]byte("after"))}
	if _, err := b.mutateUnmetered(ctx, p, id, 0x0108, 0, 5, probe, []byte("before"), volume.Options{Accepted: true, WholeObject: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if probe.outsideBackend || !probe.backend || probe.bytes != 5 {
		t.Fatal("replacement consumed by duplicate server copy", probe.backend, probe.bytes)
	}
}
