// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/volume"
)

func TestTransferLanes(t *testing.T) {
	for _, tc := range []struct {
		users int64
		free  uint64
		want  int
	}{
		{0, 100, 4}, {1, 100, 2}, {4, 100, 1}, {0, 20, 2}, {0, 10, 1}, {4, 0, 1},
	} {
		stats := volume.Stats{CapacityPhysical: 100, AdmissionFreePhysical: tc.free}
		if got := transferLanes(tc.users, stats, nil); got != tc.want {
			t.Errorf("%+v: got %d", tc, got)
		}
		if transferLanes(tc.users, stats, volume.ErrBusy) != 1 {
			t.Fatal("busy volume gained lanes")
		}
	}
}

func TestTransferAdmissionProgress(t *testing.T) {
	s := testServer(t)
	a := addReplicaDataVolume(t, s, "transfer-a", "hdd", 8<<20)
	b := addReplicaDataVolume(t, s, "transfer-b", "hdd", 8<<20)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var waits [4]func()
	for i := range waits {
		waits[i] = a.BeginForegroundWait()
	}
	s.ioPriority.users.Store(4)
	defer s.ioPriority.users.Store(0)
	acquire := func(v *volume.Volume) func() {
		end, err := s.beginTransferIO(ctx, v)
		if err != nil {
			t.Fatal(err)
		}
		return end
	}
	hold := acquire(a)
	type result struct {
		end func()
		err error
	}
	queue := func(ctx context.Context, want int) <-chan result {
		t.Helper()
		done := make(chan result, 1)
		go func() { end, err := s.beginTransferIO(ctx, a); done <- result{end, err} }()
		for {
			l := &s.ioPriority.transfers
			l.mu.Lock()
			q := l.volumes[a]
			ok := q != nil && q.waiting.Len() == want
			l.mu.Unlock()
			if ok {
				return done
			}
			select {
			case r := <-done:
				t.Fatalf("admitted before release: %v", r.err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(time.Millisecond):
			}
		}
	}
	cancelled, stop := context.WithCancel(ctx)
	first := queue(cancelled, 1)
	second := queue(ctx, 2)
	e := &rangeExecution{}
	helper := queue(context.WithValue(ctx, rangeExecutionKey{}, e), 3)
	// Other volumes and newly urgent work can proceed while a is saturated.
	other := acquire(b)
	acquire(b)()
	other()
	e.urgent.Store(1)
	urgent := <-helper
	if urgent.err != nil {
		t.Fatal(urgent.err)
	}
	stop()
	if r := <-first; r.err != context.Canceled || r.end != nil {
		t.Fatal("cancelled waiter acquired a lane")
	}
	third := queue(ctx, 2)
	hold()
	next := <-second
	if next.err != nil {
		t.Fatal(next.err)
	}
	// Even sustained foreground demand and a dependent transfer leave
	// one background lane. Dropping demand opens additional lanes.
	select {
	case <-third:
		t.Fatal("ignored foreground pressure")
	default:
	}
	for _, done := range waits {
		done()
	}
	extra := <-third
	if extra.err != nil {
		t.Fatal(extra.err)
	}
	next.end()
	extra.end()
	// A late urgent completion must not retire a newer queue on this volume.
	release := acquire(a)
	urgent.end()
	release()
	l := &s.ioPriority.transfers
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.volumes) != 0 || s.ioPriority.rebuilds.Load() != 0 {
		t.Fatal("leaked transfer admission")
	}
}

func TestHDDTransferYieldsToLocalPayload(t *testing.T) {
	s := testServer(t)
	a := addReplicaDataVolume(t, s, "source", "hdd", 8<<20)
	b := addReplicaDataVolume(t, s, "other", "hdd", 8<<20)
	r, err := a.BeginPayload(volume.Key{Bucket: volume.ID{1}}, volume.PayloadPut, 0, 1<<20, volume.Options{Accepted: true}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Abort()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	short, stop := context.WithTimeout(ctx, 5*time.Millisecond)
	defer stop()
	if end, err := s.beginTransferIO(short, a); err != context.DeadlineExceeded {
		if end != nil {
			end()
		}
		t.Fatalf("background read did not yield: %v", err)
	}
	execution := &rangeExecution{}
	execution.urgent.Store(1)
	for _, tc := range []struct {
		ctx context.Context
		v   *volume.Volume
	}{{context.WithValue(ctx, rangeExecutionKey{}, execution), a}, {ctx, b}} {
		bypass, done := context.WithTimeout(tc.ctx, 10*time.Millisecond)
		end, err := s.beginTransferIO(bypass, tc.v)
		done()
		if err != nil {
			t.Fatal(err)
		}
		end()
	}

	// Sustained write pressure must still allow background progress.
	end, err := s.beginTransferIO(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	end()
}

func TestTransferBatchesPinnedReads(t *testing.T) {
	s := testServer(t)
	v := addReplicaDataVolume(t, s, "source", "hdd", 16<<20)
	key := volume.Key{Bucket: volume.ID{1}, Object: volume.ObjectID{2}}
	data := make([]byte, 2<<20+53)
	for i := range data {
		data[i] = byte(i % 251)
	}
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Put(key, data, volume.Options{})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	pin, err := v.PinRead(key, 0, ^uint64(0), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	n := 0
	err = s.walkRangePin(context.Background(), v, pin, func(at uint64, b []byte) error {
		if s.ioPriority.rebuilds.Load() != 0 || int(at) != n || len(b) != min(1<<20, len(data)-n) || !bytes.Equal(b, data[n:n+len(b)]) {
			t.Fatalf("offset %d length %d expected at %d", at, len(b), n)
		}
		n += len(b)
		return nil
	})
	if err != nil || n != len(data) {
		t.Fatal(n, err)
	}
	if v.ForegroundDemand() != 0 {
		t.Fatal("transfer counted as a client")
	}
	pin.MarkForeground()
	pin.MarkForeground()
	if v.ForegroundDemand() != 1 {
		t.Fatal("expected one foreground reader")
	}
	pin.Close()
	pin.Close()
	if v.ForegroundDemand() != 0 {
		t.Fatal("reader leaked after close")
	}
}
