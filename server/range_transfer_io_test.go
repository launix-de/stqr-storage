// SPDX-License-Identifier: GPL-3.0-only
package server

import (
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
	acquire(b)()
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
	s.ioPriority.users.Store(0)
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
