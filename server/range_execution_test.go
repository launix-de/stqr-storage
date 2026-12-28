// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"net/http/httptest"

	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestRangeExecutionSharesWorkerWithForegroundHelper(t *testing.T) {
	source, target, _, probe, b, p := rangeImportFixture(t)
	r := source.node.scopes
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	probe.mu.Lock()
	probe.entered, probe.release = entered, release
	probe.mu.Unlock()
	worker := make(chan error, 1)
	go func() { worker <- r.move(ctx, p) }()
	select {
	case <-entered:
	case err := <-worker:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	actor := userPrincipal(t, source.node)
	key := volume.ObjectID{31}
	opt := volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}
	appendAtOld := func(ctx context.Context) <-chan error {
		done := make(chan error, 1)
		go func() { _, err := b.Append(ctx, actor, key, []byte("once"), opt); done <- err }()
		return done
	}
	await := func(n int64) {
		t.Helper()
		for {
			r.pgRuntime.executionsMu.Lock()
			e := r.pgRuntime.executions[p.id()]
			shared := e != nil && e.refs == 1 && e.urgent.Load() == n
			r.pgRuntime.executionsMu.Unlock()
			if shared {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatal("priority waiters", n)
			case <-time.After(time.Millisecond):
			}
		}
	}
	first := appendAtOld(ctx)
	await(1)
	withdrawn, stop := context.WithCancel(ctx)
	second := appendAtOld(withdrawn)
	await(2)
	stop()
	if err := <-second; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	await(1)
	close(release)
	if err := <-worker; err != nil {
		t.Fatal(err)
	}
	// The foreground wait is bounded even when the shared worker is
	// blocked. After it completes, retry the same append exactly once.
	err := <-first
	if statusOf(err) == 503 && err.Error() == "key handoff still pending" {
		err = <-appendAtOld(ctx)
	}
	var redirect *objectRedirect
	if !errors.As(err, &redirect) {
		t.Fatal("missing redirect", err)
	}
	incoming, err := target.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err = incoming.Append(ctx, actor, key, []byte("once"), opt); err != nil {
			t.Fatal(err)
		}
	}
	data, _, err := incoming.Get(ctx, actor, key)
	if err != nil || string(data) != "once" {
		t.Fatal(data, err)
	}
	r.pgRuntime.executionsMu.Lock()
	remaining := len(r.pgRuntime.executions)
	r.pgRuntime.executionsMu.Unlock()
	if remaining != 0 {
		t.Fatal("execution gate leaked")
	}
}

func TestRebuildYieldsWithoutStarvingUnderForegroundLoad(t *testing.T) {
	s := testServer(t)
	v := addReplicaDataVolume(t, s, "pressure", "hdd", 8<<20)
	release := v.BeginForegroundWait()
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.waitForUserIO(ctx, v); err != nil {
		t.Fatal("foreground load starved maintenance", err)
	}
	cancel()
	if err := s.waitForUserIO(ctx, v); err != context.Canceled {
		t.Fatal("cancelled maintenance ignored context", err)
	}
}

// A refused candidate must not report a permanent capacity failure to an
// independent writer. Its retry goes to the still authoritative source.
func TestRangeCapacityHelperRetriesAbortedHandoff(t *testing.T) {
	source, _, dst, _, b, p := rangeImportFixture(t)
	r := source.node.scopes
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := dst.SetAdmission(func(volume.StorageChange) (uint64, error) { return 0, volume.ErrFull }); err != nil {
		t.Fatal(err)
	}
	if err := r.move(ctx, p); statusOf(err) != 507 {
		t.Fatal("candidate did not reject import", err)
	}
	if err := r.cancelBeforeFence(ctx, p, volume.ErrFull); statusOf(err) != 507 {
		t.Fatal(err)
	}
	if err := r.move(ctx, p); !errors.Is(err, errControlConflict) {
		t.Fatal("aborted move ran again", err)
	}
	actor := userPrincipal(t, source.node)
	key := volume.ObjectID{1}
	got, _, err := b.Get(ctx, actor, key)
	if err != nil || len(got) != 32<<10 {
		t.Fatal("lost original", err)
	}
	if _, err = b.Put(ctx, actor, key, []byte("retry"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	response := httptest.NewRecorder()
	s3Failure(response, volume.ErrBusy)
	if response.Code != 503 || objectStatus(volume.ErrBusy) != 503 {
		t.Fatal("busy write must be retryable", response.Code)
	}
}
