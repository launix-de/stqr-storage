// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

//go:noinline
func rangeSnapshotPublicationProbe(ctx context.Context, s *Server, v *volume.Volume, key volume.Key, request volume.ID, apply func(*volume.Handle) error, done chan<- error) {
	defer close(done)
	done <- s.publishObjectLocally(ctx, v, key, request, apply)
}

func waitRangeSnapshotPublicationMetadata(t *testing.T, done <-chan error) {
	t.Helper()
	stack := make([]byte, 1<<20)
	deadline := time.Now().Add(3 * time.Second)
	for {
		n := runtime.Stack(stack, true)
		if n == len(stack) {
			stack = make([]byte, len(stack)*2)
			continue
		}
		for _, frame := range strings.Split(string(stack[:n]), "\n\n") {
			if strings.Contains(frame, "rangeSnapshotPublicationProbe") && (strings.Contains(frame, "(*Server).waitQuotaProtection") || strings.Contains(frame, "(*Server).waitUserMetadata") || strings.Contains(frame, "(*quotaLedgerWait).wait")) {
				return
			}
		}
		select {
		case err := <-done:
			t.Fatal("native metadata collision escaped its local publication wait", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("publisher never reached its off-admission metadata wait")
		}
		runtime.Gosched()
	}
}

func TestRangeSnapshotPublicationRetriesPostOpenMetadataCollision(t *testing.T) {
	for _, cancelWait := range []bool{false, true} {
		name := "complete"
		if cancelWait {
			name = "cancel"
		}
		t.Run(name, func(t *testing.T) {
			s, v, probe, b, _ := authorityFenceFixture(t)
			key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{31: 101}}
			if _, err := b.Put(context.Background(), quotaPrincipal(t, s), key.Object, []byte("A"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			opened, resume := make(chan struct{}), make(chan struct{})
			var resumeOnce sync.Once
			unblock := func() { resumeOnce.Do(func() { close(resume) }) }
			defer unblock()
			request := volume.ID(client.NewRequestID())
			record := volume.RequestRecord{ID: request, Key: key, Fingerprint: [32]byte{1}, Result: volume.Result{Info: volume.Info{Length: 1, Compression: volume.Raw}}}
			firstAttempt := make(chan error, 1)
			var calls atomic.Int32
			done := make(chan error, 1)
			go rangeSnapshotPublicationProbe(ctx, s, v, key, request, func(h *volume.Handle) error {
				first := calls.Add(1) == 1
				if first {
					close(opened)
					select {
					case <-resume:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				err := h.RestoreRequestWithOptions(record, volume.Options{Accepted: true})
				if first {
					firstAttempt <- err
				}
				return err
			}, done)
			select {
			case <-opened:
			case <-ctx.Done():
				t.Fatal("publisher did not open its native handle", ctx.Err())
			}
			before := v.IOStats()
			syncsBefore := probe.syncs.Load()
			barrier := holdNativeMetadata(t, s, v)
			defer barrier.Close()
			unblock()
			var nativeErr error
			select {
			case nativeErr = <-firstAttempt:
			case <-ctx.Done():
				barrier.Close()
				t.Fatal("native operation did not return its prepublication certificate", ctx.Err())
			}
			var busy *volume.AdmissionBusyError
			if !errors.As(nativeErr, &busy) || busy.Volume() != v {
				barrier.Close()
				t.Fatalf("not an actual native admission collision: %T %v", nativeErr, nativeErr)
			}
			waitRangeSnapshotPublicationMetadata(t, done)
			assertObjectStripeFree(t, key, true)
			if after := probe.syncs.Load(); after != syncsBefore {
				t.Fatal("metadata collision requested a persistence barrier", syncsBefore, after)
			}
			if cancelWait {
				cancel()
				select {
				case err := <-done:
					if !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
				case <-time.After(2 * time.Second):
					barrier.Close()
					t.Fatal("cancelled publisher waited for metadata")
				}
				barrier.Close()
			} else {
				barrier.Close()
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal("publisher did not resume", ctx.Err())
				}
			}
			got, _, err := b.Get(context.Background(), quotaPrincipal(t, s), key.Object)
			want := "A"
			if cancelWait {
				want = "A"
			}
			if err != nil || string(got) != want {
				t.Fatalf("atomic single publication: got %q want %q err %v", got, want, err)
			}
			h, err := v.Open(false)
			if err != nil {
				t.Fatal(err)
			}
			_, found, err := h.OperationStatus(request)
			h.Close()
			if err != nil || found == cancelWait {
				t.Fatal("incorrect receipt publication", found, err)
			}
			if cancelWait && calls.Load() != 1 || !cancelWait && calls.Load() < 2 {
				t.Fatal("incorrect attempt count", calls.Load())
			}
			if after := v.IOStats(); after.SyncOps != before.SyncOps {
				t.Fatal("publication forced Sync", before, after)
			}
		})
	}
}

// A physical checkpoint already in progress is not metadata admission for a
// later accepted shadow. READY will fence the import's own generation later.
func TestRangeSnapshotPublicationDoesNotAwaitUnrelatedCheckpoint(t *testing.T) {
	s, v, probe, b, _ := authorityFenceFixture(t)
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{31: 103}}
	if _, err := b.Put(context.Background(), quotaPrincipal(t, s), key.Object, []byte("A"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	cut := v.Header().Generation
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	probe.mu.Lock()
	probe.entered, probe.release = entered, release
	probe.mu.Unlock()
	checkpoint := make(chan error, 1)
	go func() { checkpoint <- v.CheckpointThrough(cut) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("explicit checkpoint did not reach actual Sync")
	}
	before := v.IOStats()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go rangeSnapshotPublicationProbe(ctx, s, v, key, volume.ID{}, func(h *volume.Handle) error {
		_, err := h.Append(key, []byte("B"), volume.Options{Accepted: true})
		return err
	}, done)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		cancel()
		unblock()
		<-checkpoint
		<-done
		t.Fatal("accepted publication awaited an unrelated physical checkpoint")
	}
	if v.IOStats().SyncOps != before.SyncOps {
		t.Fatal("accepted publication requested its own Sync")
	}
	if v.IsDurableThrough(v.Header().Generation) {
		t.Fatal("later accepted generation was falsely confirmed")
	}
	select {
	case err := <-checkpoint:
		t.Fatal("physical checkpoint escaped its gate", err)
	default:
	}
	unblock()
	select {
	case err := <-checkpoint:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	got, _, err := b.Get(context.Background(), quotaPrincipal(t, s), key.Object)
	if err != nil || string(got) != "AB" {
		t.Fatal(string(got), err)
	}
}

// A native prepublication certificate can be nested in a later failure. The
// operation boundary, not the nested cause, determines whether replay is safe.
func TestRangeSnapshotPublicationPreservesUncertainOutcome(t *testing.T) {
	s, v, _, b, _ := authorityFenceFixture(t)
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{31: 105}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request := volume.ID(client.NewRequestID())
	record := volume.RequestRecord{ID: request, Key: key, Result: volume.Result{Info: volume.Info{Compression: volume.Raw}}}
	var retry objectAdmissionRetry
	a, err := acquireObjectAdmission(ctx, b, principal{cowInternal: true}, key.Object, request, true, &retry)
	if err != nil {
		t.Fatal(err)
	}
	h, acquired, err := v.TryOpenBufferedGuarded(a.guard)
	if err != nil || !acquired {
		a.Close()
		t.Fatal(acquired, err)
	}
	barrier := holdNativeMetadata(t, s, v)
	certificate := h.RestoreRequestWithOptions(record, volume.Options{Accepted: true})
	barrier.Close()
	h.Close()
	a.Close()
	var busy *volume.AdmissionBusyError
	if !errors.As(certificate, &busy) || busy.Volume() != v {
		t.Fatal("missing actual native certificate", certificate)
	}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"raw-busy", volume.ErrBusy},
		{"recovery", errors.Join(volume.ErrRecovery, certificate)},
		{"published", &volume.PublicationError{Cause: certificate}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			err := s.publishObjectLocally(ctx, v, key, volume.ID{}, func(h *volume.Handle) error {
				calls++
				if tc.name == "published" {
					if _, e := h.Append(key, []byte("B"), volume.Options{Accepted: true}); e != nil {
						return e
					}
				}
				return tc.err
			})
			if err != tc.err || calls != 1 {
				t.Fatal("uncertain/raw failure was replayed", err, calls)
			}
			if tc.name == "published" {
				data, _, e := b.Get(ctx, quotaPrincipal(t, s), key.Object)
				if e != nil || string(data) != "B" {
					t.Fatal("non-idempotent mutation replayed", string(data), e)
				}
			}
		})
	}
}

func TestRangeSnapshotPublicationWaitsQuotaLedgerOffGuard(t *testing.T) {
	s, v, probe, b, _ := authorityFenceFixture(t)
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{31: 107}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	opened, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(resume) }) }
	defer unblock()
	var calls atomic.Int32
	done := make(chan error, 1)
	go rangeSnapshotPublicationProbe(ctx, s, v, key, volume.ID{}, func(h *volume.Handle) error {
		if calls.Add(1) == 1 {
			close(opened)
			select {
			case <-resume:
			case <-ctx.Done():
				return ctx.Err()
			}
			return &quotaLedgerWait{ledger: s.quotas.ledger}
		}
		return nil
	}, done)
	select {
	case <-opened:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	ledger := s.quotas.ledger
	ledger.mu.Lock()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(ledger.mu.Unlock) }
	defer release()
	before := probe.syncs.Load()
	unblock()
	waitRangeSnapshotPublicationMetadata(t, done)
	assertObjectStripeFree(t, key, true)
	// Native metadata is entirely available: waiting for native readiness here
	// would spin, reacquire admission, and starve the journal's object write.
	if calls.Load() != 1 {
		t.Fatal("quota wait retried without its ledger", calls.Load())
	}
	if probe.syncs.Load() != before {
		t.Fatal("quota wait requested a checkpoint")
	}
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if calls.Load() != 2 {
		t.Fatal("wrong quota attempt count", calls.Load())
	}
}
