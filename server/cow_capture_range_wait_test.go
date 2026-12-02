// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"io"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

//go:noinline
func cowCaptureWaitProbe(s *Server, ctx context.Context, bucket volume.ID, object volume.ObjectID, done chan<- error) {
	snapshot, err := s.cowCaptureLocal(ctx, bucket, object, false)
	if snapshot != nil {
		defer snapshot.close()
		if err == nil {
			data, e := io.ReadAll(io.NewSectionReader(snapshot.Data, 0, int64(snapshot.Info.Length)))
			err = e
			if e == nil && string(data) != "visible" {
				err = errors.New("wrong snapshot bytes")
			}
		}
	}
	done <- err
}

func TestCOWCaptureWaitsOutsideAdmissionForLocalRangeContention(t *testing.T) {
	for _, cancelWait := range []bool{false, true} {
		t.Run(map[bool]string{false: "resume", true: "cancel"}[cancelWait], func(t *testing.T) {
			s := testServer(t)
			addTestVolume(t, s, "capture-data", "hdd", 8<<20)
			b, _ := createProtocolBucket(t, s, "capture-range-wait")
			object := volume.ObjectID{17}
			if _, err := b.Put(context.Background(), quotaPrincipal(t, s), object, []byte("visible"), volume.Options{RequestID: volume.ID{31}}); err != nil {
				t.Fatal(err)
			}
			r := &rangeManager{server: s}
			s.mu.Lock()
			s.scopes = r
			s.mu.Unlock()
			defer func() { s.mu.Lock(); s.scopes = nil; s.mu.Unlock() }()
			r.mu.Lock()
			locked := true
			defer func() {
				if locked {
					r.mu.Unlock()
				}
			}()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go cowCaptureWaitProbe(s, ctx, b.ID(), object, done)
			stack := make([]byte, 128<<10)
			deadline := time.Now().Add(3 * time.Second)
			for {
				n := runtime.Stack(stack, true)
				if n == len(stack) {
					stack = make([]byte, len(stack)*2)
					continue
				}
				found := false
				for _, frame := range strings.Split(string(stack[:n]), "\n\n") {
					if strings.Contains(frame, "cowCaptureWaitProbe") && strings.Contains(frame, "(*rangeSnapshotWait).wait") {
						found = true
						break
					}
				}
				if found {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("capture never reached retryable range wait")
				}
				runtime.Gosched()
			}
			// The range manager is STILL held, but the object stripe is already free.
			var mask stripelock.Set
			mask.Add(stripelock.Object(b.ID(), object), true)
			guard := stripelock.Acquire(stripelock.Set{})
			if !guard.TryExtend(mask) {
				guard.Close()
				t.Fatal("range wait retained object admission")
			}
			guard.Close()
			if cancelWait {
				cancel()
			} else {
				r.mu.Unlock()
				locked = false
			}
			select {
			case err := <-done:
				if cancelWait && !errors.Is(err, context.Canceled) {
					t.Fatal("uncancellable range wait", err)
				}
				if !cancelWait && err != nil {
					t.Fatal("failed local contention instead of retrying", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("capture made no progress")
			}
		})
	}
}
