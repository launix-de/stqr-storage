// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"sync"
	"testing"

	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

func httpMemoryFixture(t *testing.T, poolLimit, requestLimit uint64) (context.Context, *httpRequestMemory) {
	t.Helper()
	pool := memorybudget.New(poolLimit)
	scope := pool.NewScope(requestLimit)
	base, ok := pool.TryReserve(scope, 512)
	if !ok {
		t.Fatal("fixture baseline")
	}
	m := &httpRequestMemory{pool: pool, scope: scope, base: base}
	t.Cleanup(m.Close)
	return context.WithValue(context.Background(), httpMemoryKey{}, m), m
}

func TestHTTPMemoryAccumulatesReturnedMetadataAndScratch(t *testing.T) {
	ctx, m := httpMemoryFixture(t, 16<<20, 8<<20)
	release, err := reserveHTTPMetadata(ctx, 5<<20)
	if err != nil {
		t.Fatal(err)
	}
	// Each individual allocation fits; their sum exceeds the same request cap.
	if scratch, ok := m.scratch(4 << 20); ok {
		scratch.Release()
		t.Fatal("scratch escaped cumulative HTTP limit")
	}
	if done, err := reserveHTTPMetadata(ctx, 4<<20); err == nil {
		done()
		t.Fatal("returned metadata escaped cumulative HTTP limit")
	}
	release()
	release()
	scratch, ok := m.scratch(4 << 20)
	if !ok {
		t.Fatal("released metadata remained charged")
	}
	scratch.Release()
	m.Close()
	if used, _ := m.pool.Usage(); used != 0 {
		t.Fatal("request memory leak", used)
	}
}

func TestHTTPMemoryCompletionAndReleaseAreConcurrentAndIdempotent(t *testing.T) {
	ctx, m := httpMemoryFixture(t, 16<<20, 8<<20)
	var workers sync.WaitGroup
	ready := make(chan struct{}, 8)
	releaseTogether := make(chan struct{})
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			first, err := reserveHTTPMetadata(ctx, 128)
			if err != nil {
				t.Error(err)
				ready <- struct{}{}
				return
			}
			ready <- struct{}{}
			<-releaseTogether
			first()
			for j := 0; j < 100; j++ {
				if release, err := reserveHTTPMetadata(ctx, 128); err == nil {
					release()
					release()
				}
			}
		}()
	}
	for i := 0; i < 8; i++ {
		<-ready
	}
	close(releaseTogether)
	m.Close()
	workers.Wait()
	m.Close()
	if used, _ := m.pool.Usage(); used != 0 {
		t.Fatal("completion raced retained credit", used)
	}
	if _, err := reserveHTTPMetadata(ctx, 1); statusOf(err) != 503 {
		t.Fatal("closed request accepted memory", err)
	}
}

func TestHTTPMemoryNestedConsumerSharesOuterLifetime(t *testing.T) {
	ctx, m := httpMemoryFixture(t, 16<<20, 8<<20)
	nested, cleanup, err := (&Server{}).withHTTPMemory(ctx)
	if err != nil || nested != ctx {
		t.Fatal("nested request created a second scope", err)
	}
	release, err := reserveHTTPMetadata(nested, 2048)
	if err != nil {
		t.Fatal(err)
	}
	cleanup()
	if used, _ := m.pool.Usage(); used < 2048+512 {
		t.Fatal("nested cleanup freed outer consumer", used)
	}
	m.Close()
	release()
	if used, _ := m.pool.Usage(); used != 0 {
		t.Fatal("outer cleanup failed", used)
	}
}

func TestHTTPMemoryCanceledAndMalformedRequestsDoNotAllocate(t *testing.T) {
	ctx, m := httpMemoryFixture(t, 16<<20, 8<<20)
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	before, _ := m.pool.Usage()
	if release, err := reserveHTTPMetadata(ctx, 1024); err == nil {
		release()
		t.Fatal("canceled metadata allocation")
	}
	if used, _ := m.pool.Usage(); used != before {
		t.Fatal("canceled allocation leaked", before, used)
	}
	if _, err := reserveHTTPMetadata(context.Background(), 1); statusOf(err) != 503 {
		t.Fatal("missing scope admitted untracked allocation", err)
	}
}

func TestHTTPMemoryAdoptsPrechargedAllocationWithoutDoubleReservation(t *testing.T) {
	ctx, m := httpMemoryFixture(t, 4096, 4096)
	credit, ok := m.scratch(3000)
	if !ok {
		t.Fatal("fixture reservation")
	}
	before, _ := m.pool.Usage()
	if err := (&Server{}).retainOperationCredit(ctx, credit); err != nil {
		t.Fatal(err)
	}
	if used, _ := m.pool.Usage(); used != before {
		t.Fatal("adoption changed live charge", used, before)
	}
	m.Close()
	if used, _ := m.pool.Usage(); used != 0 {
		t.Fatal("adopted credit leaked", used)
	}
	credit.Release()
}

func TestHTTPMemoryRejectedAdoptionReleasesOwnedCredit(t *testing.T) {
	for _, closed := range []bool{false, true} {
		ctx, m := httpMemoryFixture(t, 4096, 4096)
		credit, ok := m.scratch(1024)
		if !ok {
			t.Fatal("fixture reservation")
		}
		if closed {
			m.Close()
		} else {
			var cancel context.CancelFunc
			ctx, cancel = context.WithCancel(ctx)
			cancel()
		}
		if err := (&Server{}).retainOperationCredit(ctx, credit); err == nil {
			t.Fatal("adopted into finished owner")
		}
		m.Close()
		if used, _ := m.pool.Usage(); used != 0 {
			t.Fatal("failed adoption leaked", used)
		}
	}
}
