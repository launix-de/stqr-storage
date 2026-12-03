// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

// Synthetic sessions still carry the real account identity and negotiated
// capabilities; they bypass only the HTTP handshake, never object admission.
func referenceTestSession(s *Server, b *Bucket, p principal) *wsSession {
	ws := connectionTestSession(s)
	ws.authorization = &connectionAuthorization{bucket: b, bucketID: b.ID(), accountID: p.User.ID, permissions: BucketAllPermissions}
	ws.authorization.objectReferences.Store(true)
	ws.durabilityCap.Store(true)
	ws.acceptedReferencesCap.Store(true)
	ws.connectionFenceCap.Store(true)
	return ws
}

func holdReferenceRoot(b *Bucket, write bool) *stripelock.Guard {
	var mask stripelock.Set
	mask.Add(stripelock.Object(b.ID(), volume.ObjectID(client.ObjectReferenceRootID())), write)
	return stripelock.Acquire(mask)
}

func waitReferenceAdmission(t testing.TB) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	stack := make([]byte, 1<<20)
	for {
		n := runtime.Stack(stack, true)
		for _, trace := range strings.Split(string(stack[:n]), "\n\n") {
			if strings.Contains(trace, "executeObjectReference") && strings.Contains(trace, "acquireObjectAdmission") && strings.Contains(trace, "stripelock.Acquire") {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("reference did not reach actual shared-stripe admission")
		}
		runtime.Gosched()
	}
}

func waitReferenceContextCanceled(t testing.TB, ws *wsSession, id client.ID) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		ws.objectMu.Lock()
		r, present := ws.objectContexts[id]
		canceled := present && r.ctx.Err() != nil
		ws.objectMu.Unlock()
		if canceled {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("CANCEL did not reach registered request context")
		}
		runtime.Gosched()
	}
}

// A real transaction callback pauses publication while the ordinary root
// writer owns its complete mask. The observer remains the actual quota hook.
func pauseReferencePublication(t testing.TB, s *Server, v *volume.Volume) (<-chan struct{}, func()) {
	t.Helper()
	entered, proceed := make(chan struct{}), make(chan struct{})
	var once, release sync.Once
	actual := s.quotaAdmission(v, client.ID(v.Identity().VolumeID))
	if err := v.SetAdmission(func(change volume.StorageChange) (uint64, error) {
		n, e := actual(change)
		if e == nil {
			once.Do(func() { close(entered); <-proceed })
		}
		return n, e
	}, func(snapshot volume.StorageSnapshot) { s.publishQuotaUsageSnapshot(v.Identity().VolumeID, snapshot) }); err != nil {
		t.Fatal(err)
	}
	done := func() { release.Do(func() { close(proceed) }) }
	t.Cleanup(done)
	return entered, done
}
