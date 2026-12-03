// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

//go:noinline
func rangeAdmissionRequestProbe(ctx context.Context, b *Bucket, p principal, object volume.ObjectID, operation string, input *bytes.Reader, options volume.Options, done chan<- error) {
	var err error
	switch operation {
	case "put":
		_, err = b.PutReader(ctx, p, object, input, 9, options)
	case "stat":
		_, err = b.Stat(ctx, p, object)
	default:
		var data []byte
		data, _, err = b.Get(ctx, p, object)
		if err == nil && string(data) != "old value" {
			err = errors.New("range retry returned incorrect bytes")
		}
	}
	done <- err
}

func waitRangeAdmissionProbe(t *testing.T, done <-chan error) {
	t.Helper()
	stack := make([]byte, 256<<10)
	deadline := time.Now().Add(5 * time.Second)
	for {
		n := runtime.Stack(stack, true)
		if n == len(stack) {
			stack = make([]byte, len(stack)*2)
			continue
		}
		for _, frame := range strings.Split(string(stack[:n]), "\n\n") {
			if strings.Contains(frame, "rangeAdmissionRequestProbe") && strings.Contains(frame, "(*rangeSnapshotWait).wait") {
				return
			}
		}
		select {
		case err := <-done:
			t.Fatal("range contention escaped its retry boundary", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("request never reached off-admission range wait")
		}
		runtime.Gosched()
	}
}

func TestRangeAdmissionUnwindsManagerAndLeaseWaits(t *testing.T) {
	for _, mode := range []struct {
		name, operation string
		lease, warming  bool
	}{
		{name: "get-manager", operation: "get"},
		{name: "stat-manager", operation: "stat"},
		{name: "put-manager", operation: "put"},
		{name: "put-lease", operation: "put", lease: true},
		{name: "get-warmup-lease", operation: "get", lease: true, warming: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			n := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false)
			s := n.node
			v := addReplicaDataVolume(t, s, "range-admission", "hdd", 8<<20)
			b, _ := createProtocolBucket(t, s, "range-admission")
			p := quotaPrincipal(t, s)
			key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{31: 77}}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			seedOptions := volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}
			retryReplicaMutation(t, ctx, func() (volume.Result, error) {
				info, err := b.Put(ctx, p, key.Object, []byte("old value"), seedOptions)
				return volume.Result{Info: info}, err
			})
			// Finish preexisting control-header work before the no-Sync oracle.
			for {
				s.opMu.Lock()
				idle := s.authority.batch == nil && !s.authority.dirty.Load()
				s.opMu.Unlock()
				if idle {
					break
				}
				if ctx.Err() != nil {
					t.Fatal("control authority did not become idle")
				}
				runtime.Gosched()
			}
			r := s.scopes
			var unlock func()
			if mode.lease {
				patch, known := s.routingPatch(b.ID(), key.Object)
				if !known {
					t.Fatal("missing committed source placement")
				}
				plan := rangePlan{Source: r.node, Target: client.ID{15: 99}, Before: patch, Moving: patch.Entries[0]}
				var id [32]byte
				id[31] = 77
				txn := &rangeTxn{plan: plan}
				txn.lease.Lock()
				r.mu.Lock()
				r.txns[id] = txn
				r.updateActiveTxnLocked(id)
				r.mu.Unlock()
				unlock = func() {
					txn.lease.Unlock()
					r.mu.Lock()
					delete(r.txns, id)
					r.updateActiveTxnLocked(id)
					r.mu.Unlock()
				}
			} else {
				r.mu.Lock()
				unlock = r.mu.Unlock
			}
			locked := true
			defer func() {
				if locked {
					unlock()
				}
			}()
			if mode.warming {
				s.storageWarming.Store(true)
				defer s.storageWarming.Store(false)
			}
			input := bytes.NewReader([]byte("new value"))
			options := volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}
			before := v.IOStats()
			requestCtx, stopRequest := context.WithCancel(context.Background())
			defer stopRequest()
			done := make(chan error, 1)
			go rangeAdmissionRequestProbe(requestCtx, b, p, key.Object, mode.operation, input, options, done)
			waitRangeAdmissionProbe(t, done)
			// The manager/lease is STILL held, and the complete request has
			// already released the colliding object stripe for control progress.
			assertObjectStripeFree(t, key, true)
			stopRequest()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatal("range wait lost cancellation", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("cancellation waited for the held range lock")
			}
			if input.Len() != 9 {
				t.Fatal("prepublication range wait consumed caller input")
			}
			unlock()
			locked = false
			if mode.warming {
				s.storageWarming.Store(false)
			}
			data, _, err := b.Get(context.Background(), p, key.Object)
			if err != nil || string(data) != "old value" {
				t.Fatal("cancelled admission changed published object", string(data), err)
			}
			if v.IOStats().SyncOps != before.SyncOps {
				t.Fatal("range contention started a data Sync")
			}
			if mode.operation == "put" {
				if _, err = b.PutReader(context.Background(), p, key.Object, input, 9, options); err != nil {
					t.Fatal("fresh admission failed after range unlock", err)
				}
				data, _, err = b.Get(context.Background(), p, key.Object)
				if err != nil || string(data) != "new value" {
					t.Fatal("fresh request lost original bytes", string(data), err)
				}
			} else {
				go rangeAdmissionRequestProbe(context.Background(), b, p, key.Object, mode.operation, input, options, done)
				if err = <-done; err != nil {
					t.Fatal("fresh read admission failed", err)
				}
			}
		})
	}
}

func TestRangeAdmissionContendedObservationsAreUnknown(t *testing.T) {
	r := &rangeManager{server: &Server{boot: client.ID{1}}}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, query := range []func() (bool, error){
		func() (bool, error) { return r.tryIncoming(volume.ID{2}, volume.ObjectID{}) },
		func() (bool, error) { return r.tryCodecFence(volume.ID{2}, volume.ObjectID{}) },
		func() (bool, error) {
			return r.tryRAMAvailable(volume.ID{2}, volume.ObjectID{}, client.RangeEntry{Runtime: client.ID{3}})
		},
	} {
		value, err := query()
		var wait *rangeSnapshotWait
		if value || !errors.As(err, &wait) || wait.manager != r {
			t.Fatal("contended authority became a concrete absence/availability", value, err)
		}
	}
}

func TestRangeAdmissionPublishedDeleteRetainsTombstoneOnContention(t *testing.T) {
	s := testServer(t)
	v := addReplicaDataVolume(t, s, "range-delete", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, s, "range-delete")
	p := quotaPrincipal(t, s)
	p.connection = &connectionAuthorization{bucket: b, bucketID: b.ID(), accountID: p.User.ID, permissions: BucketAllPermissions}
	p.connection.objectReferences.Store(true)
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{31: 53}}
	if _, err := b.Put(context.Background(), p, key.Object, []byte("old"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	r := &rangeManager{server: s}
	s.scopes = r
	defer func() { s.scopes = nil }()
	// Start manager contention only once native DELETE publication is admitted,
	// after the earlier range checks succeeded. Retain the real quota callbacks.
	var once sync.Once
	locked := make(chan struct{})
	actual := s.quotaAdmission(v, client.ID(v.Identity().VolumeID))
	if err := v.SetAdmission(func(change volume.StorageChange) (uint64, error) {
		n, err := actual(change)
		if err == nil {
			once.Do(func() { r.mu.Lock(); close(locked) })
		}
		return n, err
	}, func(snapshot volume.StorageSnapshot) { s.publishQuotaUsageSnapshot(v.Identity().VolumeID, snapshot) }); err != nil {
		t.Fatal(err)
	}
	before := v.IOStats()
	done := make(chan error, 1)
	go func() {
		done <- b.Delete(context.Background(), p, key.Object, volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())})
	}()
	select {
	case <-locked:
	case err := <-done:
		t.Fatal("DELETE never reached actual native publication", err)
	case <-time.After(5 * time.Second):
		t.Fatal("DELETE never reached native admission")
	}
	defer r.mu.Unlock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal("published DELETE escaped as a retry", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("published DELETE blocked behind optional range housekeeping")
	}
	assertObjectStripeFree(t, key, true)
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	info, err := h.RecordInfo(key)
	h.Close()
	if err != nil || !info.Deleted {
		t.Fatal("unknown movement discarded required tombstone", info, err)
	}
	if v.IOStats().SyncOps != before.SyncOps {
		t.Fatal("optional DELETE housekeeping started Sync")
	}
}
