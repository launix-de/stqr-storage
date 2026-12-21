// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestUsageAdmissionContentionUnwindsAndCancelsBeforePublication(t *testing.T) {
	s := startDaemonTestNode(t, t.TempDir()+"/usage.yaml", nil, false).node
	v := addReplicaDataVolume(t, s, "usage-wait", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, s, "usage-wait")
	actor := quotaPrincipal(t, s)
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{31: 51}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	payload := bytes.NewReader([]byte("new value"))
	request := volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}
	before := v.IOStats()
	b.usage.mu.Lock()
	locked := true
	defer func() {
		if locked {
			b.usage.mu.Unlock()
		}
	}()
	done := make(chan error, 1)
	go func() {
		_, err := b.PutReader(ctx, actor, key.Object, payload, 9, request)
		done <- err
	}()
	stack := make([]byte, 1<<20)
	deadline := time.Now().Add(3 * time.Second)
	for {
		n := runtime.Stack(stack, true)
		if strings.Contains(string(stack[:n]), "(*usageAdmissionWait).wait(") {
			break
		}
		select {
		case err := <-done:
			t.Fatal("contention escaped before its local wait", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("request never entered the accounting wait")
		}
		runtime.Gosched()
	}
	assertObjectStripeFree(t, key, true)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("accounting contention lost cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation waited for the held usage mutex")
	}
	if payload.Len() != 9 {
		t.Fatal("prepublication contention consumed caller payload")
	}
	b.usage.mu.Unlock()
	locked = false
	if _, _, err := b.Get(context.Background(), actor, key.Object); !errors.Is(err, volume.ErrNotFound) {
		t.Fatal("cancelled admission published an object", err)
	}
	if v.IOStats().SyncOps != before.SyncOps {
		t.Fatal("accounting contention started Sync")
	}
	if _, err := b.PutReader(context.Background(), actor, key.Object, payload, 9, request); err != nil {
		t.Fatal("fresh admission failed after usage mutex release", err)
	}
	got, _, err := b.Get(context.Background(), actor, key.Object)
	if err != nil || string(got) != "new value" {
		t.Fatal("fresh admission lost original bytes", string(got), err)
	}
}

func TestUsageAdmissionUnknownIsNotMutexContention(t *testing.T) {
	s := startDaemonTestNode(t, t.TempDir()+"/usage.yaml", nil, false).node
	addReplicaDataVolume(t, s, "usage-unknown", "hdd", 8<<20)
	b := createQuotaBucket(t, s, "usage-unknown", "logical", 0, 16)
	b.usage.mu.Lock()
	b.usage.invalidate()
	b.usage.activeAdmissions++
	b.usage.mu.Unlock()
	defer func() { b.usage.mu.Lock(); b.usage.activeAdmissions--; b.usage.mu.Unlock() }()
	_, err := b.Put(context.Background(), quotaPrincipal(t, s), volume.ObjectID{31: 9}, []byte("not admitted"), volume.Options{Accepted: true})
	var wait *usageAdmissionWait
	if statusOf(err) != 503 || errors.As(err, &wait) {
		t.Fatal("unknown usage was retried as a RAM mutex collision", err)
	}
}
