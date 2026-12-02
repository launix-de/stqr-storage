// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"sync"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestBucketConcurrentInitialPlacementDoesNotFailObjectWrites(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "initial-create-burst", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, s, "initial-create-burst")
	if len(b.Describe().LocalVolumes) != 0 {
		t.Fatal("fixture already pinned")
	}
	p := quotaPrincipal(t, s)
	const count = 32
	start := make(chan struct{})
	failures := make(chan error, count)
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			id := volume.ObjectID{byte(i)} // Same low-word stripe, distinct stable objects.
			_, err := b.Put(context.Background(), p, id, bytes.Repeat([]byte{byte(i)}, 128), volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: true})
			failures <- err
		}(i)
	}
	close(start)
	wg.Wait()
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatal("concurrent first-write metadata preparation failed", err)
		}
	}
	if len(b.Describe().LocalVolumes) != 1 {
		t.Fatal("first placement not published")
	}
	for i := 0; i < count; i++ {
		raw, _, err := b.Get(context.Background(), p, volume.ObjectID{byte(i)})
		if err != nil || !bytes.Equal(raw, bytes.Repeat([]byte{byte(i)}, 128)) {
			t.Fatal("wrong concurrent create result", i, err)
		}
	}
}
