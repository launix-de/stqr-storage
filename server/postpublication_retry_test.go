// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

//go:noinline
func appendPublicationProbe(ctx context.Context, b *Bucket, p principal, id volume.ObjectID, done chan<- error) {
	_, err := b.mutateUnmetered(ctx, p, id, 0x0104, 0, 1, bytes.NewReader([]byte("B")), nil, volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())})
	done <- err
}

// A metadata collision after publication must not replay even an accepted
// operation whose wire identity does not retain a historical native receipt.
func TestAcceptedAppendGenerationReadNeverReplaysPublishedMutation(t *testing.T) {
	s, v, _, b, _ := authorityFenceFixture(t)
	p := quotaPrincipal(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	id := volume.ObjectID{31: 91}
	if _, err := b.Put(ctx, p, id, []byte("A"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	// Run the normal SHARE admission before taking the test barrier. The
	// outer Append wrapper now takes this same mutex before publication.
	key := volume.Key{Bucket: b.ID(), Object: id}
	if err := s.objectSubscriptions.recallShares(ctx, key, true, true); err != nil {
		t.Fatal(err)
	}
	defer s.objectSubscriptions.endMutation(key)
	s.objectSubscriptions.mu.Lock()
	locked := true
	defer func() {
		if locked {
			s.objectSubscriptions.mu.Unlock()
		}
	}()
	done := make(chan error, 1)
	go appendPublicationProbe(ctx, b, p, id, done)
	stack := make([]byte, 1<<20)
	deadline := time.Now().Add(3 * time.Second)
	for {
		n := runtime.Stack(stack, true)
		found := false
		for _, frame := range strings.Split(string(stack[:n]), "\n\n") {
			if strings.Contains(frame, "appendPublicationProbe") && strings.Contains(frame, "(*objectSubscriptionRegistry).watched") {
				found = true
				break
			}
		}
		if found {
			break
		}
		select {
		case err := <-done:
			t.Fatal("append escaped publication barrier", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("append never reached post-publication barrier")
		}
		runtime.Gosched()
	}
	barrier := holdNativeMetadata(t, s, v)
	defer barrier.Close()
	s.objectSubscriptions.mu.Unlock()
	locked = false
	select {
	case err := <-done:
		if err != nil {
			t.Fatal("published append failed at generation receipt", err)
		}
	case <-time.After(2 * time.Second):
		barrier.Close()
		cancel()
		<-done
		t.Fatal("published append waited for unrelated metadata and could be replayed")
	}
	barrier.Close()
	got, _, err := b.Get(context.Background(), p, id)
	if err != nil || string(got) != "AB" {
		t.Fatalf("one append: got %q, err %v", got, err)
	}
}
