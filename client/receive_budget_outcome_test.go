// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestReceiveBudgetFailurePreservesPublishedMutationIdentity(t *testing.T) {
	peer, host := newWirePeer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, host.URL, "user", "credential", peer.bucket, "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	before, limit := receiveMemory.Usage()
	held, err := receiveMemory.Reserve(ctx, nil, limit-before)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	id := NewRequestID()
	_, err = c.Append(ctx, ObjectID{83}, []byte("once"), AppendOptions{RequestID: id})
	var unknown *UnknownOutcomeError
	if !errors.As(err, &unknown) || unknown.RequestID != id || !errors.Is(err, ErrWouldBlock) {
		t.Fatalf("published APPEND lost its uncertain outcome and request identity: %v", err)
	}
	peer.mu.Lock()
	defer peer.mu.Unlock()
	if peer.seen[id] != 1 || string(peer.data[ObjectID{83}]) != "once" {
		t.Fatalf("APPEND was not applied exactly once: requests=%d payload=%q", peer.seen[id], peer.data[ObjectID{83}])
	}
}
