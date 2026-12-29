// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"math"

	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestMappedDownloadBackpressureReleasesVolume(t *testing.T) {
	s, reader, writer, ctx := subscriptionClients(t)
	id := client.ObjectID{210}
	if _, err := writer.Put(ctx, id, make([]byte, 4096), client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	b, err := s.Bucket(volume.ID(reader.BucketID()))
	if err != nil {
		t.Fatal(err)
	}
	ws, _, blocked := mappedSocket(t, s)
	blocked.armed.Store(true)
	downloadCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		sent, _, _, e := ws.directObjectDownload(downloadCtx, client.Message{}, userPrincipal(t, s), &objectMutation{bucket: b, object: volume.ObjectID(id)}, math.MaxUint64, nil, client.ID{})
		if !sent {
			e = errors.New("partial response lost sent status")
		}
		done <- e
	}()
	select {
	case <-blocked.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("download never reached blocked socket")
	}
	mutation := make(chan error, 1)
	started := time.Now()
	go func() {
		_, e := writer.Put(ctx, client.ObjectID{211}, []byte("unrelated"), client.PutOptions{Accepted: true})
		mutation <- e
	}()
	select {
	case e := <-mutation:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("unrelated write blocked behind socket output")
	}
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("cancelled partial frame reported success")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancel did not release download")
	}

	select {
	case <-ws.done:
	default:
		t.Fatal("partial frame failure left websocket open")
	}

	t.Logf("unrelated PUT completed while download remained blocked after %s", time.Since(started))
}

// A parked socket writer keeps the original read view, without holding the
// key stripe. A replacement must remain possible while the peer is stalled.
func TestMappedDownloadFullSocketPreservesSnapshot(t *testing.T) {
	s, reader, writer, ctx := subscriptionClients(t)
	id := client.ObjectID{212}
	data := bytes.Repeat([]byte("before"), 4096)
	if _, err := writer.Put(ctx, id, data, client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	b, err := s.Bucket(volume.ID(reader.BucketID()))
	if err != nil {
		t.Fatal(err)
	}
	ws, peer, blocked := mappedSocket(t, s)

	blocked.armed.Store(true)
	downloadCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	principal := userPrincipal(t, s)
	msg := client.Message{Kind: client.Request, Opcode: 0x100, ID: client.NewRequestID()}
	go func() {
		_, _, _, err := ws.directObjectDownload(downloadCtx, msg, principal, &objectMutation{bucket: b, object: volume.ObjectID(id)}, math.MaxUint64, nil, client.ID{})
		done <- err
	}()
	select {
	case <-blocked.entered:
	case err := <-done:
		t.Fatal("download ended before flush", err)
	case <-time.After(2 * time.Second):
		t.Fatal("writer waited for capacity before attempting output")
	}
	if used, _ := ws.memory.scope.Usage(); used < uint64(len(data)) {
		t.Fatal("pinned reply lost its memory reservation", used)
	}
	mutationCtx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	if _, err := writer.Put(mutationCtx, id, []byte("after"), client.PutOptions{Accepted: true}); err != nil {
		t.Fatal("blocked output retained the key", err)
	}
	close(blocked.release)
	peer.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, raw, err := peer.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if used, _ := ws.memory.scope.Usage(); used != 0 {
		t.Fatal("flushed reply retained memory", used)
	}
	reply, err := client.DecodeMessage(raw)
	if err != nil || reply.ID != msg.ID || !bytes.HasSuffix(reply.Body, data) {
		t.Fatal("queued snapshot changed", err)
	}
}
