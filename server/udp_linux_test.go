// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package server

import (
	"bytes"
	"runtime"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

func TestUDPGet(t *testing.T) {
	t.Setenv("STQR_UDP_GET", "1")
	s, reader, writer, ctx := subscriptionClients(t)
	count := func() (ready int, sent, completed, copied uint64) {
		s.wsMu.Lock()
		defer s.wsMu.Unlock()
		for ws := range s.sockets {
			if ws.udp.Ready() {
				ready++
				a, b, c := ws.udp.Stats()
				sent += a
				completed += b
				copied += c
			}
		}
		return
	}
	deadline := time.Now().Add(time.Second)
	for {
		ready, _, _, _ := count()
		if ready >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("UDP negotiation", ready)
		}
		runtime.Gosched()
	}
	id := client.ObjectID{17}
	data := make([]byte, 1<<20)
	for i := range data {
		data[i] = byte(i >> 5)
	}
	if _, err := writer.Put(ctx, id, data, client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if err := writer.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got, _, err := reader.Get(ctx, id); err != nil || !bytes.Equal(got, data) {
		t.Fatal(len(got), err)
	}
	replacement := bytes.Repeat([]byte{22}, len(data))
	if _, err := writer.CAS(ctx, id, 0, data, replacement, client.CASOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := writer.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got, _, err := reader.GetRange(ctx, id, 73, 1<<19); err != nil || !bytes.Equal(got, replacement[73:73+(1<<19)]) {
		t.Fatal(len(got), err)
	}
	_, sent, done, copied := count()
	if sent == 0 {
		t.Fatal("no UDP sends")
	}
	t.Log("send, completed, copied", sent, done, copied)
}
