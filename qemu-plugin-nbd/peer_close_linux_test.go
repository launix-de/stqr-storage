//go:build linux

// SPDX-License-Identifier: GPL-3.0-only
package nbd

import (
	"context"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestNBDPipelineUnixDisconnectAtSaturatedBudget(t *testing.T) {
	gate, release := testGate()
	defer release()
	s := &visibleBlockStore{testStore: newTestStore(), started: make(chan string, 8), gate: func([]byte) <-chan struct{} { return gate }}
	c := pipelineCatalog(t, s)
	listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "nbd.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			done <- err
			return
		}
		accepted <- conn
		done <- nbdSession(ctx, conn, c, Options{DefaultExport: "disk", MaxInFlightRequests: 1})
	}()
	conn, err := net.Dial("unix", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(conn, make([]byte, 18)); err != nil {
		t.Fatal(err)
	}
	if err := send(conn, uint32(3), nbdOptionMagic, uint32(1), uint32(0)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(conn, make([]byte, 10)); err != nil {
		t.Fatal(err)
	}
	p := &nbdPeer{t, conn, done}
	p.request(1, 0, 1, 0, 512, make([]byte, 512))
	<-s.started
	// Header only: the session now has a full request budget and cannot read
	// further payload or EOF. No backend gate is released to help it terminate.
	p.request(0, 0, 2, 0, 512, nil)
	// Verify that the server consumed the second header before closing the peer;
	// otherwise this could accidentally exercise its ordinary header-read path.
	serverConn := <-accepted
	raw, err := serverConn.(*net.UnixConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		queued := 0
		var queryErr error
		err = raw.Control(func(fd uintptr) { queued, queryErr = unix.IoctlGetInt(int(fd), unix.TIOCINQ) })
		if err != nil || queryErr != nil {
			t.Fatal(err, queryErr)
		}
		if queued == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("server did not consume header before waiting for budget")
		}
		time.Sleep(time.Millisecond)
	}
	conn.Close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("saturated budget hid Unix peer disconnect")
	}
	c.mu.Lock()
	owned := len(c.writers)
	c.mu.Unlock()
	if owned != 0 {
		t.Fatal("disconnect released session before export workers", owned)
	}
	c.writeMu.Lock()
	active := len(c.operations)
	c.writeMu.Unlock()
	if active != 0 {
		t.Fatal("disconnect retained operations", active)
	}
	s.fenceMu.Lock()
	fences := s.fences
	s.fenceMu.Unlock()
	if fences != 0 {
		t.Fatal("disconnect requested Sync", fences)
	}
}
