// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package server

import (
	"context"
	"crypto/tls"
	"net"
	"testing"
	"time"
)

func TestSocketOutputNonblockingTCP(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	remote, err := net.Dial("tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	local, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	if newSocketOutputPort(tls.Server(local, &tls.Config{})) != nil {
		t.Fatal("TLS bypassed")
	}
	if newSocketOutputPort(struct{ net.Conn }{local}) != nil {
		t.Fatal("opaque wrapper bypassed")
	}
	p := newSocketOutputPort(local)
	if p == nil {
		t.Fatal("TCP nonblocking send unavailable")
	}
	// Force a capped send buffer and fill it without allowing the receiver to
	// drain. Nonblocking sends must stop without borrowing a storage lock.
	if err := local.(*net.TCPConn).SetWriteBuffer(4096); err != nil {
		t.Fatal(err)
	}
	if err := remote.(*net.TCPConn).SetReadBuffer(4096); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 1<<20)
	deadline := time.Now().Add(time.Second)
	for {
		n, err := p.tryWrite(data)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("socket did not apply backpressure")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	c := &socketOutputConn{Conn: local, port: p}
	if ok, err := c.beginBorrow(ctx); !ok || err != nil {
		t.Fatal("full socket prevented direct attempt", err)
	}
	if n, err := c.Write(data); n != len(data) || err != nil || len(c.pending) == 0 {
		t.Fatal("missing buffered suffix", n, err, len(c.pending))
	}
	cancel()
	if err := c.finishBorrow(ctx); err != context.Canceled || c.pending != nil || c.borrowed {
		t.Fatal("cancelled flush retained data", err)
	}
}
