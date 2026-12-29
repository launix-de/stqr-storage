// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package server

import (
	"context"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/launix-de/stqr-storage/internal/tcpbuffer"
)

func TestSocketOutputTCPBuffers(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	client, err := tcpbuffer.DialContext(context.Background(), "tcp4", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	tcpbuffer.Configure(server)
	for _, conn := range []net.Conn{client, server} {
		raw, err := conn.(*net.TCPConn).SyscallConn()
		if err != nil {
			t.Fatal(err)
		}
		for _, opt := range []int{syscall.SO_RCVBUF, syscall.SO_SNDBUF} {
			var n int
			var getErr error
			if err := raw.Control(func(fd uintptr) { n, getErr = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, opt) }); err != nil {
				t.Fatal(err)
			}
			if getErr != nil {
				t.Fatal(getErr)
			}
			t.Logf("%s option %d = %d bytes", conn.LocalAddr(), opt, n)
			if n < 2*tcpbuffer.Size {
				name := "rmem_max"
				if opt == syscall.SO_SNDBUF {
					name = "wmem_max"
				}
				value, err := os.ReadFile("/proc/sys/net/core/" + name)
				if err != nil {
					t.Fatal(err)
				}
				limit, err := strconv.Atoi(strings.TrimSpace(string(value)))
				if err != nil {
					t.Fatal(err)
				}
				if n < 2*min(limit, tcpbuffer.Size) {
					t.Fatalf("option %d got %d bytes with kernel limit %d", opt, n, limit)
				}
				t.Logf("kernel limits %s to %d", name, limit)
			}
		}
	}
}
