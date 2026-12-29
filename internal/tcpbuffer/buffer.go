// SPDX-License-Identifier: GPL-3.0-only
// Package tcpbuffer configures STQR TCP queues independently of WebSocket framing.
package tcpbuffer

import (
	"context"
	"net"
)

const Size = 4 << 20

// Configure requests room for a typical large object in both directions.
// OS limits may clamp these hints. Keep the stream usable on such hosts.
func Configure(conn net.Conn) {
	if wrapped, ok := conn.(interface{ NetConn() net.Conn }); ok {
		conn = wrapped.NetConn()
	}
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetReadBuffer(Size)
		_ = tcp.SetWriteBuffer(Size)
	}
}

func DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
	if err == nil {
		Configure(conn)
	}
	return conn, err
}
