// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
)

type socketOutputPort interface {
	tryWrite([]byte) (int, error)
}

// Try the send once while the view is valid. Own any unsent suffix until
// the sole WebSocket writer can flush it after releasing the storage guards.
type socketOutputConn struct {
	net.Conn
	mu       sync.Mutex
	port     socketOutputPort
	borrowed bool
	pending  []byte
}

const socketOutputPendingLimit = 2*inlineObjectDownload + (64 << 10)

func (c *socketOutputConn) beginBorrow(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if c.port == nil {
		return false, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.borrowed || len(c.pending) != 0 {
		return false, errors.New("overlapping borrowed socket output")
	}
	c.borrowed = true
	return true, nil
}

func (c *socketOutputConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.borrowed {
		return c.Conn.Write(p)
	}
	n := 0
	if len(c.pending) == 0 {
		var err error
		n, err = c.port.tryWrite(p)
		if n < 0 || n > len(p) {
			return 0, io.ErrShortWrite
		}
		if err != nil {
			return n, err
		}
	}
	if n < len(p) {
		if len(p)-n > socketOutputPendingLimit-len(c.pending) {
			return n, errors.New("borrowed socket suffix exceeded reply budget")
		}
		c.pending = append(c.pending, p[n:]...)
	}
	return len(p), nil
}

// Called only after every volume/read-view guard has unwound. Hold the output
// mutex while flushing so concurrent Ping/Close frames cannot overtake a suffix.
func (c *socketOutputConn) finishBorrow(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.borrowed = false
	pending := c.pending
	c.pending = nil
	if len(pending) == 0 {
		return nil
	}
	stop := context.AfterFunc(ctx, func() { _ = c.Conn.Close() })
	defer stop()
	if err := ctx.Err(); err != nil {
		return err
	}
	for len(pending) != 0 {
		n, err := c.Conn.Write(pending)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(pending) {
			return io.ErrShortWrite
		}
		pending = pending[n:]
	}
	return nil
}

type socketOutputResponseWriter struct{ http.ResponseWriter }

func (w socketOutputResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("HTTP connection cannot be hijacked")
	}
	conn, rw, err := h.Hijack()
	if err != nil {
		return nil, nil, err
	}
	return &socketOutputConn{Conn: conn, port: newSocketOutputPort(conn)}, rw, nil
}

func (ws *wsSession) socketOutput() *socketOutputConn {
	if ws.conn == nil {
		return nil
	}
	output, _ := ws.conn.UnderlyingConn().(*socketOutputConn)
	return output
}
