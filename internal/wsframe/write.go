// SPDX-License-Identifier: GPL-3.0-only
package wsframe

import (
	"crypto/rand"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"time"
)

// Conn shares the socket with Gorilla's HTTP upgrade and control writes.
// Only the transport's single data writer calls Binary. Control frames may
// run between fragments, never inside one. Close still interrupts a write.
type Conn struct {
	net.Conn
	mu     sync.Mutex
	closed bool
}

func (c *Conn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, net.ErrClosed
	}
	n, err := c.Conn.Write(p)
	// Gorilla sends each control frame in one write. A close frame (FIN
	// plus opcode 8) or failed write terminates the data stream.
	if err != nil || n != len(p) || len(p) > 0 && p[0] == 0x88 {
		c.closed = true
	}
	return n, err
}

const block = 64 << 10

var buffers = sync.Pool{New: func() any { return new([14 + block]byte) }}

// Binary emits one uncompressed message. The caller retains the input until
// return. Never retry part of a failed frame on the same connection.
func (c *Conn) Binary(header, body, payload []byte) error {
	remaining := len(header) + len(body) + len(payload)
	parts := [...][]byte{header, body, payload}
	buf := buffers.Get().(*[14 + block]byte)
	defer buffers.Put(buf)
	deadline := time.Now().Add(10 * time.Second)
	opcode := byte(2)
	part := 0
	for remaining > 0 {
		n := min(remaining, block)
		remaining -= n
		pos := 8
		switch {
		case n >= 65536:
			pos = 0
			buf[1] = 0xff
			binary.BigEndian.PutUint64(buf[2:], uint64(n))
		case n > 125:
			pos = 6
			buf[7] = 0xfe
			binary.BigEndian.PutUint16(buf[8:], uint16(n))
		default:
			buf[9] = 0x80 | byte(n)
		}
		buf[pos] = opcode
		if remaining == 0 {
			buf[pos] |= 0x80
		}
		opcode = 0
		rand.Read(buf[10:14])
		key := binary.LittleEndian.Uint32(buf[10:14])
		for dst := buf[14 : 14+n]; len(dst) > 0; {
			src := parts[part]
			m := min(len(dst), len(src))
			key = maskCopy(dst, src[:m], key)
			dst = dst[m:]
			parts[part] = src[m:]
			if m == len(src) {
				part++
			}
		}
		if err := c.writeFrame(buf[pos:14+n], deadline); err != nil {
			return err
		}
	}
	return nil
}

func (c *Conn) writeFrame(p []byte, deadline time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return net.ErrClosed
	}
	if err := c.Conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	n, err := c.Conn.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	if err != nil {
		c.closed = true
	}
	return err
}
