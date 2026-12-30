// SPDX-License-Identifier: GPL-3.0-only
package wsframe

import (
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestBinaryFrames(t *testing.T) {
	sizes := []int{20, 125, 126, 65535, 65536, 65537, 2*block + 3, 4 << 20}
	done := make(chan error, 1)
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			done <- err
			return
		}
		defer peer.Close()
		peer.SetReadDeadline(time.Now().Add(10 * time.Second))
		for _, n := range sizes {
			kind, p, err := peer.ReadMessage()
			if err != nil {
				done <- err
				return
			}
			if kind != websocket.BinaryMessage || len(p) != n {
				done <- errors.New("bad message boundary")
				return
			}
			for i, x := range p {
				if x != byte(i) {
					done <- errors.New("mask offset mismatch")
					return
				}
			}
		}
		done <- nil
	}))
	defer h.Close()
	d := websocket.Dialer{NetDial: func(network, addr string) (net.Conn, error) {
		c, err := net.Dial(network, addr)
		if err != nil {
			return nil, err
		}
		return &Conn{Conn: c}, nil
	}}
	c, _, err := d.Dial("ws"+strings.TrimPrefix(h.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	wire := c.UnderlyingConn().(*Conn)
	for _, n := range sizes {
		p := make([]byte, n)
		for i := range p {
			p[i] = byte(i)
		}
		saved := bytes.Clone(p)
		at := min(101, n)
		if err := wire.Binary(p[:20], p[20:at], p[at:]); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(saved, p) {
			t.Fatal("modified input")
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestCloseStopsBinary(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	c := &Conn{Conn: a}
	go func() { var f [6]byte; b.Read(f[:]) }()
	if _, err := c.Write([]byte{0x88, 0x80, 1, 2, 3, 4}); err != nil {
		t.Fatal(err)
	}
	if err := c.Binary([]byte{1}, nil, nil); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("write after close: %v", err)
	}
}

type frameSink struct{ net.Conn }

func (frameSink) SetWriteDeadline(time.Time) error { return nil }
func (frameSink) Write(b []byte) (int, error)      { return len(b), nil }

func BenchmarkBinary(b *testing.B) {
	c := &Conn{Conn: frameSink{}}
	data := make([]byte, 1<<20)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		if err := c.Binary(data[:20], data[20:53], data[53:]); err != nil {
			b.Fatal(err)
		}
	}
}

type shortSink struct{ frameSink }

func (shortSink) Write(b []byte) (int, error) { return len(b) - 1, nil }

func TestPartialFrameRetiresWriter(t *testing.T) {
	c := &Conn{Conn: shortSink{}}
	if err := c.Binary([]byte{1}, nil, nil); err != io.ErrShortWrite {
		t.Fatal(err)
	}
	if _, err := c.Write([]byte{0x8a, 0x80, 1, 2, 3, 4}); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("sent control frame after partial write: %v", err)
	}
}
