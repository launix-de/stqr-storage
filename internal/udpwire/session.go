// SPDX-License-Identifier: GPL-3.0-only
package udpwire

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/launix-de/stqr-storage/internal/frames"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/pion/dtls/v3"
)

// The authenticated DTLS session owns both independent packet windows.
// Only setup and teardown use DTLS records. Payloads are MACed, not encrypted.
type Login struct {
	User, Proof, Bucket, Format, Profile, Offer string
}
type Welcome struct {
	Status                        int
	Error, Bucket, Profile, Offer string
}
type Challenge struct{ Salt, Nonce string }

func SendRecord(c net.Conn, value any) error {
	b, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if len(b) > 16384 {
		return ErrWindow
	}
	_, err = c.Write(b)
	return err
}
func ReadRecord(c net.Conn, value any) error {
	var b [16385]byte
	n, err := c.Read(b[:])
	if err != nil {
		return err
	}
	if n > 16384 {
		return ErrWindow
	}
	return json.Unmarshal(b[:n], value)
}

func Listen(addr string, cert tls.Certificate) (net.Listener, error) {
	a, err := net.ResolveUDPAddr("udp4", addr)
	if err != nil {
		return nil, err
	}
	return dtls.Listen("udp4", a, &dtls.Config{Certificates: []tls.Certificate{cert}, ExtendedMasterSecret: dtls.RequireExtendedMasterSecret, SupportedProtocols: []string{"stqr.v3"}})
}

type Reserve func(uint64) (*memorybudget.Credit, bool)

func Dial(ctx context.Context, addr string, login Login, reserve Reserve, sign func(Challenge) (string, error)) (*Session, Welcome, error) {
	var w Welcome
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, w, err
	}
	a, err := net.ResolveUDPAddr("udp4", addr)
	if err != nil {
		return nil, w, err
	}
	cfg := &dtls.Config{ServerName: host, ExtendedMasterSecret: dtls.RequireExtendedMasterSecret, SupportedProtocols: []string{"stqr.v3"}}
	if file := os.Getenv("STQR_UDP_CA"); file != "" {
		pem, e := os.ReadFile(file)
		if e != nil {
			return nil, w, e
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, w, errors.New("invalid STQR UDP CA")
		}
	}
	c, err := dtls.Dial("udp4", a, cfg)
	if err != nil {
		return nil, w, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { c.Close() })
	var tx *Sender
	success := false
	defer func() {
		stop()
		if !success {
			c.Close()
			if tx != nil {
				tx.Close()
			}
		}
	}()
	if err = c.HandshakeContext(ctx); err != nil {
		return nil, w, err
	}
	if err = SendRecord(c, login.User); err != nil {
		return nil, w, err
	}
	if sign != nil {
		var challenge Challenge
		if err = ReadRecord(c, &challenge); err != nil {
			return nil, w, err
		}
		if login.Proof, err = sign(challenge); err != nil {
			return nil, w, err
		}
	}
	tx, login.Offer, err = Open(nil, a.IP)
	if err != nil {
		return nil, w, err
	}
	if err = SendRecord(c, login); err != nil {
		return nil, w, err
	}
	if err = ReadRecord(c, &w); err != nil {
		return nil, w, err
	}
	if w.Status != 200 {
		return nil, w, errors.New(w.Error)
	}
	if !stop() {
		return nil, w, ctx.Err()
	}
	s, err := Start(c, tx, w.Offer, reserve)
	success = err == nil
	return s, w, err
}

type Session struct {
	ctl      net.Conn
	tx       *Sender
	rx       *Client
	once     sync.Once
	done     chan struct{}
	frames   chan *frames.Owned
	deadline time.Time
	serial   atomic.Uint64
}

func Start(c net.Conn, tx *Sender, offer string, reserve Reserve) (*Session, error) {
	rx, err := Join(c.RemoteAddr().(*net.UDPAddr).IP, offer)
	if err != nil {
		return nil, err
	}
	s := &Session{ctl: c, tx: tx, rx: rx, done: make(chan struct{}), frames: make(chan *frames.Owned)}
	go func() { var b [1]byte; c.Read(b[:]); s.Close() }()
	go func() {
		defer s.Close()
		// A partial owns its charge until it is discarded or handed to the reader.
		r := Receiver{Reserve: reserve, Deliver: func(_ uint64, b []byte, credit *memorybudget.Credit) {
			select {
			case s.frames <- &frames.Owned{Buffer: bytes.NewBuffer(b), Credit: credit}:
			case <-s.done:
				credit.Release()
			}
		}}
		rx.Run(&r)
	}()
	return s, nil
}
func (s *Session) Close() error {
	s.once.Do(func() { close(s.done); s.tx.Close(); s.rx.Close(); s.ctl.Close() })
	return nil
}
func (s *Session) SetWriteDeadline(d time.Time) error { s.deadline = d; return nil }
func (s *Session) NextReader() (int, io.Reader, error) {
	select {
	case b := <-s.frames:
		return 2, b, nil
	case <-s.done:
		return 0, nil, ErrClosed
	}
}
func (s *Session) WriteMessage(_ int, b []byte) error { return s.WriteParts(b) }
func (s *Session) WriteParts(parts ...[]byte) error {
	ctx, cancel := context.WithDeadline(context.Background(), s.deadline)
	defer cancel()
	return s.tx.Send(ctx, s.nextID(), parts)
}

// WriteView borrows the caller's pinned spans until both completion and
// acknowledgement. Concurrent workers do not share the writer's deadline.
func (s *Session) WriteView(ctx context.Context, parts [][]byte) error {
	return s.tx.Send(ctx, s.nextID(), parts)
}

// Only independent requests with owned bodies may relinquish the writer
// before acknowledgement. Ordered operations still join their send.
func (s *Session) SubmitRead(header, body []byte, release func()) error {
	ctx, cancel := context.WithDeadline(context.Background(), s.deadline)
	defer cancel()
	return s.tx.Submit(ctx, s.nextID(), [][]byte{header, body}, func(err error) {
		release()
		if err != nil {
			s.Close()
		}
	})
}
func (s *Session) nextID() uint64 {
	// Wire request IDs recur on continuations. Each frame needs its own identity.
	return s.serial.Add(1)
}
