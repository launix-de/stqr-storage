// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/frames"
	"github.com/launix-de/stqr-storage/internal/udpwire"
	"github.com/pion/dtls/v3"
)

func (s *Server) listenUDP(addr, cert, key string) (net.Listener, error) {
	pair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		return nil, err
	}
	ln, err := udpwire.Listen(addr, pair)
	if err != nil {
		return nil, err
	}
	go func() {
		stop := context.AfterFunc(s.ctx, func() { ln.Close() })
		defer stop()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				c.Close()
				return
			}
			s.workers.Add(1)
			s.mu.Unlock()
			go func() { defer s.workers.Done(); defer c.Close(); s.acceptUDP(c.(*dtls.Conn)) }()
		}
	}()
	return ln, nil
}

func (s *Server) acceptUDP(c *dtls.Conn) {
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	// The admission code consumes request metadata only. No HTTP request goes on the wire.
	r := (&http.Request{Header: http.Header{}, RemoteAddr: c.RemoteAddr().String()}).WithContext(s.ctx)
	if !s.allowed(r) || c.HandshakeContext(ctx) != nil {
		return
	}
	var user string
	if udpwire.ReadRecord(c, &user) != nil {
		return
	}
	if user != "" {
		salt, nonce, _, err := s.newChallenge(user)
		if err != nil || udpwire.SendRecord(c, udpwire.Challenge{Salt: salt, Nonce: nonce}) != nil {
			return
		}
	}
	var login udpwire.Login
	if udpwire.ReadRecord(c, &login) != nil || login.User != user {
		return
	}
	r.Header.Set("Authorization", login.Proof)
	if user == "" {
		name, _, ok := r.BasicAuth()
		if !ok || !strings.HasPrefix(name, "node-") || login.Bucket != "" {
			return
		}
		r.Header.Set(compatibilityHeader, login.Profile)
	} else {
		if !strings.HasPrefix(login.Proof, "STQR "+user+":") || login.Bucket == "" {
			return
		}
		r.Header.Set(client.BucketHeader, login.Bucket)
		r.Header.Set(client.FormatHeader, login.Format)
	}
	reject := func(status int, err error) {
		udpwire.SendRecord(c, udpwire.Welcome{Status: status, Error: err.Error()})
	}
	p, err := s.authenticate(r)
	if err != nil {
		reject(401, err)
		return
	}
	s.serveSession(r, p, reject, func(ws *wsSession, h http.Header) (frames.Conn, error) {
		tx, offer, err := udpwire.Open(nil, c.RemoteAddr().(*net.UDPAddr).IP)
		if err != nil {
			return nil, err
		}
		w := udpwire.Welcome{Status: 200, Offer: offer, Bucket: h.Get(client.BucketHeader), Profile: h.Get(compatibilityHeader)}
		if err = udpwire.SendRecord(c, w); err != nil {
			tx.Close()
			return nil, err
		}
		if !stop() {
			tx.Close()
			return nil, ctx.Err()
		}
		session, err := udpwire.Start(c, tx, login.Offer, ws.reserveMemory)
		if err != nil {
			tx.Close()
		}
		return session, err
	})
}
