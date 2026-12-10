// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bufio"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type pausedUpgradeConn struct {
	net.Conn
	entered, release chan struct{}
	once             sync.Once
}

func (c *pausedUpgradeConn) Write(b []byte) (int, error) {
	c.once.Do(func() { close(c.entered); <-c.release })
	return c.Conn.Write(b)
}

type pausedUpgradeWriter struct {
	http.ResponseWriter
	entered, release chan struct{}
}

func (w pausedUpgradeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := w.ResponseWriter.(http.Hijacker).Hijack()
	if err != nil {
		return nil, nil, err
	}
	paused := &pausedUpgradeConn{Conn: conn, entered: w.entered, release: w.release}
	return paused, bufio.NewReadWriter(rw.Reader, bufio.NewWriter(paused)), nil
}

func TestConnectionRegistrationRevalidatesAfterUnlockedUpgrade(t *testing.T) {
	s := testServer(t)
	handler := s.Handler()
	login := httptest.NewRequest("POST", "http://stqr.test/api/session", nil)
	login.RemoteAddr = "127.0.0.1:1234"
	login.Header = testAuthHeaders(t, s, s.cfg.Auth.BootstrapAdmin.Username, s.cfg.Auth.BootstrapAdmin.Password)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, login)
	if recorder.Code != 200 {
		t.Fatal(recorder.Code)
	}
	var image struct {
		CSRF string `json:"csrf_token"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &image); err != nil {
		t.Fatal(err)
	}
	cookie := recorder.Result().Cookies()[0]
	entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unpause := func() { releaseOnce.Do(func() { close(release) }) }
	defer unpause()
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(finished)
		handler.ServeHTTP(pausedUpgradeWriter{w, entered, release}, r)
	}))
	defer host.Close()
	type result struct {
		conn *websocket.Conn
		err  error
	}
	dialed := make(chan result, 1)
	go func() {
		dialer := websocket.Dialer{Subprotocols: []string{"stqr.v2", "csrf." + image.CSRF}, HandshakeTimeout: 5 * time.Second}
		header := http.Header{}
		header.Set("Cookie", cookie.String())
		conn, response, err := dialer.Dial("ws"+strings.TrimPrefix(host.URL, "http")+"/api/ws", header)
		if response != nil && response.Body != nil {
			response.Body.Close()
		}
		dialed <- result{conn, err}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("upgrade did not start")
	}
	// This is an actual blocked HTTP101 write, not an idle native handle.
	if !s.opMu.TryLock() {
		t.Fatal("network upgrade retained administration lock")
	}
	s.opMu.Unlock()
	logout := httptest.NewRequest("DELETE", "http://stqr.test/api/session", nil)
	logout.RemoteAddr = "127.0.0.1:1234"
	logout.AddCookie(cookie)
	logout.Header.Set("X-CSRF-Token", image.CSRF)
	loggedOut := make(chan int, 1)
	go func() { out := httptest.NewRecorder(); handler.ServeHTTP(out, logout); loggedOut <- out.Code }()
	select {
	case status := <-loggedOut:
		if status != 200 {
			t.Fatal(status)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("logout blocked behind network upgrade")
	}
	unpause()
	select {
	case got := <-dialed:
		if got.conn != nil {
			defer got.conn.Close()
		}
	case <-time.After(5 * time.Second):
		t.Fatal("upgrade did not finish")
	}
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("revoked registration did not finish")
	}
	s.wsMu.Lock()
	count := len(s.sockets)
	s.wsMu.Unlock()
	if count != 0 {
		t.Fatal("revoked session inserted into socket registry")
	}
}
