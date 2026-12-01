// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/gorilla/websocket"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

func closeLeaseSockets(s *Server) {
	s.wsMu.Lock()
	defer s.wsMu.Unlock()
	for ws := range s.sockets {
		if ws.authorization != nil && ws.authorization.leaseOwner.Load() {
			ws.close()
		}
	}
}

func TestGoClientRestartRecoveryResumableLease(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "reconnect", "hdd", 32<<20)
	b, _ := createProtocolBucket(t, source.node, "resume-go")
	a := source.node.cfg.Auth.BootstrapAdmin
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	c, err := client.Dial(ctx, source.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(b.ID()), "opaque-recovery")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err = c.BeginObjectLease(ctx, false); err != nil {
		t.Fatal(err)
	}
	oid := client.ObjectID{1}
	if _, err = c.Put(ctx, oid, []byte("before"), client.PutOptions{RequestID: client.NewRequestID()}); err != nil {
		t.Fatal(err)
	}
	if err = c.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	before := source.node.leaseRecord(b)
	if before == nil || !before.Resumable || !before.Confirmed {
		t.Fatal("resumable grant absent", before)
	}
	// Wait beyond the old orphan timer: disconnect is not permission to unlock.
	closeLeaseSockets(source.node)
	time.Sleep(1200 * time.Millisecond)
	if !b.underMaintenance() {
		t.Fatal("socket loss released the lease")
	}
	for _, s := range []*Server{source.node, target.node} {
		short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
		other, e := client.Dial(short, s.cfg.Node.Advertise, a.Username, a.Password, client.ID(b.ID()), "opaque-recovery")
		stop()
		if e == nil {
			other.Close()
			t.Fatal("competing holder admitted")
		}
	}
	if data, _, e := c.Get(ctx, oid); e != nil || string(data) != "before" {
		t.Fatal("socket reconnect", string(data), e)
	}
	// A normal block-device write has a visibility ACK but no prior FLUSH.
	if _, err = c.Put(ctx, oid, []byte("accepted-before-restart"), client.PutOptions{RequestID: client.NewRequestID(), Accepted: true}); err != nil {
		t.Fatal(err)
	}
	// Restart the actual persisted daemon, not a mock transport.
	source = restartDaemonTestNode(t, source)
	target = restartDaemonTestNode(t, target)
	if err = c.Sync(ctx); err != nil {
		t.Fatal("acknowledged pre-restart write fence", err)
	}
	if data, _, e := c.Get(ctx, oid); e != nil || string(data) != "accepted-before-restart" {
		t.Fatal("daemon restart", string(data), e)
	}
	b, _ = source.node.Bucket(b.ID())
	after := source.node.leaseRecord(b)
	if after == nil || after.Token != before.Token || after.Sequence != before.Sequence || after.Released {
		t.Fatal("lease identity changed", after)
	}
	if _, err = c.Put(ctx, oid, []byte("after"), client.PutOptions{RequestID: client.NewRequestID(), Accepted: true}); err != nil {
		t.Fatal("resumed write", err)
	}
	if err = c.Sync(ctx); err != nil {
		t.Fatal("resumed fence", err)
	}
	if data, _, e := c.Get(ctx, oid); e != nil || string(data) != "after" {
		t.Fatal("resumed readback", e)
	}
	closeLeaseSockets(source.node) // Exercise a transport-loss race during Close.
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	if b.underMaintenance() {
		t.Fatal("explicit close retained grant")
	}
	t.Log("CLIENT_RESTART_RECOVERY_VERIFIED")
}

func crossLanguageRestart(t *testing.T, language string, fault ...string) {
	t.Helper()
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "reconnect", "hdd", 32<<20)
	b, _ := createProtocolBucket(t, source.node, "resume-"+language)
	a := source.node.cfg.Auth.BootstrapAdmin
	endpoint := source.node.cfg.Node.Advertise
	mode := ""
	if len(fault) > 0 {
		mode = fault[0]
	}
	if mode != "" && mode != "pending-ack" {
		proxy, dropped := lostLeaseReplyProxy(t, endpoint, mode)
		endpoint = proxy.URL
		t.Cleanup(func() {
			if !dropped.Load() {
				t.Error("grant reply fault was not exercised")
			}
		})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 55*time.Second)
	defer cancel()
	var cmd *exec.Cmd
	if language == "c" {
		binary := filepath.Join(t.TempDir(), "restart-client")
		args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-I../client/c/include", "-I../client/c/src", "../client/c/src/core.c", "../client/c/src/posix.c", "../client/c/tests/restart.c", "-lcrypto", "-o", binary}
		if out, e := exec.CommandContext(ctx, "cc", args...).CombinedOutput(); e != nil {
			t.Fatalf("compile: %v\n%s", e, out)
		}
		cmd = exec.CommandContext(ctx, binary)
	} else {
		cmd = exec.CommandContext(ctx, "node", "js_client_restart.mjs")
	}
	cmd.Env = append(os.Environ(), "STQR_TEST_URL="+endpoint, "STQR_TEST_USER="+a.Username, "STQR_TEST_PASSWORD="+a.Password, "STQR_TEST_BUCKET="+b.ID().String())
	corrupt := mode == "corrupt-grant"
	if corrupt {
		cmd.Env = append(cmd.Env, "STQR_TEST_BAD_GRANT=1")
	}
	if mode == "corrupt-hello" {
		cmd.Env = append(cmd.Env, "STQR_TEST_BAD_HELLO=1")
	}
	if mode == "pending-ack" {
		cmd.Env = append(cmd.Env, "STQR_TEST_PENDING_ACK=1")
	}
	if mode == "drop-worker-upgrade" {
		cmd.Env = append(cmd.Env, "STQR_TEST_OWNER_WORKER=1")
	}

	in, e := cmd.StdinPipe()
	if e != nil {
		t.Fatal(e)
	}
	out, e := cmd.StdoutPipe()
	if e != nil {
		t.Fatal(e)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	defer func() {
		in.Close()
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	scanner := bufio.NewScanner(out)
	expected := "LEASE_READY"
	if corrupt {
		expected = "GRANT_REJECTED"
	}
	if !scanner.Scan() || scanner.Text() != expected {
		cmd.Process.Kill()
		cmd.Wait()
		t.Fatalf("client readiness %q: %s", scanner.Text(), stderr.String())
	}
	if corrupt {
		if e = cmd.Wait(); e != nil {
			t.Fatalf("invalid grant: %v: %s", e, stderr.String())
		}
		if b.underMaintenance() {
			t.Fatal("invalid reply lost the cleanup token")
		}
		t.Log("CROSS_LANGUAGE_RESTART_RECOVERY_VERIFIED invalid-grant", language)
		return
	}
	old := source.node.leaseRecord(b)
	if old == nil || !old.Resumable || !old.Confirmed {
		t.Fatal("client failed to negotiate resumable grant")
	}
	if old.Token == old.Request {
		t.Fatal("resume token reused a public request ID")
	}

	source = restartDaemonTestNode(t, source)
	target = restartDaemonTestNode(t, target)
	fmt.Fprintln(in, "continue")
	var lines []string
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
	}
	if e = cmd.Wait(); e != nil {
		t.Fatalf("%s client: %v\n%s\n%s", language, e, strings.Join(lines, "\n"), stderr.String())
	}
	if !strings.Contains(strings.Join(lines, "\n"), "CLIENT_RESUMED") {
		t.Fatal(lines, stderr.String())
	}
	b, _ = source.node.Bucket(b.ID())
	if b.underMaintenance() {
		t.Fatal("client close failed to release lease")
	}
	t.Log("CROSS_LANGUAGE_RESTART_RECOVERY_VERIFIED", language)
}
func TestCClientRestartRecovery(t *testing.T)  { crossLanguageRestart(t, "c") }
func TestJSClientRestartRecovery(t *testing.T) { crossLanguageRestart(t, "js") }

func TestResumableLeaseSecurity(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "security", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, source.node, "resume-security")
	other, _ := createProtocolBucket(t, source.node, "other-scope")
	create, uid := createUserMessage("resume-user", "resume-password")
	if _, status := source.node.dispatchAs(create, nil, userPrincipal(t, source.node)); status != 201 {
		t.Fatal(status)
	}
	grantUserDeleteBucket(t, source.node, b, uid, BucketAllPermissions)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	c, e := client.Dial(ctx, source.node.cfg.Node.Advertise, "resume-user", "resume-password", client.ID(b.ID()), "opaque-recovery")
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if e = c.BeginObjectLease(ctx, true); e != nil {
		t.Fatal(e)
	}
	token, e := c.ObjectLeaseToken()
	if e != nil {
		t.Fatal(e)
	}
	if joined, e := client.DialObjectLease(ctx, source.node.cfg.Node.Advertise, "resume-user", "resume-password", client.ID(b.ID()), "opaque-recovery", client.NewRequestID()); e == nil {
		joined.Close()
		t.Fatal("wrong token admitted")
	}
	a := source.node.cfg.Auth.BootstrapAdmin
	if joined, e := client.DialObjectLease(ctx, source.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(other.ID()), "opaque-recovery", token); e == nil {
		joined.Close()
		t.Fatal("cross-bucket token admitted")
	}
	if joined, e := client.DialObjectLease(ctx, target.node.cfg.Node.Advertise, "resume-user", "resume-password", client.ID(b.ID()), "opaque-recovery", token); e != nil {
		t.Fatal("joined route", e)
	} else {
		if e = joined.EndObjectLease(ctx); e == nil {
			t.Fatal("joined route released owner's lease")
		}
		joined.Close()
	}
	closeLeaseSockets(source.node)
	if _, e = c.Put(ctx, client.ObjectID{1}, []byte("forbidden"), client.PutOptions{RequestID: client.NewRequestID()}); e == nil {
		t.Fatal("read-only lease became writable after reconnect")
	}
	// Revocation must reject the retained token as well as an already-open socket.
	if _, status := source.node.dispatchAs(updateUserRole(uid, "resume-user", 0, true), nil, userPrincipal(t, source.node)); status != 200 {
		t.Fatal("disable", status)
	}
	closeLeaseSockets(source.node)
	short, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	if _, _, e = c.Get(short, client.ObjectID{1}); e == nil {
		t.Fatal("revoked holder resumed")
	}
	deadline := time.Now().Add(5 * time.Second)
	for b.underMaintenance() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if b.underMaintenance() {
		t.Fatal("explicit account revocation stranded the fence")
	}
	if _, status := source.node.dispatchAs(updateUserRole(uid, "resume-user", 0, false), nil, userPrincipal(t, source.node)); status != 200 {
		t.Fatal("enable", status)
	}
	if stale, e := client.DialObjectLease(ctx, source.node.cfg.Node.Advertise, "resume-user", "resume-password", client.ID(b.ID()), "opaque-recovery", token); e == nil {
		stale.Close()
		t.Fatal("revoked token resurrected")
	}
	t.Log("CLIENT_RESTART_RECOVERY_VERIFIED security")
}

// Transparent native relay, dropping exactly one successful lease reply after
// the server completed acquisition. Requests and later reconnects are unchanged.
func lostLeaseReplyProxy(t *testing.T, endpoint string, fault ...string) (*httptest.Server, *atomic.Bool) {
	t.Helper()
	target, _ := url.Parse(endpoint)
	httpProxy := httputil.NewSingleHostReverseProxy(target)
	dropped := new(atomic.Bool)
	mode := "drop-grant"
	if len(fault) > 0 {
		mode = fault[0]
	}
	granted := new(atomic.Bool)
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !websocket.IsWebSocketUpgrade(r) {
			httpProxy.ServeHTTP(w, r)
			return
		}
		headers := http.Header{}
		for _, key := range []string{"Authorization", client.BucketHeader, client.FormatHeader, bucketLeaseHeader, "X-STQR-Lease-Owner", "Cookie", "Origin"} {
			if value := r.Header.Get(key); value != "" {
				headers.Set(key, value)
			}
		}
		if mode == "drop-worker-upgrade" && granted.Load() && dropped.CompareAndSwap(false, true) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
			return
		}
		dialer := websocket.Dialer{Subprotocols: websocket.Subprotocols(r)}
		up, response, err := dialer.DialContext(r.Context(), "ws://"+target.Host+r.URL.RequestURI(), headers)
		if err != nil {
			status := 503
			if response != nil {
				status = response.StatusCode
				response.Body.Close()
			}
			http.Error(w, "upgrade rejected", status)
			return
		}
		defer up.Close()
		extra := http.Header{}
		if response != nil {
			extra.Set(client.BucketHeader, response.Header.Get(client.BucketHeader))
		}
		upgrader := websocket.Upgrader{Subprotocols: []string{"stqr.v2"}, CheckOrigin: func(*http.Request) bool { return true }}
		down, err := upgrader.Upgrade(w, r, extra)
		if err != nil {
			return
		}
		defer down.Close()
		finished := make(chan struct{}, 2)
		attempted := new(atomic.Bool)
		go func() {
			defer func() { finished <- struct{}{} }()
			for {
				kind, data, e := down.ReadMessage()
				if e != nil {
					return
				}
				if mode == "observe-busy" {
					request, decodeErr := client.DecodeMessage(data)
					if decodeErr == nil && request.Kind == client.Request && request.Opcode == client.BucketObjectLease {
						attempted.Store(true)
					}
				}
				if mode == "drop-before-grant" {
					request, decodeErr := client.DecodeMessage(data)
					if decodeErr == nil && request.Kind == client.Request && request.Opcode == client.BucketObjectLease && dropped.CompareAndSwap(false, true) {
						return
					}
				}
				if up.WriteMessage(kind, data) != nil {
					return
				}
			}
		}()
		go func() {
			defer func() { finished <- struct{}{} }()
			for {
				kind, data, e := up.ReadMessage()
				if e != nil {
					// With a remote coordinator, abort closes the owner's
					// preliminary session before its 503 can be delivered. The
					// waiter must survive that authenticated reconnect path too.
					if mode == "observe-busy" && attempted.Load() {
						dropped.Store(true)
					}
					return
				}
				m, e := client.DecodeMessage(data)
				successfulLease := false
				if e == nil && m.Kind == client.Response && m.Opcode == client.BucketObjectLease {
					d := client.Decoder{B: m.Body}
					status := d.V()
					successfulLease = d.Err == nil && status == 200
					if successfulLease {
						granted.Store(true)
					}
					if mode == "observe-busy" && status == 503 {
						dropped.Store(true)
					}
				}
				if e == nil && m.Kind == client.Response && m.Opcode == client.Hello && mode == "corrupt-hello" && granted.Load() && dropped.CompareAndSwap(false, true) {
					d := client.Decoder{B: m.Body}
					d.V()
					d.Blob()
					at := len(m.Body) - len(d.B) + 10
					if d.Err != nil || len(d.B) < 42 {
						return
					}
					m.Body = bytes.Clone(m.Body)
					m.Body[at] ^= 1
					data = client.EncodeMessage(m)
				}
				if e == nil && m.Kind == client.Response && m.Opcode == client.BucketObjectLease && successfulLease && mode != "corrupt-hello" && mode != "observe-busy" && mode != "drop-worker-upgrade" && dropped.CompareAndSwap(false, true) {
					if mode == "corrupt-grant" {
						m.Body = bytes.Clone(m.Body)
						m.Body[len(m.Body)-1] ^= 1
						data = client.EncodeMessage(m)
					} else {
						return
					}
				}
				if down.WriteMessage(kind, data) != nil {
					return
				}
			}
		}()
		<-finished
	}))
	t.Cleanup(host.Close)
	return host, dropped
}
func TestResumableLeaseLostReply(t *testing.T) {
	t.Run("go", func(t *testing.T) {
		source, _ := startAutomaticDaemonPair(t, false)
		addTestVolume(t, source.node, "lost-grant", "hdd", 16<<20)
		b, _ := createProtocolBucket(t, source.node, "lost-grant-go")
		a := source.node.cfg.Auth.BootstrapAdmin
		proxy, dropped := lostLeaseReplyProxy(t, source.node.cfg.Node.Advertise)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		c, e := client.Dial(ctx, proxy.URL, a.Username, a.Password, client.ID(b.ID()), "opaque-recovery")
		if e != nil {
			t.Fatal(e)
		}
		defer c.Close()
		if e = c.BeginObjectLease(ctx, false); e != nil {
			t.Fatal("lost grant reply", e)
		}
		if !dropped.Load() {
			t.Fatal("reply loss was not exercised")
		}
		token, e := c.ObjectLeaseToken()
		if e != nil {
			t.Fatal(e)
		}
		lease := source.node.leaseRecord(b)
		if lease == nil || lease.Token != token || lease.Token == lease.Request || !lease.Confirmed {
			t.Fatal("retry changed the grant")
		}
		if _, e = c.Put(ctx, client.ObjectID{1}, []byte("after-grant"), client.PutOptions{RequestID: client.NewRequestID()}); e != nil {
			t.Fatal(e)
		}
		t.Log("CLIENT_RESTART_RECOVERY_VERIFIED lost-grant")
	})
	for _, language := range []string{"c", "js"} {
		t.Run(language, func(t *testing.T) { crossLanguageRestart(t, language, "drop-grant") })
	}
}

func TestResumableLeaseUnconfirmedCannotServeObjects(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "partial", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, source.node, "partial-grant")
	a := source.node.cfg.Auth.BootstrapAdmin
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c, e := client.Dial(ctx, source.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(b.ID()), "fs")
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if e = c.BeginObjectLease(ctx, false); e != nil {
		t.Fatal(e)
	}
	lease := source.node.leaseRecord(b)
	// Reusing the acquisition ID with a different wire mode must not be
	// accepted as an idempotent retry of the original request.
	bad := *lease
	bad.Resumable = false
	wire, _ := json.Marshal(leaseRequest{Action: 0, Lease: bad})
	ids, _, e := source.node.leaseMembers(b)
	if e != nil {
		t.Fatal(e)
	}
	coordinator := source.node
	if coordinator.control.ledger.node != ids[0] {
		coordinator = target.node
	}
	if _, e = coordinator.receiveBucketLease(ctx, wire, lease.Owner); statusOf(e) != 409 {
		t.Fatal("changed acquisition mode reused its request ID", e)
	}

	for _, s := range []*Server{source.node, target.node} {
		local, _ := s.Bucket(b.ID())
		pending := *lease
		pending.Confirmed = false
		s.opMu.Lock()
		e = s.storeLease(local, pending)
		s.opMu.Unlock()
		if e != nil {
			t.Fatal(e)
		}
	}
	var owner *wsSession
	source.node.wsMu.Lock()
	for ws := range source.node.sockets {
		if ws.authorization != nil && ws.authorization.leaseOwner.Load() {
			owner = ws
			break
		}
	}
	source.node.wsMu.Unlock()
	if owner == nil {
		t.Fatal("owner socket absent")
	}
	// Assert the precise temporary failure, not fabricated absence or empty bytes.
	req := client.Encoder{}
	req.ID(client.ID(b.ID()))
	req.B = append(req.B, make([]byte, 64)...)
	m := client.Message{Kind: client.Request, Opcode: 0x100, ID: client.NewRequestID(), Body: req.B}
	if _, _, e = source.node.parseObject(m, owner, owner.principal); statusOf(e) != 503 {
		t.Fatal("unconfirmed object access", e)
	}
	if e = source.node.beginClusterLease(ctx, b, owner, owner.principal, lease.Request, true, false, lease.Token); e != nil {
		t.Fatal("idempotent confirmation", e)
	}
	for _, s := range []*Server{source.node, target.node} {
		local, _ := s.Bucket(b.ID())
		actual := s.leaseRecord(local)
		if actual == nil || !actual.Confirmed || actual.Token != lease.Token || actual.Sequence != lease.Sequence {
			t.Fatal("partial grant was replaced", actual)
		}
	}
	t.Log("CLIENT_RESTART_RECOVERY_VERIFIED partial-grant")
}

func TestResumableLeaseLegacyOrphanRelease(t *testing.T) {
	source, _ := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "legacy", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, source.node, "legacy-orphan")
	a := source.node.cfg.Auth.BootstrapAdmin
	conn, _, e := dialTestSocket(t, source.node.cfg.Node.Advertise, a.Username, a.Password, b.ID().String())
	if e != nil {
		t.Fatal(e)
	}
	defer conn.Close()
	body := client.Encoder{}
	body.ID(client.ID(b.ID()))
	body.B = append(body.B, make([]byte, 64)...)
	body.Bool(false)
	request := client.Message{Kind: client.Request, Opcode: client.BucketObjectLease, ID: client.NewRequestID(), Body: body.B}
	if e = conn.WriteMessage(websocket.BinaryMessage, client.EncodeMessage(request)); e != nil {
		t.Fatal(e)
	}
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, raw, e := conn.ReadMessage()
	if e != nil {
		t.Fatal(e)
	}
	reply, e := client.DecodeMessage(raw)
	if e != nil {
		t.Fatal(e)
	}
	bucketReplyResult(t, reply, 200)
	lease := source.node.leaseRecord(b)
	if lease == nil || lease.Resumable {
		t.Fatal("legacy request silently upgraded")
	}
	conn.Close()
	deadline := time.Now().Add(5 * time.Second)
	for b.underMaintenance() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if b.underMaintenance() {
		t.Fatal("legacy orphan fence was not released")
	}
	t.Log("CLIENT_RESTART_RECOVERY_VERIFIED legacy")
}

func TestResumableLeaseInvalidGrantReply(t *testing.T) {
	t.Run("go", func(t *testing.T) {
		source, _ := startAutomaticDaemonPair(t, false)
		addTestVolume(t, source.node, "invalid-grant", "hdd", 8<<20)
		b, _ := createProtocolBucket(t, source.node, "invalid-grant")
		a := source.node.cfg.Auth.BootstrapAdmin
		proxy, exercised := lostLeaseReplyProxy(t, source.node.cfg.Node.Advertise, "corrupt-grant")
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		c, e := client.Dial(ctx, proxy.URL, a.Username, a.Password, client.ID(b.ID()), "opaque-recovery")
		if e != nil {
			t.Fatal(e)
		}
		defer c.Close()
		if e = c.BeginObjectLease(ctx, false); !errors.Is(e, client.ErrProtocol) {
			t.Fatal("mismatched token accepted", e)
		}
		if !exercised.Load() {
			t.Fatal("corruption fault was not exercised")
		}
		if b.underMaintenance() {
			t.Fatal("protocol rejection lost the original cleanup token")
		}
		t.Log("CLIENT_RESTART_RECOVERY_VERIFIED invalid-grant")
	})
	for _, language := range []string{"c", "js"} {
		t.Run(language, func(t *testing.T) { crossLanguageRestart(t, language, "corrupt-grant") })
	}
}

func TestResumableLeaseAcquisitionExcludesConcurrentOperations(t *testing.T) {
	source, _ := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "pending-acquire", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, source.node, "pending-acquire")
	a := source.node.cfg.Auth.BootstrapAdmin
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c, e := client.Dial(ctx, source.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(b.ID()), "fs")
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	source.node.opMu.Lock()
	locked := true
	defer func() {
		if locked {
			source.node.opMu.Unlock()
		}
	}()
	acquired := make(chan error, 1)
	go func() { acquired <- c.BeginObjectLease(ctx, false) }()
	observed := false
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		short, stop := context.WithTimeout(ctx, 10*time.Millisecond)
		_, _, err := c.Get(short, client.ObjectID{1})
		stop()
		var status *client.StatusError
		if errors.As(err, &status) && status.Status == 409 {
			observed = true
			break
		}
	}
	if !observed {
		t.Fatal("concurrent request was not excluded during acquisition")
	}
	if _, err := c.ObjectLeaseToken(); err == nil {
		t.Fatal("unacknowledged grant exposed a join capability")
	}

	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	_, e = c.Put(short, client.ObjectID{1}, []byte("must-not-be-sent"), client.PutOptions{RequestID: client.NewRequestID()})
	stop()
	var status *client.StatusError
	if !errors.As(e, &status) || status.Status != 409 {
		t.Fatal("mutation entered an unacknowledged grant", e)
	}
	source.node.opMu.Unlock()
	locked = false
	if e = <-acquired; e != nil {
		t.Fatal("acquisition", e)
	}
	if _, _, e = c.Get(ctx, client.ObjectID{1}); !errors.Is(e, client.ErrNotFound) {
		t.Fatal("excluded mutation changed storage", e)
	}
	t.Log("CLIENT_RESTART_RECOVERY_VERIFIED acquisition-barrier")
}

func TestResumableLeaseCFailedHelloKeepsIdentity(t *testing.T) {
	crossLanguageRestart(t, "c", "corrupt-hello")
}

func TestResumableLeaseExplicitEndCannotRetryUnconfirmed(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "ended-unconfirmed", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, source.node, "ended-unconfirmed")
	a := source.node.cfg.Auth.BootstrapAdmin
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c, e := client.Dial(ctx, source.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(b.ID()), "fs")
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if e = c.BeginObjectLease(ctx, false); e != nil {
		t.Fatal(e)
	}
	lease := source.node.leaseRecord(b)
	for _, s := range []*Server{source.node, target.node} {
		local, _ := s.Bucket(b.ID())
		pending := *lease
		pending.Confirmed = false
		s.opMu.Lock()
		e = s.storeLease(local, pending)
		s.opMu.Unlock()
		if e != nil {
			t.Fatal(e)
		}
	}
	if e = c.EndObjectLease(ctx); e != nil {
		t.Fatal("explicit end", e)
	}
	ended := source.node.leaseRecord(b)
	if ended == nil || !ended.Released || ended.Aborted || ended.Confirmed {
		t.Fatal("explicit END became a retryable abort", ended)
	}
	request := *lease
	request.Confirmed = false
	wire, _ := json.Marshal(leaseRequest{Action: 0, Lease: request})
	ids, _, e := source.node.leaseMembers(b)
	if e != nil {
		t.Fatal(e)
	}
	coordinator := source.node
	if coordinator.control.ledger.node != ids[0] {
		coordinator = target.node
	}
	if _, e = coordinator.receiveBucketLease(ctx, wire, lease.Owner); statusOf(e) != 409 {
		t.Fatal("ended unconfirmed grant resurrected", e)
	}
	t.Log("CLIENT_RESTART_RECOVERY_VERIFIED explicit-end")
}

func TestResumableLeasePendingAbortRecovery(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "pending-abort", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, source.node, "pending-abort")
	ids, _, e := source.node.leaseMembers(b)
	if e != nil {
		t.Fatal(e)
	}
	coordinator, owner := source, target
	if coordinator.node.control.ledger.node != ids[0] {
		coordinator, owner = target, source
	}
	a := source.node.cfg.Auth.BootstrapAdmin
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c, e := client.Dial(ctx, owner.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(b.ID()), "fs")
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if e = c.BeginObjectLease(ctx, false); e != nil {
		t.Fatal(e)
	}
	local, _ := coordinator.node.Bucket(b.ID())
	initial := coordinator.node.leaseRecord(local)
	// Recreate a durable abort intent before all releases have arrived. Keep
	// the owner different from the coordinator to exercise independent recovery.
	pending := *initial
	pending.Confirmed = false
	pending.Aborted = false
	for _, s := range []*Server{source.node, target.node} {
		bucket, _ := s.Bucket(b.ID())
		s.opMu.Lock()
		e = s.storeLease(bucket, pending)
		s.opMu.Unlock()
		if e != nil {
			t.Fatal(e)
		}
	}
	pending.Aborted = true
	coordinator.node.opMu.Lock()
	e = coordinator.node.storeLease(local, pending)
	coordinator.node.opMu.Unlock()
	if e != nil {
		t.Fatal(e)
	}
	lateConfirm := pending
	lateConfirm.Confirmed = true
	lateConfirm.Aborted = false
	confirmWire, _ := json.Marshal(leaseRequest{Action: 7, Lease: lateConfirm})
	if _, err := coordinator.node.receiveBucketLease(ctx, confirmWire, ids[0]); err == nil {
		t.Fatal("late confirmation revived an abort intent")
	}
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		if current := coordinator.node.leaseRecord(local); current != nil && current.Released {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	aborted := coordinator.node.leaseRecord(local)
	if aborted == nil || !aborted.Released || !aborted.Aborted || aborted.Confirmed {
		t.Fatal("pending abort was not recovered", aborted)
	}
	// The same pending acquisition can advance its sequence after a proven abort.
	retry := *initial
	retry.Confirmed = false
	retry.Released = false
	retry.Aborted = false
	wire, _ := json.Marshal(leaseRequest{Action: 0, Lease: retry})
	if _, e = coordinator.node.receiveBucketLease(ctx, wire, initial.Owner); e != nil {
		t.Fatal("retry aborted acquire", e)
	}
	granted := coordinator.node.leaseRecord(local)
	if granted == nil || granted.Sequence != initial.Sequence+1 || granted.Token != initial.Token || !granted.Confirmed || granted.Released || granted.Aborted {
		t.Fatal("abort retry identity/high-water", granted)
	}
	// A delayed old abort cannot release the new sequence, even with its token.
	wire, _ = json.Marshal(leaseRequest{Action: 3, Lease: pending})
	if _, e = coordinator.node.receiveBucketLease(ctx, wire, ids[0]); e != nil {
		t.Fatal(e)
	}
	if current := coordinator.node.leaseRecord(local); current.Released || current.Sequence != granted.Sequence {
		t.Fatal("delayed abort released the new grant", current)
	}
	// Nor may an abort of this sequence downgrade its confirmed state.
	invalid := *granted
	invalid.Aborted = true
	invalid.Confirmed = false
	wire, _ = json.Marshal(leaseRequest{Action: 3, Lease: invalid})
	if _, e = coordinator.node.receiveBucketLease(ctx, wire, ids[0]); e == nil {
		t.Fatal("confirmed grant accepted an abort")
	}
	if _, e = owner.node.callLease(ctx, ids[0], 2, *granted); e != nil {
		t.Fatal("end replayed grant", e)
	}
	// A late abort must not weaken the explicit-END tombstone either.
	wire, _ = json.Marshal(leaseRequest{Action: 3, Lease: invalid})
	if _, e = coordinator.node.receiveBucketLease(ctx, wire, ids[0]); e != nil {
		t.Fatal(e)
	}
	ended := coordinator.node.leaseRecord(local)
	if ended == nil || !ended.Released || ended.Aborted || !ended.Confirmed {
		t.Fatal("END tombstone was weakened", ended)
	}
	t.Log("CLIENT_RESTART_RECOVERY_VERIFIED pending-abort")
}

func TestResumableLeaseFailedAcquireRetainsLocalClaim(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "retained-claim", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, source.node, "retained-claim")
	ids, _, e := source.node.leaseMembers(b)
	if e != nil {
		t.Fatal(e)
	}
	coordinator, owner := source, target
	if coordinator.node.control.ledger.node != ids[0] {
		coordinator, owner = target, source
	}
	a := source.node.cfg.Auth.BootstrapAdmin
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c, e := client.Dial(ctx, owner.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(b.ID()), "fs")
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if e = c.BeginObjectLease(ctx, false); e != nil {
		t.Fatal(e)
	}
	local, _ := owner.node.Bucket(b.ID())
	lease := owner.node.leaseRecord(local)
	for _, s := range []*Server{source.node, target.node} {
		bucket, _ := s.Bucket(b.ID())
		pending := *lease
		pending.Confirmed = false
		s.opMu.Lock()
		e = s.storeLease(bucket, pending)
		s.opMu.Unlock()
		if e != nil {
			t.Fatal(e)
		}
	}
	var wsOwner *wsSession
	owner.node.wsMu.Lock()
	for ws := range owner.node.sockets {
		if ws.authorization != nil && ws.authorization.leaseOwner.Load() {
			wsOwner = ws
			break
		}
	}
	owner.node.wsMu.Unlock()
	if wsOwner == nil {
		t.Fatal("owner session missing")
	}
	coordinator.node.leaseMu.Lock()
	gate := coordinator.node.leaseGate
	coordinator.node.leaseMu.Unlock()
	if lease.Group != (client.ID{}) {
		value, exists := coordinator.node.scopes.pgRuntime.leaseGates.Load(lease.Bucket)
		if !exists {
			t.Fatal("placement-group acquisition gate missing")
		}
		gate = value.(chan struct{})
	}
	gate <- struct{}{}
	locked := true
	defer func() {
		if locked {
			<-gate
		}
	}()
	short, stop := context.WithTimeout(ctx, 2*time.Second)
	e = owner.node.beginClusterLease(short, local, wsOwner, wsOwner.principal, lease.Request, true, false, lease.Token)
	stop()
	if e == nil {
		t.Fatal("coordinator gate did not interrupt acquisition")
	}
	claim := wsOwner.authorization.lease.Load()
	if claim == nil || claim.Sequence != lease.Sequence || claim.Token != lease.Token || !wsOwner.authorization.leaseOwner.Load() || !local.leaseAllows(wsOwner.authorization) {
		t.Fatal("retry/cleanup lost its installed reservation", claim)
	}
	<-gate
	locked = false
	t.Log("CLIENT_RESTART_RECOVERY_VERIFIED retained-claim")
}

func TestResumableLeaseLostAcquisitionRequest(t *testing.T) {
	for _, language := range []string{"c", "js"} {
		t.Run(language, func(t *testing.T) { crossLanguageRestart(t, language, "drop-before-grant") })
	}
}

func TestResumableLeaseAcknowledgedWritesAcrossRestart(t *testing.T) {
	for _, language := range []string{"c", "js"} {
		t.Run(language, func(t *testing.T) { crossLanguageRestart(t, language, "pending-ack") })
	}
}

func TestResumableLeaseCOwnerWorkerRetriesTransport(t *testing.T) {
	crossLanguageRestart(t, "c", "drop-worker-upgrade")
}
