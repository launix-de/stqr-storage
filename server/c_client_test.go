// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"github.com/launix-de/stqr-storage/volume"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/launix-de/stqr-storage/client"
)

// Runs only against disposable fixtures, never a user's daemon or bucket.
func cMockServer(handler http.Handler) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/auth/challenge" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"salt":"000102030405060708090a0b0c0d0e0f","nonce":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}`)
			return
		}
		handler.ServeHTTP(w, r)
	}))
}

// MAP_GET must advertise the actual listener, including fault-injection proxies.
func cTestHost(t *testing.T) (*Server, *httptest.Server) {
	t.Helper()
	host := httptest.NewUnstartedServer(nil)
	t.Cleanup(host.Close)
	s, err := openTestNode(Options{ConfigPath: filepath.Join(t.TempDir(), "node.yaml"), values: map[string]string{"advertise": "http://" + host.Listener.Addr().String()}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	host.Config.Handler = s.Handler()
	return s, host
}
func TestCClient(t *testing.T) {
	if os.Getenv("STQR_TEST_C") != "1" {
		t.Skip("set STQR_TEST_C=1; requires cc, make and OpenSSL development files")
	}
	root, err := filepath.Abs("../client/c")
	if err != nil {
		t.Fatal(err)
	}
	binary := filepath.Join(t.TempDir(), "c-integration")
	args := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-g", "-O1", "-I" + filepath.Join(root, "include"), "-I" + filepath.Join(root, "src"), filepath.Join(root, "src/core.c"), filepath.Join(root, "src/posix.c"), filepath.Join(root, "tests/integration.c"), "-lcrypto", "-pthread", "-o", binary}
	if os.Getenv("STQR_C_SANITIZE") == "1" {
		args = append(args, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
	}
	if out, err := exec.Command("cc", args...).CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	t.Run("async-state", func(t *testing.T) {
		unit := filepath.Join(t.TempDir(), "c-async-state")
		unitArgs := []string{"-std=c11", "-Wall", "-Wextra", "-Werror", "-g", "-O1", "-I" + filepath.Join(root, "include"), "-I" + filepath.Join(root, "src"), filepath.Join(root, "tests/async_state.c"), filepath.Join(root, "src/posix.c"), "-lcrypto", "-o", unit}
		if os.Getenv("STQR_C_SANITIZE") == "1" {
			unitArgs = append(unitArgs, "-fsanitize=address,undefined", "-fno-omit-frame-pointer")
		}
		if out, err := exec.Command("cc", unitArgs...).CombinedOutput(); err != nil {
			t.Fatalf("build state test: %v\n%s", err, out)
		}
		if out, err := exec.Command(unit).CombinedOutput(); err != nil {
			t.Fatalf("state test: %v\n%s", err, out)
		}
	})
	run := func(t *testing.T, url, user, password, bucket, mode string) {
		t.Helper()
		cmd := exec.Command(binary)
		cmd.Env = append(os.Environ(), "STQR_TEST_URL="+url, "STQR_TEST_USER="+user, "STQR_TEST_PASSWORD="+password, "STQR_TEST_BUCKET="+bucket, "STQR_TEST_MODE="+mode)
		if mode == "" {
			cmd.Env = cmd.Env[:len(cmd.Env)-1]
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("C client: %v\n%s", err, out)
		}
	}
	t.Run("encrypted", func(t *testing.T) {
		s, host := cTestHost(t)
		addTestVolume(t, s, "c-encrypted", "hdd", 16<<20)
		user := bucketProtocolUser(t, s)
		draft := newTestBucket(t, "c-encrypted")
		create := client.Encoder{B: bucketPolicyBody(t, draft)}
		create.Bool(true)
		_, status, _ := adminBucketMessage(t, s, client.BucketCreate, create.B)
		if status != 201 {
			t.Fatal("encrypted create", status)
		}
		key := bytes.Repeat([]byte{0x42}, 32)
		frame, err := client.SealForCredential(user.PublicKey, key)
		if err != nil {
			t.Fatal(err)
		}
		uid, _ := parseID(user.ID)
		grant := client.Encoder{}
		grant.ID(client.ID(draft.ID()))
		grant.ID(client.ID(uid))
		grant.U32(uint32(BucketRead | BucketWrite | BucketDelete))
		grant.Text(hex.EncodeToString(frame))
		_, status, _ = adminBucketMessage(t, s, client.BucketGrant, grant.B)
		if status != 200 {
			t.Fatal("encrypted grant", status)
		}
		host.Start()
		defer host.Close()
		run(t, host.URL, user.Name, "bucket-test-password", draft.ID().String(), "encrypted")
	})
	for _, mode := range []string{"append-lost", "append-lost-twice", "cas-lost", "encrypted-append-lost"} {
		t.Run(mode, func(t *testing.T) {
			encrypted := mode == "encrypted-append-lost"
			opcode, status, losses := uint16(0x104), uint64(200), int32(1)
			switch mode {
			case "append-lost-twice":
				losses = 2
			case "cas-lost":
				opcode, status = 0x108, 412
			case "encrypted-append-lost":
				opcode = 0x103
			}
			s, proxy := cTestHost(t)
			addTestVolume(t, s, "c-encrypted-append-lost", "hdd", 16<<20)
			user := bucketProtocolUser(t, s)
			draft := newTestBucket(t, "c-encrypted-append-lost")
			create := client.Encoder{B: bucketPolicyBody(t, draft)}
			create.Bool(encrypted)
			if _, status, _ := adminBucketMessage(t, s, client.BucketCreate, create.B); status != 201 {
				t.Fatal("encrypted create", status)
			}
			var frame []byte
			if encrypted {
				key := bytes.Repeat([]byte{0x42}, 32)
				var err error
				frame, err = client.SealForCredential(user.PublicKey, key)
				if err != nil {
					t.Fatal(err)
				}
			}
			uid, _ := parseID(user.ID)
			grant := client.Encoder{}
			grant.ID(client.ID(draft.ID()))
			grant.ID(client.ID(uid))
			grant.U32(uint32(BucketRead | BucketWrite | BucketAppend))
			grant.Text(hex.EncodeToString(frame))
			if _, status, _ := adminBucketMessage(t, s, client.BucketGrant, grant.B); status != 200 {
				t.Fatal("encrypted grant", status)
			}
			attempts, dropped := lostMutationProxy(t, s, proxy, opcode, status, losses, encrypted)
			run(t, proxy.URL, user.Name, "bucket-test-password", draft.ID().String(), mode)
			want := losses + 1
			if encrypted {
				want = 1
			}
			if attempts.Load() != want || dropped.Load() != losses {
				t.Fatalf("mutation replay reached server or response was not dropped: attempts=%d dropped=%d", attempts.Load(), dropped.Load())
			}
		})
	}
	t.Run("named", func(t *testing.T) {
		s, host := cTestHost(t)
		addTestVolume(t, s, "c-client-named", "hdd", 8<<20)
		b, _ := createProtocolBucket(t, s, "c-client-named")
		var upgrades atomic.Int32
		replacement := make(chan *Bucket, 1)
		handler := s.Handler()
		host.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/ws" && upgrades.Add(1) == 2 {
				d := b.Describe()
				d.Name = "renamed-c-client"
				if _, err := s.buckets.Save(d, d.Revision); err != nil {
					t.Error(err)
					http.Error(w, "fixture rename", 500)
					return
				}
				other, _ := createProtocolBucket(t, s, "c-client-named")
				replacement <- other
				if r.Header.Get(client.BucketHeader) != b.ID().String() {
					t.Error("C reconnect used mutable name")
				}
			}
			handler.ServeHTTP(w, r)
		})
		host.Start()
		defer host.Close()
		a := s.cfg.Auth.BootstrapAdmin
		run(t, host.URL, a.Username, a.Password, b.ID().String(), "named")
		other := <-replacement
		raw, _ := hex.DecodeString("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
		var id volume.ObjectID
		copy(id[:], raw)
		if _, _, err := other.Get(context.Background(), quotaPrincipal(t, s), id); !errors.Is(err, volume.ErrNotFound) {
			t.Fatal("C named reconnect wrote replacement bucket")
		}
	})
	t.Run("named-invalid-response", func(t *testing.T) {
		for _, tc := range []struct {
			name, selector string
			headers        []string
		}{
			{"missing", "photos", nil}, {"malformed", "photos", []string{"bad"}},
			{"zero", "photos", []string{(client.ID{}).String()}},
			{"duplicate", "photos", []string{(client.ID{7}).String(), (client.ID{7}).String()}},
			{"retarget", (client.ID{7}).String(), []string{(client.ID{8}).String()}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				host := cMockServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					u := websocket.Upgrader{Subprotocols: []string{"stqr.v3"}}
					conn, err := u.Upgrade(w, r, http.Header{client.BucketHeader: tc.headers})
					if err == nil {
						conn.Close()
					}
				}))
				defer host.Close()
				cmd := exec.Command(binary)
				cmd.Env = append(os.Environ(), "STQR_TEST_URL="+host.URL, "STQR_TEST_BUCKET="+(client.ID{1}).String(), "STQR_TEST_SELECTOR="+tc.selector, "STQR_TEST_MODE=named-invalid-response")
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("C canonical response: %v\n%s", err, out)
				}
			})
		}
	})
	t.Run("objects", func(t *testing.T) {
		s, host := cTestHost(t)
		addTestVolume(t, s, "c-client", "hdd", 32<<20)
		b, _ := createProtocolBucket(t, s, "c-client")
		host.Start()
		t.Cleanup(host.Close)
		admin := s.cfg.Auth.BootstrapAdmin
		run(t, host.URL, admin.Username, admin.Password, client.ID(b.ID()).String(), "")
	})
	for _, mode := range []string{"async", "async-close", "accepted-cas-reconnect", "subscription-discard"} {
		t.Run(mode, func(t *testing.T) {
			s, host := cTestHost(t)
			addTestVolume(t, s, "c-async", "hdd", 32<<20)
			b, _ := createProtocolBucket(t, s, "c-async")
			host.Start()
			defer host.Close()
			admin := s.cfg.Auth.BootstrapAdmin
			run(t, host.URL, admin.Username, admin.Password, client.ID(b.ID()).String(), mode)
		})
	}
	t.Run("async-progress", func(t *testing.T) {
		s, host := cTestHost(t)
		addTestVolume(t, s, "c-progress", "hdd", 32<<20)
		var managed *managedVolume
		s.mu.RLock()
		for _, m := range s.volumes {
			if m.config.Name == "c-progress" {
				managed = m
			}
		}
		s.mu.RUnlock()
		if managed == nil {
			t.Fatal("missing test volume")
		}
		identity := managed.store.Identity()
		if err := managed.store.Close(); err != nil {
			t.Fatal(err)
		}
		mem, err := volume.NewMemory(32 << 20)
		if err != nil {
			t.Fatal(err)
		}
		gate := &serverFlushGate{VolumeIO: mem}
		v, err := volume.Format(gate, volume.FormatOptions{Class: volume.HDD, ClusterID: identity.ClusterID, NodeID: identity.NodeID, VolumeID: identity.VolumeID})
		if err != nil {
			t.Fatal(err)
		}
		s.opMu.Lock()
		s.mu.Lock()
		managed.store = v
		s.mu.Unlock()
		err = s.installQuotaVolumeProtectionLocked(v)
		s.opMu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		b, _ := createProtocolBucket(t, s, "c-progress")
		raw, err := hex.DecodeString("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
		if err != nil {
			t.Fatal(err)
		}
		var oid volume.ObjectID
		copy(oid[:], raw)
		if _, err = b.Put(context.Background(), quotaPrincipal(t, s), oid, []byte("seed"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
		host.Start()
		defer host.Close()
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(release) }) }
		defer unblock()
		gate.mu.Lock()
		gate.entered, gate.release = entered, release
		gate.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, binary)
		a := s.cfg.Auth.BootstrapAdmin
		cmd.Env = append(os.Environ(), "STQR_TEST_URL="+host.URL, "STQR_TEST_USER="+a.Username, "STQR_TEST_PASSWORD="+a.Password, "STQR_TEST_BUCKET="+client.ID(b.ID()).String(), "STQR_TEST_MODE=async-progress")
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err = cmd.Start(); err != nil {
			t.Fatal(err)
		}
		seen := false
		scan := bufio.NewScanner(out)
		for scan.Scan() {
			if scan.Text() != "READ_BEFORE_FENCE" {
				continue
			}
			select {
			case <-entered:
				seen = true
			case <-ctx.Done():
			}
			unblock()
		}
		unblock()
		if err = cmd.Wait(); err != nil {
			t.Fatalf("C asynchronous progress: %v: %s", err, stderr.String())
		}
		if err = scan.Err(); err != nil {
			t.Fatal(err)
		}
		if !seen {
			t.Fatal("no read completion while physical fence blocked on original socket")
		}
	})
	t.Run("reuse", func(t *testing.T) {
		s, host := cTestHost(t)
		addTestVolume(t, s, "c-reuse", "hdd", 4<<20)
		b, _ := createProtocolBucket(t, s, "c-reuse")
		host.Start()
		defer host.Close()
		v := b.allVolumes()[0]
		baseline := v.Stats()
		admin := s.cfg.Auth.BootstrapAdmin
		run(t, host.URL, admin.Username, admin.Password, client.ID(b.ID()).String(), "reuse")
		stats := v.Stats()
		if stats.Objects != baseline.Objects+1 || stats.DataPhysical != baseline.DataPhysical+8192 {
			t.Fatalf("C overwrite/CAS/delete loops retained payload: before=%+v after=%+v", baseline, stats)
		}
		rawID, err := hex.DecodeString("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
		var oid client.ObjectID
		copy(oid[:], rawID)
		if err != nil {
			t.Fatal(err)
		}
		c, err := client.Dial(context.Background(), host.URL, admin.Username, admin.Password, client.ID(b.ID()), "fs")
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		got, _, err := c.Get(context.Background(), oid)
		if err != nil || !bytes.Equal(got, bytes.Repeat([]byte{0x9c}, 8192)) {
			t.Fatalf("Go could not read C client's final object: %d bytes, %v", len(got), err)
		}
		if err := v.Scrub(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("legacy-reconnect", func(t *testing.T) {
		upgrade := websocket.Upgrader{Subprotocols: []string{"stqr.v3"}}
		var connections, syncs atomic.Int32
		mark := client.CommitMark{Boot: client.ID{8}, Sequence: 7}
		host := cMockServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgrade.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			connections.Add(1)
			for {
				_, raw, err := conn.ReadMessage()
				if err != nil {
					return
				}
				m, err := client.DecodeMessage(raw)
				if err != nil {
					t.Error(err)
					return
				}
				result := client.Encoder{}
				includeMark := false
				switch m.Opcode {
				case client.Hello:
					result.U16(client.WireVersion)
					result.U64(client.CapabilityDurability)
					result.ID(client.ID{})
					result.ID(client.ID{})
					result.U64(0)
					result.U64(0)
				case client.ObjectAccepted:
					result.U64(5)
					result.U32(0)
					result.ID(client.ID{})
					result.U16(5)
					includeMark = true
				case client.BucketSync:
					d := client.Decoder{B: m.Body}
					d.ID()
					requested := client.CommitMark{Boot: d.ID(), Sequence: d.U64()}
					if d.Done() != nil || requested != mark {
						t.Error("wrong legacy SyncThrough target")
						return
					}
					result.B = mark.MarshalBinary()
					syncs.Add(1)
				default:
					t.Errorf("unexpected legacy opcode %x", m.Opcode)
					return
				}
				body := client.ResponseBody(200, result.B, "")
				if includeMark {
					e := client.Encoder{}
					e.V(200)
					h := client.Encoder{}
					h.V(1)
					h.V(client.DurabilityHeader)
					h.Blob(mark.MarshalBinary())
					e.Blob(h.B)
					e.B = append(e.B, result.B...)
					body = e.B
				}
				if conn.WriteMessage(websocket.BinaryMessage, client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: body})) != nil {
					return
				}
			}
		}))
		defer host.Close()
		run(t, host.URL, "user", "password", client.ID{1}.String(), "legacy-reconnect")
		if connections.Load() != 2 || syncs.Load() != 1 {
			t.Fatalf("legacy reconnect/fence: connections=%d syncs=%d", connections.Load(), syncs.Load())
		}
	})
	t.Run("independent-fence", func(t *testing.T) {
		upgrade := websocket.Upgrader{Subprotocols: []string{"stqr.v3"}}
		syncStarted, statSeen := make(chan struct{}), make(chan struct{})
		var syncOnce, statOnce sync.Once
		var sequence atomic.Uint64
		var connections atomic.Int32
		boot := client.ID{8}
		host := cMockServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c, err := upgrade.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer c.Close()
			connections.Add(1)
			for {
				_, raw, err := c.ReadMessage()
				if err != nil {
					return
				}
				m, err := client.DecodeMessage(raw)
				if err != nil {
					t.Error(err)
					return
				}
				result := client.Encoder{}
				var mark *client.CommitMark
				switch m.Opcode {
				case client.Hello:
					result.U16(client.WireVersion)
					result.U64(client.CapabilityDurability)
					result.ID(client.ID{})
					result.ID(client.ID{})
					result.U64(0)
					result.U64(0)
				case client.ObjectAccepted:
					result.U64(5)
					result.U32(0)
					result.ID(client.ID{})
					result.U16(5)
					value := client.CommitMark{Boot: boot, Sequence: sequence.Add(1)}
					mark = &value
				case 0x0107:
					select {
					case <-syncStarted:
					case <-time.After(3 * time.Second):
						t.Error("no independent fence connection")
						return
					}
					statOnce.Do(func() { close(statSeen) })
					result.U64(5)
					result.U32(0)
					result.ID(client.ID{})
					result.U16(5)
				case client.BucketSync:
					d := client.Decoder{B: m.Body}
					d.ID()
					requested := client.CommitMark{Boot: d.ID(), Sequence: d.U64()}
					if d.Done() != nil || requested.Boot != boot || requested.Sequence == 0 {
						t.Error("invalid fence target")
						return
					}
					syncOnce.Do(func() { close(syncStarted) })
					select {
					case <-statSeen:
					case <-time.After(3 * time.Second):
						t.Error("fence blocked ordinary object traffic")
						return
					}
					// Returning exactly the requested prefix tests that applying an older
					// fence preserves newer accepted writes on the original session.
					result.B = requested.MarshalBinary()
				default:
					t.Errorf("unexpected opcode %x", m.Opcode)
					return
				}
				body := client.ResponseBody(200, result.B, "")
				if mark != nil {
					e := client.Encoder{}
					e.V(200)
					h := client.Encoder{}
					h.V(1)
					h.V(client.DurabilityHeader)
					h.Blob(mark.MarshalBinary())
					e.Blob(h.B)
					e.B = append(e.B, result.B...)
					body = e.B
				}
				if err = c.WriteMessage(websocket.BinaryMessage, client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: body})); err != nil {
					return
				}
			}
		}))
		defer host.Close()
		run(t, host.URL, "fixture", "fixture-password", client.ID{1}.String(), "fence")
		if got := connections.Load(); got != 5 {
			t.Fatalf("fences reauthenticated instead of reusing the control session: %d connections", got)
		}
	})
	for _, mode := range []string{"transient", "unavailable", "transient-stream"} {
		t.Run(mode, func(t *testing.T) {
			upgrade := websocket.Upgrader{Subprotocols: []string{"stqr.v3"}}
			var requests int
			done := make(chan struct{})
			var first client.Message
			host := cMockServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(done)
				c, err := upgrade.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer c.Close()
				_, raw, err := c.ReadMessage()
				if err != nil {
					return
				}
				m, err := client.DecodeMessage(raw)
				if err != nil {
					return
				}
				hello := client.Encoder{}
				hello.U16(client.WireVersion)
				hello.U64(0)
				hello.ID(client.ID{})
				hello.ID(client.ID{})
				hello.U64(0)
				hello.U64(0)
				c.WriteMessage(websocket.BinaryMessage, client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: client.ResponseBody(200, hello.B, "")}))
				for {
					_, raw, err = c.ReadMessage()
					if err != nil {
						return
					}
					m, err = client.DecodeMessage(raw)
					if err != nil {
						return
					}
					// Consume and verify the complete streamed body before
					// rejecting it. A retry must replay the exact payload and ID.
					if mode == "transient-stream" {
						var offset uint64
						for {
							_, raw, err = c.ReadMessage()
							if err != nil {
								t.Error(err)
								return
							}
							frame, err := client.DecodeMessage(raw)
							if err != nil {
								t.Error(err)
								return
							}
							d := client.Decoder{B: frame.Body}
							if d.ID() != m.ID {
								t.Error("upload retry changed parent ID")
								return
							}
							if frame.Kind == client.Continuation && frame.Opcode == m.Opcode {
								size, at, data := d.U64(), d.U64(), d.Blob()
								if d.Done() != nil || size != (2<<20)+17 || at != offset || len(data) == 0 || uint64(len(data)) > size-offset {
									t.Error("invalid replayed body")
									return
								}
								offset += uint64(len(data))
								if offset == size {
									break
								}
							} else {
								t.Error("unexpected upload frame", frame.Opcode)
								return
							}
						}
					}
					if requests == 0 {
						first = m
					} else if m.ID != first.ID || m.Opcode != first.Opcode || !bytes.Equal(m.Body, first.Body) {
						t.Error("retry changed operation or identity")
						return
					}
					requests++
					status := 503
					var result []byte
					if strings.HasPrefix(mode, "transient") && requests == 4 {
						status = 200
						e := client.Encoder{}
						length := uint64(5)
						if mode == "transient-stream" {
							length = (2 << 20) + 17
						}
						e.U64(length)
						e.U32(0)
						e.ID(client.ID{})
						e.U16(5)
						result = e.B
					}
					if err = c.WriteMessage(websocket.BinaryMessage, client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: client.ResponseBody(status, result, "waiting for bucket growth credits")})); err != nil {
						return
					}
				}
			}))
			defer host.Close()
			start := time.Now()
			run(t, host.URL, "user", "password", client.ID{1}.String(), mode)
			<-done
			if strings.HasPrefix(mode, "transient") && requests != 4 {
				t.Fatalf("requests=%d", requests)
			}
			if mode == "unavailable" && (requests < 2 || time.Since(start) < 3*time.Second || time.Since(start) > 6*time.Second) {
				t.Fatalf("unbounded/busy retry: requests=%d elapsed=%s", requests, time.Since(start))
			}
		})
	}
	t.Run("cluster-routing", func(t *testing.T) {
		source, target := startAutomaticDaemonPair(t, false)
		local := addTestVolume(t, source.node, "c-routing", "hdd", 16<<20)
		remote := addTestVolume(t, target.node, "c-routing", "hdd", 16<<20)
		bucket, _ := createProtocolBucket(t, source.node, "c-routing")
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		admin := source.node.cfg.Auth.BootstrapAdmin
		c, err := client.Dial(ctx, source.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(bucket.ID()), "fs")
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range []client.ObjectID{{1}, {0x81}} {
			if _, err = c.Put(ctx, id, []byte("old"), client.PutOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		c.Close()
		before, _ := source.node.routingPatch(bucket.ID(), volume.ObjectID{0x81})
		if before.Entries[0].Locations[0].Node == target.node.control.ledger.node {
			source, target = target, source
			remote = local
		}
		_, moving, err := client.SplitRange(before.Entries[0])
		if err != nil {
			t.Fatal(err)
		}
		targetVolume, _ := parseID(remote.VolumeID)
		plan, err := planRangeMove(before, moving, target.node.control.ledger.node, targetVolume, uint8(volume.HDD), 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		splitNext(t, plan, source, target)
		if err = source.node.scopes.move(ctx, plan); err != nil {
			t.Fatal(err)
		}
		run(t, source.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(bucket.ID()).String(), "routing")
	})
	for _, mode := range []string{"disconnect", "disconnect-stream", "length", "malformed", "wrong-id", "varint", "text", "subscription-length"} {
		t.Run(mode, func(t *testing.T) {
			upgrade := websocket.Upgrader{Subprotocols: []string{"stqr.v3"}}
			host := cMockServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, err := upgrade.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer c.Close()
				_, raw, err := c.ReadMessage()
				if err != nil {
					return
				}
				m, err := client.DecodeMessage(raw)
				if err != nil {
					return
				}
				hello := client.Encoder{}
				hello.U16(client.WireVersion)
				hello.U64(0)
				hello.ID(client.ID{})
				hello.ID(client.ID{})
				hello.U64(0)
				hello.U64(0)
				c.WriteMessage(websocket.BinaryMessage, client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: client.ResponseBody(200, hello.B, "")}))
				_, raw, err = c.ReadMessage()
				if err != nil {
					return
				}
				m, err = client.DecodeMessage(raw)
				if err != nil || mode == "disconnect" {
					return
				}
				if mode == "subscription-length" {
					update := client.ObjectUpdate{Subscription: client.NewRequestID(), Cursor: 1, Parts: 1, Data: []byte("x"), NewLength: 1}
					body, _ := update.MarshalBinary()
					body = body[:len(body)-1]
					c.WriteMessage(websocket.BinaryMessage, client.EncodeMessage(client.Message{Kind: client.Push, Opcode: client.ObjectUpdateMessage, Body: body}))
					return
				}
				if mode == "wrong-id" {
					m.ID[0] ^= 1
					c.WriteMessage(websocket.BinaryMessage, client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: client.ResponseBody(404, nil, "")}))
					return
				}
				if mode == "varint" {
					c.WriteMessage(websocket.BinaryMessage, client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: []byte{0xc8, 0x81, 0x00, 0x01, 0x00}}))
					return
				}
				if mode == "text" {
					c.WriteMessage(websocket.TextMessage, []byte("invalid"))
					return
				}
				if mode == "malformed" {
					c.WriteMessage(websocket.BinaryMessage, []byte{1, 2, 3})
					return
				}
				result := client.Encoder{}
				result.U64(1)
				result.U32(0)
				result.ID(client.ID{})
				result.U16(client.WireVersion)
				result.U8(0)
				result.U64(2)
				result.Blob([]byte("x"))
				c.WriteMessage(websocket.BinaryMessage, client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: client.ResponseBody(200, result.B, "")}))
			}))
			defer host.Close()
			clientMode := mode
			if mode == "wrong-id" || mode == "varint" || mode == "text" {
				clientMode = "malformed"
			}
			run(t, host.URL, "test", "test", "0123456789abcdef0123456789abcdef", clientMode)
		})
	}
}

// Drop a committed reply to check replay identity against a real server.
func lostMutationProxy(t *testing.T, s *Server, proxy *httptest.Server, opcode uint16, status uint64, losses int32, keepOpen bool) (*atomic.Int32, *atomic.Int32) {
	backend := httptest.NewServer(s.Handler())
	t.Cleanup(backend.Close)
	attempts, dropped := new(atomic.Int32), new(atomic.Int32)
	var original atomic.Pointer[client.ID]
	proxy.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !websocket.IsWebSocketUpgrade(r) {
			s.Handler().ServeHTTP(w, r)
			return
		}
		header := r.Header.Clone()
		for _, name := range []string{"Connection", "Upgrade", "Sec-WebSocket-Version", "Sec-WebSocket-Key", "Sec-WebSocket-Protocol", "Sec-WebSocket-Extensions"} {
			header.Del(name)
		}
		upstream, response, err := (&websocket.Dialer{Subprotocols: []string{"stqr.v3"}}).Dial("ws"+strings.TrimPrefix(backend.URL, "http")+r.URL.RequestURI(), header)
		if err != nil {
			if response != nil {
				response.Body.Close()
			}
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer upstream.Close()
		canonical := http.Header{}
		if id := response.Header.Get(client.BucketHeader); id != "" {
			canonical.Set(client.BucketHeader, id)
		}
		downstream, err := (&websocket.Upgrader{Subprotocols: []string{"stqr.v3"}}).Upgrade(w, r, canonical)
		if err != nil {
			return
		}
		defer downstream.Close()
		done := make(chan struct{})
		go func() {
			defer close(done)
			defer downstream.Close()
			for {
				kind, raw, readErr := upstream.ReadMessage()
				if readErr != nil {
					return
				}
				if kind == websocket.BinaryMessage {
					m, decodeErr := client.DecodeMessage(raw)
					if decodeErr == nil && m.Kind == client.Response && m.Opcode == opcode && (&client.Decoder{B: m.Body}).V() == status && dropped.Load() < losses {
						dropped.Add(1)
						if !keepOpen {
							return
						}
						continue // Let the encrypted request time out.
					}
				}
				if downstream.WriteMessage(kind, raw) != nil {
					return
				}
			}
		}()
		for {
			kind, raw, readErr := downstream.ReadMessage()
			if readErr != nil {
				upstream.Close()
				<-done
				return
			}
			if kind == websocket.BinaryMessage {
				m, decodeErr := client.DecodeMessage(raw)
				if decodeErr == nil && m.Kind == client.Request && m.Opcode == opcode {
					if !original.CompareAndSwap(nil, &m.ID) && *original.Load() != m.ID {
						t.Error("mutation ID changed on replay")
					}
					attempts.Add(1)
				}
			}
			if upstream.WriteMessage(kind, raw) != nil {
				<-done
				return
			}
		}
	})
	proxy.Start()
	return attempts, dropped
}
