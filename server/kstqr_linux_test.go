// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// The module is never loaded into the host. The VM uses only a disposable server.
func TestKSTQRVirtualMachine(t *testing.T) {
	if os.Getenv("STQR_TEST_KERNEL") != "1" {
		t.Skip("set STQR_TEST_KERNEL=1 and STQR_KERNEL_IMAGE to run isolated kernel tests")
	}
	// Focused scripts replace the same init section; combining them cannot
	// represent a valid test and must fail before starting a guest.
	selectedMode := ""
	for _, mode := range []string{"ADAPTIVE", "DAMAGED", "ENCRYPTED", "EDIT_RETRY", "PLAIN_BIND", "CACHE_NEGATIVE", "POSTRESTART_PIN", "ASYNC_UNPIN", "SHARED_PINS", "CACHE_REOPEN", "DIRECTORY_CACHE", "INOTIFY", "BENCHMARK", "WRITE_BENCHMARK", "READ_WINDOW", "UDP_GET", "LOOP", "RESTART_ONLY", "OVERLAY", "OVERLAY_PROOF", "OUTAGE", "CACHE_RETENTION", "REFERENCE_LIMIT"} {
		if os.Getenv("STQR_KERNEL_"+mode) == "1" {
			if selectedMode != "" {
				t.Fatalf("incompatible kernel fixture modes %s and %s; run them separately", selectedMode, mode)
			}
			selectedMode = mode
		}
	}
	image := os.Getenv("STQR_KERNEL_IMAGE")
	if image == "" {
		t.Fatal("STQR_KERNEL_IMAGE is required")
	}
	// Durable reference coordination and repeated overwrite probes add RPCs to
	// the complete VM suite; keep a bounded budget for loaded CI hosts.
	ctx, cancel := context.WithTimeout(context.Background(), 480*time.Second)
	defer cancel()
	sourceRoot := os.Getenv("STQR_KERNEL_SOURCE_ROOT")
	if sourceRoot == "" {
		sourceRoot = "../kernel/kstqr"
	}
	root, err := filepath.Abs(sourceRoot)
	if err != nil {
		t.Fatal(err)
	}
	run := func(name string, args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, name, args...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v\n%s", name, err, out)
		}
	}
	makeArgs := []string{"-C", root, "-j2"}
	if kdir := os.Getenv("STQR_KERNEL_HEADERS"); kdir != "" {
		makeArgs = append(makeArgs, "KDIR="+kdir)
	}
	run("make", makeArgs...)
	initrdRoot := t.TempDir()
	for _, dir := range []string{"bin", "dev", "proc", "sys", "mnt", "readonly", "other", "fresh", "tmp"} {
		if err := os.Mkdir(filepath.Join(initrdRoot, dir), 0755); err != nil {
			t.Fatal(err)
		}
	}
	copyFile := func(from, to string, mode os.FileMode) {
		t.Helper()
		data, err := os.ReadFile(from)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(initrdRoot, to), data, mode); err != nil {
			t.Fatal(err)
		}
	}
	busybox, err := exec.LookPath("busybox")
	if err != nil {
		t.Fatal(err)
	}
	copyFile(busybox, "bin/busybox", 0755)
	if err := os.Symlink("busybox", filepath.Join(initrdRoot, "bin/sh")); err != nil {
		t.Fatal(err)
	}
	module := os.Getenv("STQR_KERNEL_MODULE")
	if module == "" {
		module = filepath.Join(root, "kstqr.ko")
	}
	copyFile(module, "kstqr.ko", 0600)
	var preload strings.Builder
	for i, dependency := range filepath.SplitList(os.Getenv("STQR_KERNEL_PRELOAD_MODULE")) {
		name := fmt.Sprintf("preload%d.ko", i)
		copyFile(dependency, name, 0600)
		fmt.Fprintf(&preload, "insmod /%s\n", name)
	}
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "mount.kstqr"), filepath.Join(root, "mount.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "smoke"), filepath.Join(root, "tests/smoke.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "reference-limit"), filepath.Join(root, "tests/reference_limit.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "sandbox"), filepath.Join(root, "tests/sandbox.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "signal-rpc"), filepath.Join(root, "tests/signals.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "statfs-async"), filepath.Join(root, "tests/statfs_async.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "coherence"), filepath.Join(root, "tests/coherence.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "cache-capacity"), filepath.Join(root, "tests/cache_capacity.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "throughput"), filepath.Join(root, "tests/throughput.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "cache-reopen"), filepath.Join(root, "tests/cache_reopen.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "directory-cache"), filepath.Join(root, "tests/directory_cache.c"))
	if selectedMode == "INOTIFY" {
		run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "inotify"), filepath.Join(root, "tests/inotify.c"))
	}
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "read-window"), filepath.Join(root, "tests/read_window.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "async-unpin"), filepath.Join(root, "tests/async_unpin.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "shared-pins"), filepath.Join(root, "tests/shared_pins.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "postrestart-pin"), filepath.Join(root, "tests/postrestart_pin.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "writeback"), filepath.Join(root, "tests/writeback.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "buffered-write"), filepath.Join(root, "tests/buffered.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "edit-retry"), filepath.Join(root, "tests/edit_retry.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "crash-reconnect"), filepath.Join(root, "tests/crash_reconnect.c"))
	run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "mmap-test"), filepath.Join(root, "tests/mmap.c"), "-lsqlite3", "-lm", "-ldl", "-lpthread")
	s := storageTestServer(t)
	adaptive := os.Getenv("STQR_KERNEL_ADAPTIVE") == "1"
	if adaptive {
		run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "adaptive"), filepath.Join(root, "tests/adaptive.c"))
	}
	addTestVolume(t, s, "kernel-vm", "hdd", 192<<20)
	b, _ := createProtocolBucket(t, s, "kernel-vm")
	empty, _ := createProtocolBucket(t, s, "kernel-empty")
	corrupt, _ := createProtocolBucket(t, s, "kernel-corrupt")
	user := bucketProtocolUser(t, s)
	grant := client.Encoder{}
	grant.ID(client.ID(b.ID()))
	uid, _ := parseID(user.ID)
	grant.ID(client.ID(uid))
	grant.U32(uint32(BucketRead))
	if _, status, _ := adminBucketMessage(t, s, client.BucketGrant, grant.B); status != 200 {
		t.Fatal(status)
	}
	admin := s.cfg.Auth.BootstrapAdmin
	handler := s.Handler()
	current := s
	checkpointImages := map[string][]byte{}
	var checkpointMu sync.Mutex
	// A real restart closes the listener. This fixture keeps its HTTP
	// listener alive, so keep new handshakes off the closed server while
	// restoring the checkpoint. Never hold the gate for a live WebSocket.
	activeServer := func() *Server {
		checkpointMu.Lock()
		defer checkpointMu.Unlock()
		return current
	}
	var subscriptionFS *client.Filesystem
	var onlineObjects []client.ObjectID
	var onlineGet func(context.Context, client.ObjectID) error
	var checkReference func(context.Context, bool) error
	var countReferences func(context.Context) (int, error)
	var nativeOverlay atomic.Pointer[client.OverlayFilesystem]
	var overlayProofClient atomic.Pointer[client.Client]
	writebackFault := &kernelWritebackFault{}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		activeServer().Handler().ServeHTTP(w, r)
	}))
	defer upstream.Close()
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/__kstqr_test/statfs/") {
			writebackFault.statfs.control(w, r)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/__kstqr_test/edit-retry/") {
			parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/__kstqr_test/edit-retry/"), "/")
			if len(parts) != 2 {
				http.NotFound(w, r)
				return
			}
			switch parts[1] {
			case "begin":
				writebackFault.editRetry.begin(parts[0])
			case "seen":
				if !writebackFault.editRetry.held() {
					http.Error(w, "payload reply not held", 409)
				}
			case "release":
				if err := writebackFault.editRetry.release(); err != nil {
					http.Error(w, err.Error(), 500)
				}
			case "verify":
				if err := writebackFault.editRetry.verify(parts[0]); err != nil {
					t.Log(err)
					http.Error(w, err.Error(), 500)
				}
			default:
				http.NotFound(w, r)
			}
			return
		}
		if r.URL.Path == "/__kstqr_test/read-failure/start" {
			writebackFault.ranges.beginFailure()
			return
		}
		if r.URL.Path == "/__kstqr_test/read-failure/verify" {
			if n, err := writebackFault.ranges.verifyFailure(); err != nil {
				http.Error(w, err.Error(), 500)
			} else {
				fmt.Fprintf(w, "KSTQR_READ_FAILURE_DRAIN_PASS replies=%d\n", n)
			}
			return
		}
		if r.URL.Path == "/api/ws" {
			writebackFault.proxy(w, r, upstream.URL)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/__kstqr_test/unpin-") {
			var e error
			switch strings.TrimPrefix(r.URL.Path, "/__kstqr_test/unpin-") {
			case "metadata-begin":
				writebackFault.unpin.beginMetadata()
			case "metadata-seen":
				if !writebackFault.unpin.sawMetadata() {
					e = errors.New("metadata GET not held")
				}
			case "restart-renewed":
				n, err := writebackFault.unpin.verifyRestartRenewal()
				if err != nil {
					http.Error(w, err.Error(), 409)
				} else {
					fmt.Fprintf(w, "KSTQR_POSTRESTART_PIN_RENEW_PASS requests=%d tokens=1\n", n)
				}
				return
			case "print-count":
				n, err := countReferences(r.Context())
				if err != nil {
					http.Error(w, err.Error(), 500)
				} else {
					t.Logf("POSTRESTART_OPEN_REAL_PIN_COUNT=%d", n)
					fmt.Fprintf(w, "POSTRESTART_OPEN_REAL_PIN_COUNT=%d\n", n)
				}
				return
			case "begin":
				writebackFault.unpin.begin()
			case "seen":
				if !writebackFault.unpin.observed() {
					e = errors.New("UNPIN not held")
				} else {
					e = checkReference(r.Context(), true)
				}
			case "drop":
				e = writebackFault.unpin.end(true)
			case "release":
				e = writebackFault.unpin.end(false)
			case "renewed":
				n, tokens, err := writebackFault.unpin.verifyRenewal()
				if err != nil {
					http.Error(w, err.Error(), 409)
				} else {
					fmt.Fprintf(w, "KSTQR_SHARED_PIN_RENEW_PASS requests=%d tokens=%d\n", n, tokens)
				}
				return
			case "one", "two":
				n, err := countReferences(r.Context())
				e = err
				want := 1
				if strings.HasSuffix(r.URL.Path, "two") {
					want = 2
				}
				if e == nil && n != want {
					e = fmt.Errorf("wanted %d reference tokens, got %d", want, n)
					t.Logf("POSTRESTART_COUNT_ORACLE: %v", e)
				}
			case "retired":
				e = checkReference(r.Context(), false)
			default:
				http.NotFound(w, r)
				return
			}
			if e != nil {
				http.Error(w, e.Error(), 409)
			} else {
				w.WriteHeader(200)
			}
			return
		}
		if r.URL.Path == "/__kstqr_test/read-prune" {
			n, e := writebackFault.ranges.verifyIndexes()
			if e != nil {
				t.Logf("index-pruning oracle rejected %d of 64 visited child indexes: %v", n, e)
				http.Error(w, fmt.Sprintf("%s: %d of 64 branches", e, n), 500)
			} else {
				fmt.Fprintf(w, "KSTQR_READ_PRUNE_PASS visited=%d total=64\n", n)
			}
			return
		}
		if r.URL.Path == "/__kstqr_test/read-window" {
			if err := writebackFault.ranges.verify(); err != nil {
				http.Error(w, err.Error(), 500)
			} else {
				w.WriteHeader(200)
			}
			return
		}
		if strings.HasPrefix(r.URL.Path, "/__kstqr_test/writeback-") {
			var err error
			switch strings.TrimPrefix(r.URL.Path, "/__kstqr_test/writeback-") {
			case "fail":
				writebackFault.begin()
			case "retry":
				err = writebackFault.end()
			case "verified":
				err = writebackFault.verify()
			default:
				http.NotFound(w, r)
				return
			}
			if err != nil {
				http.Error(w, err.Error(), 500)
			} else {
				w.WriteHeader(200)
			}
			return
		}
		if r.URL.Path == "/__kstqr_test/online-retained" || r.URL.Path == "/__kstqr_test/online-reclaimed" {
			if onlineGet == nil || len(onlineObjects) != 3 {
				http.Error(w, "reclamation fixture missing", 500)
				return
			}
			retained := strings.HasSuffix(r.URL.Path, "retained")
			if retained {
				time.Sleep(1200 * time.Millisecond) // Let the writer's collector observe the readonly pin.
			}
			deadline := time.Now().Add(5 * time.Second)
			for {
				matched := true
				for _, id := range onlineObjects {
					err := onlineGet(r.Context(), id)
					if retained && err != nil || !retained && !errors.Is(err, client.ErrNotFound) {
						matched = false
					}
				}
				if matched {
					w.WriteHeader(200)
					return
				}
				if retained || time.Now().After(deadline) {
					http.Error(w, "online inode/data/index lifetime mismatch", 500)
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
		}
		if r.URL.Path == "/__kstqr_test/overlay-proof/replace" {
			c := overlayProofClient.Load()
			if c == nil {
				http.Error(w, "proof fixture not ready", 503)
				return
			}
			raw, _, err := c.Get(r.Context(), client.FilesystemRootID())
			if err == nil {
				_, err = c.Put(r.Context(), client.FilesystemRootID(), raw, client.PutOptions{})
			}
			if err == nil {
				err = c.Sync(r.Context())
			}
			if err != nil {
				http.Error(w, err.Error(), 500)
			} else {
				fmt.Fprintln(w, "identical overlay root replaced")
			}
			return
		}
		if r.URL.Path == "/__kstqr_test/overlay-proof/reconnect" {
			c := overlayProofClient.Load()
			if c == nil {
				http.Error(w, "proof fixture not ready", 503)
				return
			}
			closed := 0
			s.wsMu.Lock()
			for ws := range s.sockets {
				if ws.principal.User.ID == user.ID && ws.authorization != nil && ws.authorization.bucket != nil && ws.authorization.bucket.ID() == volume.ID(c.BucketID()) {
					ws.close()
					closed++
				}
			}
			s.wsMu.Unlock()
			if closed == 0 {
				http.Error(w, "no guest subscription connection closed", 500)
				return
			}
			fmt.Fprintf(w, "disconnected %d guest sessions\n", closed)
			return
		}
		if r.URL.Path == "/__kstqr_test/native-directory" {
			dir, err := subscriptionFS.Lookup(r.Context(), client.FilesystemRootID(), "live-directory")
			mode := uint32(0700)
			if err == nil {
				_, err = subscriptionFS.SetAttributes(r.Context(), dir.ID, client.FSAttributes{Mode: &mode})
			}
			if err == nil {
				_, err = subscriptionFS.Create(r.Context(), dir.ID, "new-from-go", 0600, 0, 0, false)
			}
			if err != nil {
				http.Error(w, err.Error(), 500)
			} else {
				w.WriteHeader(200)
			}
			return
		}
		if r.URL.Path == "/__kstqr_test/native-upper" || r.URL.Path == "/__kstqr_test/native-lower" {
			var err error
			if strings.HasSuffix(r.URL.Path, "upper") {
				o := nativeOverlay.Load()
				if o == nil {
					http.Error(w, "overlay not ready", 503)
					return
				}
				file, e := o.Lookup(r.Context(), client.FilesystemRootID(), "go-created")
				err = e
				if err == nil {
					_, err = o.WriteAt(r.Context(), file.ID, []byte("new-go!"), 0)
				}
				if err == nil {
					_, err = o.Create(r.Context(), client.FilesystemRootID(), "external", 0600, 0, 0, false)
				}
			} else {
				file, e := subscriptionFS.Lookup(r.Context(), client.FilesystemRootID(), "allowed")
				err = e
				if err == nil {
					_, err = subscriptionFS.WriteAt(r.Context(), file.ID, []byte("lower-live"), 0)
				}
			}
			if err != nil {
				http.Error(w, err.Error(), 500)
			} else {
				w.WriteHeader(200)
			}
			return
		}

		if r.URL.Path == "/__kstqr_test/restart-on-cas" {
			// Restart only after the backend has processed a real CAS. Do
			// not forward its reply to the guest on the old connection.
			h := r.Context().Value(http.ServerContextKey).(*http.Server).Handler
			restart := func() {
				result := httptest.NewRecorder()
				h.ServeHTTP(result, httptest.NewRequest("GET", "/__kstqr_test/restart-checkpoint-image", nil))
				if result.Code != http.StatusOK {
					t.Errorf("restart during CAS: %s", result.Body.String())
				}
			}
			writebackFault.restartOnCAS.Store(&restart)
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path == "/__kstqr_test/checkpoint-image" {
			checkpointMu.Lock()
			defer checkpointMu.Unlock()
			s.mu.RLock()
			stores := []*volume.Volume{}
			for _, v := range s.volumes {
				stores = append(stores, v.store)
			}
			s.mu.RUnlock()
			for _, v := range stores {
				path := v.Name()
				h, err := v.Open(false)
				if err != nil {
					t.Logf("checkpoint handler %s failed: %v", r.URL.Path, err)
					http.Error(w, err.Error(), 500)
					return
				}
				data, err := os.ReadFile(path)
				h.Close()
				if err != nil {
					t.Logf("checkpoint handler %s failed: %v", r.URL.Path, err)
					http.Error(w, err.Error(), 500)
					return
				}
				checkpointImages[path] = data
			}
			w.WriteHeader(200)
			return
		}
		if r.URL.Path == "/__kstqr_test/restart-checkpoint-image" {
			checkpointMu.Lock()
			defer checkpointMu.Unlock()
			if len(checkpointImages) == 0 {
				http.Error(w, "checkpoint image missing", 500)
				return
			}
			if err := s.Close(); err != nil {
				t.Logf("checkpoint handler %s failed: %v", r.URL.Path, err)
				http.Error(w, err.Error(), 500)
				return
			}
			// Restore the earlier durable image to model loss of the unconfirmed
			// tail. Volume crash-at-every-step tests separately validate real WAL
			// recovery. Only this test's closed, disposable data files are touched.
			for path, data := range checkpointImages {
				if err := os.WriteFile(path, data, 0600); err != nil {
					t.Logf("checkpoint handler %s failed: %v", r.URL.Path, err)
					http.Error(w, err.Error(), 500)
					return
				}
			}
			restarted, err := openTestNode(Options{ConfigPath: s.configPath})
			if err != nil {
				t.Logf("checkpoint handler %s failed: %v", r.URL.Path, err)
				http.Error(w, err.Error(), 500)
				return
			}
			t.Cleanup(func() { restarted.Close() })
			current = restarted
			w.WriteHeader(200)
			return
		}
		if r.URL.Path == "/__kstqr_test/io-stats" {
			s.mu.RLock()
			stores := []*volume.Volume{}
			for _, v := range s.volumes {
				stores = append(stores, v.store)
			}
			s.mu.RUnlock()
			total := volume.IOStats{}
			for _, v := range stores {
				io := v.IOStats()
				total.SyncOps += io.SyncOps
				total.WriteBytes += io.WriteBytes
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(total)
			return
		}
		if r.URL.Path == "/__kstqr_test/lock" || r.URL.Path == "/__kstqr_test/unlock" {
			body := client.Encoder{}
			body.ID(client.ID(b.ID()))
			body.Bool(r.URL.Path == "/__kstqr_test/lock")
			message := client.Message{Kind: client.Request, Opcode: client.BucketLock, ID: client.NewRequestID(), Body: body.B}
			req := httptest.NewRequest(http.MethodPost, "http://localhost/api/message", bytes.NewReader(client.EncodeMessage(message)))
			req.RemoteAddr = "127.0.0.1:12345"
			req.Header = testAuthHeaders(t, s, admin.Username, admin.Password)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, req)
			w.WriteHeader(response.Code)
			return
		}
		if r.URL.Path == "/__kstqr_test/subscription-reconnect" || r.URL.Path == "/__kstqr_test/subscription-resync" {
			if strings.HasSuffix(r.URL.Path, "reconnect") {
				s.objectSubscriptions.mu.Lock()
				sockets := make([]*wsSession, 0, len(s.objectSubscriptions.sessions))
				for ws := range s.objectSubscriptions.sessions {
					sockets = append(sockets, ws)
				}
				s.objectSubscriptions.mu.Unlock()
				for _, ws := range sockets {
					ws.close()
				}
			} else {
				s.objectSubscriptions.resyncWhere(func(volume.Key) bool { return true })
			}
			// Allow the guest to refault an old page before the new write. The
			// reconnect path must discard those temporarily uncovered pages.
			time.Sleep(50 * time.Millisecond)
			text := "again!"
			if strings.HasSuffix(r.URL.Path, "resync") {
				text = "resync"
			}
			file, err := subscriptionFS.Lookup(r.Context(), client.FilesystemRootID(), "subscription.txt")
			if err == nil {
				_, err = subscriptionFS.WriteAt(r.Context(), file.ID, []byte(text), 0)
			}
			if err != nil {
				http.Error(w, err.Error(), 500)
			} else {
				w.WriteHeader(200)
			}
			return
		}
		if strings.HasPrefix(r.URL.Path, "/__kstqr_test/buffered-coherence/") {
			file, err := subscriptionFS.Lookup(r.Context(), client.FilesystemRootID(), "buffered-coherence")
			if err == nil {
				switch strings.TrimPrefix(r.URL.Path, "/__kstqr_test/buffered-coherence/") {
				case "attributes":
					mode := uint32(0640)
					_, err = subscriptionFS.SetAttributes(r.Context(), file.ID, client.FSAttributes{Mode: &mode})
				case "append":
					_, err = subscriptionFS.Append(r.Context(), file.ID, []byte("REMOTE"))
				case "truncate":
					_, err = subscriptionFS.Truncate(r.Context(), file.ID, 0)
				default:
					err = errors.New("unknown buffered coherence action")
				}
			}
			if err != nil {
				http.Error(w, err.Error(), 500)
			}
			return
		}
		if r.URL.Path == "/__kstqr_test/subscription-update" || r.URL.Path == "/__kstqr_test/subscription-delete" {
			file, err := subscriptionFS.Lookup(r.Context(), client.FilesystemRootID(), "subscription.txt")
			if err == nil && r.URL.Path == "/__kstqr_test/subscription-update" {
				_, err = subscriptionFS.WriteAt(r.Context(), file.ID, []byte("after!"), 0)
				mode := uint32(0600)
				if err == nil {
					_, err = subscriptionFS.SetAttributes(r.Context(), file.ID, client.FSAttributes{Mode: &mode})
				}
				if err == nil {
					_, err = subscriptionFS.Create(r.Context(), client.FilesystemRootID(), "subscription-created", 0644, 0, 0, false)
				}
			} else if err == nil {
				err = subscriptionFS.Unlink(r.Context(), client.FilesystemRootID(), "subscription.txt")
			}
			if err != nil {
				http.Error(w, err.Error(), 500)
			} else {
				w.WriteHeader(200)
			}
			return
		}
		activeServer().Handler().ServeHTTP(w, r)
	}))
	defer host.Close()
	conn, err := client.Dial(ctx, host.URL, admin.Username, admin.Password, client.ID(b.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	corruptConn, err := client.Dial(ctx, host.URL, admin.Username, admin.Password, client.ID(corrupt.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	bad := client.Encoder{B: []byte("STFS")}
	bad.U16(5)
	bad.U8(2)
	bad.U32(0755)
	bad.U32(0)
	bad.U32(0)
	bad.U64(1)
	bad.U64(14)
	bad.U8(0)
	dir := client.Encoder{B: []byte("STDR")}
	dir.U16(1)
	dir.U64(0)
	bad.Blob(dir.B)
	bad.Bool(false)
	bad.Text("")
	bad.U64(1)
	bad.U64(1)
	bad.U32(0)
	bad.U32(0)
	// A live directory with zero links is corrupt; --init must not repair it
	// by silently overwriting the existing root.
	malformed := bad.B
	if _, err = corruptConn.Put(ctx, client.FilesystemRootID(), malformed, client.PutOptions{RequestID: client.NewRequestID()}); err != nil {
		t.Fatal(err)
	}
	corruptConn.Close()
	fs, err := client.OpenFilesystem(ctx, conn, client.FSOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	reopenFile, e := fs.Create(ctx, client.FilesystemRootID(), "cache-reopen", 0644, 0, 0, false)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = fs.WriteAt(ctx, reopenFile.ID, bytes.Repeat([]byte("R"), 1<<20), 0); e != nil {
		t.Fatal(e)
	}
	// Seed a valid, immutable STFS/STIX file with many independent leaves
	// inside one page-cache window. Holes and nonzero payload offsets exercise
	// placement-independent slice addressing, not only dense whole objects.
	windowFile, e := fs.Create(ctx, client.FilesystemRootID(), "read-window", 0644, 0, 0, false)
	if e != nil {
		t.Fatal(e)
	}
	index := client.Encoder{B: []byte("STIX")}
	index.U16(1)
	index.U32(64)
	var windowLeaves []client.ObjectID
	for i := 0; i < 64; i++ {
		var leaf client.ObjectID
		if i%8 != 7 {
			leaf = sha256.Sum256([]byte(fmt.Sprintf("native-window-leaf-%d", i)))
			if _, e = conn.Put(ctx, leaf, bytes.Repeat([]byte{byte(i + 1)}, 16384+13), client.PutOptions{}); e != nil {
				t.Fatal(e)
			}
			windowLeaves = append(windowLeaves, leaf)
		}
		index.U64(16384)
		index.B = append(index.B, leaf[:]...)
		if leaf == (client.ObjectID{}) {
			index.U32(0)
		} else {
			index.U32(13)
		}
	}
	indexID := client.ObjectID(sha256.Sum256(index.B))
	if _, e = conn.Put(ctx, indexID, index.B, client.PutOptions{}); e != nil {
		t.Fatal(e)
	}
	node := client.Encoder{B: []byte("STFS")}
	node.U16(1)
	node.U8(1)
	node.U32(0644)
	node.U32(0)
	node.U32(0)
	node.U64(1)
	node.U64(1 << 20)
	node.U8(1)
	node.U8(1)
	node.B = append(node.B, indexID[:]...)
	if _, e = conn.Put(ctx, windowFile.ID, node.B, client.PutOptions{}); e != nil {
		t.Fatal(e)
	}
	failureFile, e := fs.Create(ctx, client.FilesystemRootID(), "read-failure-window", 0644, 0, 0, false)
	if e != nil {
		t.Fatal(e)
	}
	failureIndex := append([]byte(nil), index.B...)
	var failureLeaves []client.ObjectID
	for i := 0; i < 64; i++ {
		if i%8 == 7 {
			continue
		}
		leaf := client.ObjectID(sha256.Sum256([]byte(fmt.Sprintf("native-failure-leaf-%d", i))))
		if _, e = conn.Put(ctx, leaf, bytes.Repeat([]byte{byte(i + 1)}, 16384+13), client.PutOptions{}); e != nil {
			t.Fatal(e)
		}
		copy(failureIndex[10+i*44+8:], leaf[:])
		failureLeaves = append(failureLeaves, leaf)
	}
	failureIndexID := client.ObjectID(sha256.Sum256(failureIndex))
	if _, e = conn.Put(ctx, failureIndexID, failureIndex, client.PutOptions{}); e != nil {
		t.Fatal(e)
	}
	failureNode := append([]byte(nil), node.B...)
	copy(failureNode[len(failureNode)-32:], failureIndexID[:])
	if _, e = conn.Put(ctx, failureFile.ID, failureNode, client.PutOptions{}); e != nil {
		t.Fatal(e)
	}
	// A two-level 64 MiB file shares payload bytes but has 64 distinct
	// valid child-index objects. Tiny reads should fetch only intersecting
	// branches; this is checked by the proxy, not by a timing assumption.
	var branchIDs []client.ObjectID
	parentIndex := client.Encoder{B: []byte("STIX")}
	parentIndex.U16(1)
	parentIndex.U32(64)
	for i := 0; i < 64; i++ {
		branch := client.ObjectID(sha256.Sum256([]byte(fmt.Sprintf("native-window-branch-%d", i))))
		if _, e = conn.Put(ctx, branch, index.B, client.PutOptions{}); e != nil {
			t.Fatal(e)
		}
		branchIDs = append(branchIDs, branch)
		parentIndex.U64(1 << 20)
		parentIndex.B = append(parentIndex.B, branch[:]...)
		parentIndex.U32(0)
	}
	parentID := client.ObjectID(sha256.Sum256(parentIndex.B))
	if _, e = conn.Put(ctx, parentID, parentIndex.B, client.PutOptions{}); e != nil {
		t.Fatal(e)
	}
	pruneFile, e := fs.Create(ctx, client.FilesystemRootID(), "read-prune", 0644, 0, 0, false)
	if e != nil {
		t.Fatal(e)
	}
	prunedNode := client.Encoder{B: []byte("STFS")}
	prunedNode.U16(1)
	prunedNode.U8(1)
	prunedNode.U32(0644)
	prunedNode.U32(0)
	prunedNode.U32(0)
	prunedNode.U64(1)
	prunedNode.U64(64 << 20)
	prunedNode.U8(1)
	prunedNode.U8(2)
	prunedNode.B = append(prunedNode.B, parentID[:]...)
	if _, e = conn.Put(ctx, pruneFile.ID, prunedNode.B, client.PutOptions{}); e != nil {
		t.Fatal(e)
	}
	writebackFault.ranges.configureIndexes(branchIDs)
	writebackFault.ranges.configure(windowLeaves)
	writebackFault.ranges.configureFailure(failureLeaves)
	var loopDigest string
	if os.Getenv("STQR_KERNEL_LOOP") == "1" {
		squashRoot := t.TempDir()
		binaryData, e := os.ReadFile(busybox)
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(filepath.Join(squashRoot, "busybox"), binaryData, 0755); e != nil {
			t.Fatal(e)
		}
		// Deterministic data spans multiple payload objects.
		payload := make([]byte, 4<<20)
		for i := 0; i < len(payload); i += 32 {
			sum := sha256.Sum256([]byte(fmt.Sprintf("kstqr-loop-block-%d", i)))
			copy(payload[i:], sum[:])
		}
		if e = os.WriteFile(filepath.Join(squashRoot, "payload"), payload, 0644); e != nil {
			t.Fatal(e)
		}
		loopDigest = fmt.Sprintf("%x", sha256.Sum256(payload))
		imagePath := filepath.Join(t.TempDir(), "loop.snap")
		run("mksquashfs", squashRoot, imagePath, "-noappend", "-no-progress", "-processors", "1", "-comp", "xz")
		imageBytes, e := os.ReadFile(imagePath)
		if e != nil {
			t.Fatal(e)
		}
		loopFile, e := fs.Create(ctx, client.FilesystemRootID(), "loop.snap", 0644, 0, 0, false)
		if e != nil {
			t.Fatal(e)
		}
		for offset := 0; offset < len(imageBytes); offset += 1 << 20 {
			end := min(offset+(1<<20), len(imageBytes))
			if _, e = fs.WriteAt(ctx, loopFile.ID, imageBytes[offset:end], int64(offset)); e != nil {
				t.Fatal(e)
			}
		}
		t.Logf("seeded %d-byte squashfs with executable and 4 MiB payload", len(imageBytes))
	}
	unpinFile, e := fs.Create(ctx, client.FilesystemRootID(), "async-unpin", 0644, 0, 0, false)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = fs.WriteAt(ctx, unpinFile.ID, bytes.Repeat([]byte("R"), 16), 0); e != nil {
		t.Fatal(e)
	}
	writebackFault.unpin.target = unpinFile.ID
	countReferences = func(ctx context.Context) (int, error) {
		raw, _, e := conn.Get(ctx, legacyReferenceRootID())
		if e != nil {
			return 0, e
		}
		entries, e := decodeObjectReferences(raw, b.ID())
		if e != nil {
			return 0, e
		}
		n := 0
		for _, entry := range entries {
			if entry.object == volume.ObjectID(unpinFile.ID) && !entry.claim && !entry.dependency {
				n++
			}
		}
		return n, nil
	}
	checkReference = func(ctx context.Context, want bool) error {
		n, e := countReferences(ctx)
		if e != nil {
			return e
		}
		if (n > 0) != want {
			return errors.New("open-reference lifetime mismatch")
		}
		return nil
	}

	// Confirm file metadata before the restart oracle deliberately loses its unfenced PIN.
	if os.Getenv("STQR_KERNEL_POSTRESTART_PIN") == "1" {
		if err = conn.Sync(ctx); err != nil {
			t.Fatal("explicit pre-PIN metadata fence", err)
		}
	}
	subscriptionFS = fs
	if adaptive {
		for i := 0; i < 160; i++ {
			node, err := fs.Create(ctx, client.FilesystemRootID(), fmt.Sprintf("meta-%03d", i), 0644, 0, 0, false)
			if err != nil {
				t.Fatal(i, err)
			}
			if err = fs.SetXattr(ctx, node.ID, "user.payload", bytes.Repeat([]byte{byte(i)}, 61440), 0); err != nil {
				t.Fatal(i, err)
			}
		}
	}
	readBenchmark := os.Getenv("STQR_KERNEL_BENCHMARK") == "1" || adaptive
	writeBenchmark := os.Getenv("STQR_KERNEL_WRITE_BENCHMARK") == "1"
	benchmark := readBenchmark || writeBenchmark
	if readBenchmark {
		for i := 0; i < 32; i++ {
			f, err := fs.Create(ctx, client.FilesystemRootID(), fmt.Sprintf("bench-%03d.php", i), 0644, 0, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = fs.WriteAt(ctx, f.ID, bytes.Repeat([]byte("x"), 4096), 0); err != nil {
				t.Fatal(err)
			}
		}
		f, err := fs.Create(ctx, client.FilesystemRootID(), "bench-sequential", 0644, 0, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		for off := int64(0); off < 8<<20; off += 1 << 20 {
			if _, err = fs.WriteAt(ctx, f.ID, bytes.Repeat([]byte("s"), 1<<20), off); err != nil {
				t.Fatal(err)
			}
		}
	}
	file, err := fs.Create(ctx, client.FilesystemRootID(), "go.txt", 0644, 0, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = fs.WriteAt(ctx, file.ID, []byte("hello from Go"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err = fs.Link(ctx, client.FilesystemRootID(), "go-alias", file.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = fs.Symlink(ctx, client.FilesystemRootID(), "go-link", "go.txt", 0, 0); err != nil {
		t.Fatal(err)
	}
	if err = fs.SetXattr(ctx, file.ID, "user.from-go", []byte("Go metadata"), 0); err != nil {
		t.Fatal(err)
	}
	if !benchmark && os.Getenv("STQR_KERNEL_CACHE_NEGATIVE") != "1" && os.Getenv("STQR_KERNEL_OVERLAY") != "1" {
		orphan, e := fs.Create(ctx, client.FilesystemRootID(), "online-orphan", 0600, 0, 0, false)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = fs.WriteAt(ctx, orphan.ID, bytes.Repeat([]byte("R"), 8192), 0); e != nil {
			t.Fatal(e)
		}
		stable := func(kind byte) client.ObjectID {
			body := append([]byte("STQR mutable filesystem block v1\x00"), orphan.ID[:]...)
			level := byte(0)
			if kind == 1 {
				level = 1
			}
			body = append(body, kind, level)
			body = binary.LittleEndian.AppendUint64(body, 0)
			return client.ObjectID(sha256.Sum256(body))
		}
		onlineObjects = []client.ObjectID{orphan.ID, stable(0), stable(1)}
		onlineGet = func(ctx context.Context, id client.ObjectID) error {
			_, _, e := conn.Get(ctx, id)
			return e
		}
		for _, id := range onlineObjects {
			if e := onlineGet(ctx, id); e != nil {
				t.Fatal("online reclamation positive control", id, e)
			}
		}
		// Leave a valid interrupted multi-inode operation for the kernel to read
		// without writes on the RO mount, and then finish on the RW mount.
		type participant struct {
			id  client.ObjectID
			raw []byte
		}
		members := []participant{{id: client.FilesystemRootID()}, {id: file.ID}}
		sort.Slice(members, func(i, j int) bool { return bytes.Compare(members[i].id[:], members[j].id[:]) < 0 })
		var transaction client.ObjectID
		for i := 0; i < 2; i++ {
			id := client.NewRequestID()
			copy(transaction[i*16:], id[:])
		}
		descriptor := client.Encoder{B: []byte("STFT")}
		descriptor.U16(3)
		descriptor.U8(0)
		descriptor.U32(uint32(len(members)))
		var rootRaw []byte
		for i := range members {
			raw, _, e := conn.Get(ctx, members[i].id)
			if e != nil {
				t.Fatal(e)
			}
			members[i].raw = raw
			descriptor.B = append(descriptor.B, members[i].id[:]...)
			descriptor.Blob(raw)
			descriptor.Blob(raw)
			descriptor.U32(0) // no staged payload edits
			if members[i].id == client.FilesystemRootID() {
				rootRaw = raw
			}
		}
		if _, err = conn.CAS(ctx, transaction, 0, nil, descriptor.B, client.CASOptions{Scope: client.CASObject, MutationOptions: client.MutationOptions{RequestID: client.NewRequestID(), Absent: true}}); err != nil {
			t.Fatal(err)
		}
		marker := append([]byte("STFL\x01\x00"), transaction[:]...)
		if _, err = conn.CAS(ctx, client.FilesystemRootID(), 0, rootRaw, marker, client.CASOptions{Scope: client.CASObject, MutationOptions: client.MutationOptions{RequestID: client.NewRequestID()}}); err != nil {
			t.Fatal(err)
		}
	}
	var referenceLimitSeed []objectReferenceEntry
	if os.Getenv("STQR_KERNEL_REFERENCE_LIMIT") == "1" {
		// Seed the historical global boundary with protected dependency holders.
		// Ordinary opens must still succeed without erasing any existing roots.
		entries := make([]objectReferenceEntry, historicalReferenceRootLimit)
		for i := range entries {
			binary.LittleEndian.PutUint32(entries[i].object[:4], uint32(i+1))
			binary.LittleEndian.PutUint32(entries[i].proof[:4], uint32(i+1))
			entries[i].account = volume.ID{0xfe, 0x52}
			// Dependency anchors remain protected from lazy orphan-PIN cleanup.
			entries[i].dependency = true
		}
		if len(entries) != 8192 {
			t.Fatal("historical reference fixture changed", len(entries))
		}
		if _, err = conn.Put(ctx, legacyReferenceRootID(), encodeObjectReferences(entries, b.ID()), client.MutationOptions{RequestID: client.NewRequestID()}); err != nil {
			t.Fatal(err)
		}
		referenceLimitSeed = append([]objectReferenceEntry(nil), entries...)
		t.Logf("seeded %d-entry historical reference boundary", len(entries))
	}

	var plainBindID client.ID
	if os.Getenv("STQR_KERNEL_PLAIN_BIND") == "1" {
		// Keep the complete suite's interrupted-transaction fixture intact.
		// This additional filesystem isolates namespace/bind observations.
		plain, _ := createProtocolBucket(t, s, "kernel-plain-bind")
		plainBindID = client.ID(plain.ID())
		plainGrant := client.Encoder{}
		plainGrant.ID(plainBindID)
		plainGrant.ID(client.ID(uid))
		plainGrant.U32(uint32(BucketAllPermissions))
		if _, status, _ := adminBucketMessage(t, s, client.BucketGrant, plainGrant.B); status != 200 {
			t.Fatal(status)
		}
		if err = os.WriteFile(filepath.Join(initrdRoot, "plain-credentials"), []byte("username="+user.Name+"\npassword=bucket-test-password\n"), 0600); err != nil {
			t.Fatal(err)
		}
		plainConn, e := client.Dial(ctx, host.URL, admin.Username, admin.Password, plainBindID, "fs")
		if e != nil {
			t.Fatal(e)
		}
		if _, e = client.OpenFilesystem(ctx, plainConn, client.FSOptions{Create: true}); e != nil {
			plainConn.Close()
			t.Fatal(e)
		}
		plainConn.Close()
	}

	var editRetryID client.ID
	if os.Getenv("STQR_KERNEL_EDIT_RETRY") == "1" {
		// The outage deliberately loses a connection's unconfirmed durability
		// prefix. Isolate it from the original suite's clean-fsync assertions.
		retryBucket, _ := createProtocolBucket(t, s, "kernel-edit-outage")
		editRetryID = client.ID(retryBucket.ID())
		retryConn, e := client.Dial(ctx, host.URL, admin.Username, admin.Password, editRetryID, "fs")
		if e != nil {
			t.Fatal(e)
		}
		if _, e = client.OpenFilesystem(ctx, retryConn, client.FSOptions{Create: true}); e != nil {
			retryConn.Close()
			t.Fatal(e)
		}
		retryConn.Close()
	}

	if err = os.WriteFile(filepath.Join(initrdRoot, "readonly-credentials"), []byte("username="+user.Name+"\npassword=bucket-test-password\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(initrdRoot, "wrong-credentials"), []byte("username="+admin.Username+"\npassword=wrong-password\n"), 0600); err != nil {
		t.Fatal(err)
	}
	credentials := fmt.Sprintf("username=%s\npassword=%s\n", admin.Username, admin.Password)
	if err = os.WriteFile(filepath.Join(initrdRoot, "credentials"), []byte(credentials), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(initrdRoot, "insecure-credentials"), []byte(credentials), 0644); err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(host.URL)
	var damaged map[client.ObjectID][]byte
	if selectedMode == "DAMAGED" {
		run("cc", "-static", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "damaged"), filepath.Join(root, "tests/damaged.c"))
		damaged = make(map[client.ObjectID][]byte)
		for _, name := range []string{"broken-inode", "broken-directory", "broken-index"} {
			entry, e := fs.Create(ctx, client.FilesystemRootID(), name, 0755, 0, 0, name == "broken-directory")
			if e != nil {
				t.Fatal(e)
			}
			if name == "broken-index" {
				if _, e = fs.WriteAt(ctx, entry.ID, bytes.Repeat([]byte{7}, 8192), 0); e != nil {
					t.Fatal(e)
				}
			}
			raw, _, e := conn.Get(ctx, entry.ID)
			if e != nil || len(raw) < 36 || string(raw[:4]) != "STFS" {
				t.Fatal("invalid source inode", name, e)
			}
			switch name {
			case "broken-inode":
				damaged[entry.ID] = raw[:8]
			case "broken-directory":
				// Claim an entry in an empty inline STDR directory.
				offset := bytes.Index(raw, []byte("STDR"))
				if offset < 0 || offset+14 > len(raw) {
					t.Fatal("expected inline directory")
				}
				raw[offset+6] = 1
				damaged[entry.ID] = raw
			case "broken-index":
				// The first non-inline layout stores depth then a 32-byte root ID.
				if raw[35] != 1 || len(raw) < 69 {
					t.Fatal("expected indexed file")
				}
				var index client.ObjectID
				copy(index[:], raw[37:69])
				damaged[index] = []byte("truncated")
			}
		}
		for id, data := range damaged {
			if _, e := conn.Put(ctx, id, data, client.PutOptions{RequestID: client.NewRequestID()}); e != nil {
				t.Fatal(e)
			}
		}
	}
	endpoint := "http://10.0.2.2:" + u.Port()
	init := strings.NewReplacer("@@URL@@", endpoint, "@@BUCKET@@", client.ID(b.ID()).String(), "@@EMPTY@@", client.ID(empty.ID()).String(), "@@CORRUPT@@", client.ID(corrupt.ID()).String()).Replace(`#!/bin/sh
set -eu
export PATH=/bin
/bin/busybox --install -s /bin
trap 'echo KSTQR_VM_FAIL; poweroff -f' EXIT
mount -t proc proc /proc
echo 30 > /proc/sys/kernel/hung_task_timeout_secs
mount -t sysfs sys /sys
mount -t devtmpfs dev /dev
mkdir -p /run
ip link set lo up
ip link set eth0 up
ip addr add 10.0.2.15/24 dev eth0
ip route add default via 10.0.2.2
insmod /kstqr.ko
for attempt in 1 2 3 4; do
  if /mount.kstqr --uri @@URL@@ --bucket @@CORRUPT@@ --credentials /credentials /mnt; then exit 1; fi
done
# The runner may use umask 077. Keep this negative fixture world-readable.
chmod 0644 /insecure-credentials
if /mount.kstqr --uri @@URL@@ --bucket @@BUCKET@@ --credentials /insecure-credentials /mnt; then exit 1; fi
if /mount.kstqr --uri @@URL@@ --bucket @@BUCKET@@ --credentials /wrong-credentials /mnt; then exit 1; fi
/mount.kstqr --uri @@URL@@ --bucket @@BUCKET@@ --credentials /readonly-credentials --readonly /readonly
test "$(cat /readonly/go.txt)" = 'hello from Go'
umount /readonly
/mount.kstqr --uri @@URL@@ --bucket @@BUCKET@@ --credentials /credentials /mnt
/mount.kstqr --uri @@URL@@ --bucket @@BUCKET@@ --credentials /credentials /other
/mount.kstqr --uri @@URL@@ --bucket @@BUCKET@@ --credentials /readonly-credentials --readonly /readonly
/mount.kstqr --uri @@URL@@ --bucket @@EMPTY@@ --credentials /credentials /fresh
echo initialized-by-kernel > /fresh/new.txt
umount /fresh
if pidof mount.kstqr; then exit 1; fi
/buffered-write @@URL@@
/signal-rpc
mkdir /statfs
/mount.kstqr --uri @@URL@@ --bucket @@BUCKET@@ --credentials /credentials --metadata-cache-bytes 0 /statfs
/statfs-async @@URL@@
umount /statfs
/smoke
/mmap-test @@URL@@
/writeback
/mount.kstqr --uri @@URL@@ --bucket @@EMPTY@@ --credentials /credentials --metadata-cache-bytes 2048 /fresh
/coherence @@URL@@
echo KSTQR_CACHE_CAPACITY_BEGIN
/cache-capacity
echo KSTQR_CACHE_CAPACITY_END
umount /fresh
/mount.kstqr --uri @@URL@@ --bucket @@BUCKET@@ --credentials /readonly-credentials --readonly --metadata-cache-bytes 0 /fresh
test "$(cat /fresh/go.txt)" = 'Hello from Go'
umount /fresh
echo KSTQR_SANDBOX_BEGIN
/sandbox @@URL@@ @@BUCKET@@
echo KSTQR_SANDBOX_END
cat /proc/self/mountstats
ls -l /mnt
# Coherence deliberately replaces subscriber sockets with accepted work in
# flight. Its error state is not the clean-session precondition of this
# separate crash fixture. All earlier probe processes have exited and closed
# their handles; start a new mount without clearing any live client's latch.
umount /mnt
/mount.kstqr --uri @@URL@@ --bucket @@BUCKET@@ --credentials /credentials /mnt
echo KSTQR_CRASH_RECONNECT_BEGIN
/crash-reconnect @@URL@@
echo KSTQR_CRASH_RECONNECT_END
if grep 'password=' /proc/mounts; then exit 1; fi
umount /readonly
umount /other
umount /mnt
rmmod kstqr
insmod /kstqr.ko
/mount.kstqr --uri @@URL@@ --bucket @@BUCKET@@ --credentials /readonly-credentials --readonly /readonly
test "$(cat /readonly/kernel.txt)" = 'written by kstqr'
/mmap-test verify
/cache-reopen
/read-window @@URL@@
umount /readonly
rmmod kstqr
if dmesg | grep -E 'BUG:|WARNING:|Oops:|KASAN:'; then exit 1; fi
echo KSTQR_VM_PASS
trap - EXIT
poweroff -f
`)

	if benchmark {
		begin := strings.Index(init, "for attempt in 1 2 3 4; do")
		end := strings.Index(init, "if dmesg |")
		script := `/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /readonly-credentials --readonly /readonly
/throughput ` + endpoint + `
cat /proc/self/mountstats
umount /readonly
rmmod kstqr
`
		if adaptive {
			script = strings.NewReplacer("@@URL@@", endpoint, "@@BUCKET@@", client.ID(b.ID()).String()).Replace(`
mountbase() {
 /mount.kstqr --uri @@URL@@ --bucket @@BUCKET@@ --credentials /readonly-credentials --readonly "$@"
}
for budget in 0 8388608 33554432 67108864 134217728 auto; do
 echo KSTQR_METADATA "$budget"
 for dir in /mnt /other; do
  if [ "$budget" = auto ]; then mountbase "$dir"; else mountbase --metadata-cache-bytes "$budget" "$dir"; fi
 done
 /adaptive metadata
 cat /proc/self/mountstats
 if [ "$budget" = auto ]; then
  /mount.kstqr --uri @@URL@@ --bucket @@BUCKET@@ --credentials /credentials --metadata-cache-bytes 0 /fresh
  /adaptive pressure
  umount /fresh
 fi
 umount /mnt
 umount /other
done
for mode in sequential sparse random mmap mmap-sequential; do
 for rep in 1 2 3; do
  mountbase /mnt
  /adaptive "$mode"
  cat /proc/self/mountstats
  umount /mnt
 done
done
echo KSTQR_ADAPTIVE_PASS
rmmod kstqr
`)
		}
		if writeBenchmark {
			script = `/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /credentials /mnt
/writeback benchmark ` + endpoint + `
cat /proc/self/mountstats
umount /mnt
rmmod kstqr
`
		}
		init = init[:begin] + script + init[end:]
	}

	if os.Getenv("STQR_KERNEL_ASYNC_UNPIN") == "1" {
		begin := strings.Index(init, "for attempt in 1 2 3 4; do")
		end := strings.Index(init, "if dmesg |")
		script := `/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /readonly-credentials --readonly /readonly
/async-unpin ` + endpoint + `
cat /proc/self/mountstats
umount /readonly
rmmod kstqr
`
		init = init[:begin] + script + init[end:]
	}

	if os.Getenv("STQR_KERNEL_SHARED_PINS") == "1" {
		begin := strings.Index(init, "for attempt in 1 2 3 4; do")
		end := strings.Index(init, "if dmesg |")
		script := `/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /readonly-credentials --readonly /readonly
/shared-pins ` + endpoint + `
cat /proc/self/mountstats
umount /readonly
rmmod kstqr
`
		init = init[:begin] + script + init[end:]
	}

	if os.Getenv("STQR_KERNEL_CACHE_REOPEN") == "1" {
		begin := strings.Index(init, "for attempt in 1 2 3 4; do")
		end := strings.Index(init, "if dmesg |")
		// The fixture seeds an interrupted root transaction. Complete it on
		// the writable mount before measuring uninterrupted cache coverage.
		script := `/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /credentials /mnt
/cache-reopen writes
umount /mnt
/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /readonly-credentials --readonly /readonly
/cache-reopen
cat /proc/self/mountstats
umount /readonly
rmmod kstqr
`
		init = init[:begin] + script + init[end:]
	}

	if selectedMode == "DAMAGED" {
		// Keep the existing invalid-root mount probes, then use a disposable
		// writable mount to detect any unintended repair.
		begin := strings.Index(init, "if /mount.kstqr --uri "+endpoint+" --bucket "+client.ID(b.ID()).String()+" --credentials /insecure-credentials")
		end := strings.Index(init, "if dmesg |")
		if begin < 0 || end <= begin {
			t.Fatal("missing damaged fixture insertion point")
		}
		init = init[:begin] + "/mount.kstqr --uri " + endpoint + " --bucket " + client.ID(b.ID()).String() + " --credentials /credentials /mnt\n/damaged\numount /mnt\nrmmod kstqr\n" + init[end:]
	}
	if selectedMode == "INOTIFY" {
		begin := strings.Index(init, "for attempt in 1 2 3 4; do")
		end := strings.Index(init, "if dmesg |")
		script := `/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /credentials /mnt
printf x >/mnt/document
/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /credentials /other
/inotify
umount /other
umount /mnt
rmmod kstqr
`
		init = init[:begin] + script + init[end:]
	}
	if os.Getenv("STQR_KERNEL_DIRECTORY_CACHE") == "1" {
		begin := strings.Index(init, "for attempt in 1 2 3 4; do")
		end := strings.Index(init, "if dmesg |")
		script := `/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /credentials /mnt
/directory-cache setup
/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /readonly-credentials --readonly /readonly
mkdir /tiny
/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /readonly-credentials --readonly --metadata-cache-bytes 4096 /tiny
/directory-cache check
cat /proc/self/mountstats
umount /tiny
umount /readonly
umount /mnt
rmmod kstqr
`
		init = init[:begin] + script + init[end:]
	}

	if os.Getenv("STQR_KERNEL_POSTRESTART_PIN") == "1" {
		begin := strings.Index(init, "for attempt in 1 2 3 4; do")
		end := strings.Index(init, "if dmesg |")
		script := `/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /readonly-credentials --readonly /readonly
/postrestart-pin ` + endpoint + `
cat /proc/self/mountstats
umount /readonly
rmmod kstqr
`
		init = init[:begin] + script + init[end:]
	}

	if selectedMode == "UDP_GET" {
		t.Setenv("STQR_UDP_GET", "1")
		direct, _ := url.Parse(upstream.URL)
		begin := strings.Index(init, "for attempt in 1 2 3 4; do")
		end := strings.Index(init, "if dmesg |")
		sum := sha256.Sum256(bytes.Repeat([]byte("R"), 1<<20))
		script := fmt.Sprintf(`echo UDP_MOUNT
/mount.kstqr --uri http://10.0.2.2:%s --bucket %s --credentials /readonly-credentials --readonly /readonly
echo UDP_READ
sha256sum /readonly/cache-reopen | grep '^%x '
echo UDP_UNMOUNT
umount /readonly
rmmod kstqr
`, direct.Port(), b.ID().String(), sum)
		init = init[:begin] + script + init[end:]
	}
	if os.Getenv("STQR_KERNEL_READ_WINDOW") == "1" {
		begin := strings.Index(init, "for attempt in 1 2 3 4; do")
		end := strings.Index(init, "if dmesg |")
		script := `/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /readonly-credentials --readonly /readonly
/read-window ` + endpoint + `
cat /proc/self/mountstats
umount /readonly
rmmod kstqr
`
		init = init[:begin] + script + init[end:]
	}

	if os.Getenv("STQR_KERNEL_LOOP") == "1" {
		begin := strings.Index(init, "for attempt in 1 2 3 4; do")
		end := strings.Index(init, "if dmesg |")
		script := `/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /readonly-credentials --readonly /readonly
mkdir -p /squash
for pass in 1 2; do
    losetup -r /dev/loop0 /readonly/loop.snap
    mount -t squashfs -o ro /dev/loop0 /squash
    /squash/busybox echo KSTQR_SQUASHFS_EXEC_PASS
    pids=""
    for reader in 1 2 3 4; do
        (sha256sum /squash/payload | grep '^` + loopDigest + ` ') &
        pids="$pids $!"
    done
    for pid in $pids; do wait "$pid"; done
    umount /squash
    losetup -d /dev/loop0
done
echo KSTQR_SQUASHFS_PASS
cat /proc/self/mountstats
umount /readonly
rmmod kstqr
`
		init = init[:begin] + script + init[end:]
	}

	if os.Getenv("STQR_KERNEL_REFERENCE_LIMIT") == "1" {
		begin := strings.Index(init, "for attempt in 1 2 3 4; do")
		end := strings.Index(init, "if dmesg |")
		script := `/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /readonly-credentials --readonly /readonly
/reference-limit
umount /readonly
rmmod kstqr
`
		init = init[:begin] + script + init[end:]
	}

	if os.Getenv("STQR_KERNEL_RESTART_ONLY") == "1" {
		begin := strings.Index(init, "for attempt in 1 2 3 4; do")
		end := strings.Index(init, "if dmesg |")
		script := `/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /credentials /mnt
/mount.kstqr --uri ` + endpoint + ` --bucket ` + client.ID(b.ID()).String() + ` --credentials /readonly-credentials --readonly /readonly
/crash-reconnect ` + endpoint + `
umount /readonly
umount /mnt
rmmod kstqr
`
		init = init[:begin] + script + init[end:]
	}

	var nativeUpperID client.ID
	var watcher *client.Client
	if os.Getenv("STQR_KERNEL_CACHE_NEGATIVE") == "1" || os.Getenv("STQR_KERNEL_OVERLAY") == "1" || os.Getenv("STQR_KERNEL_OVERLAY_PROOF") == "1" {
		if os.Getenv("STQR_KERNEL_OVERLAY") == "1" {
			kernelLegacyIndexFixture(t, ctx, conn, fs)
		}
		// External-data files have compact inode heads that can become ready
		// before the small cache evicts them. Oversized inline heads merely
		// refuse initial coverage and are not a valid eviction positive control.
		for n := 0; n < 32; n++ {
			file, err := fs.Create(ctx, client.FilesystemRootID(), fmt.Sprintf("lower-cache-pressure-%d", n), 0644, 0, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = fs.WriteAt(ctx, file.ID, bytes.Repeat([]byte("L"), 8192), 0); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := fs.Create(ctx, client.FilesystemRootID(), "live-directory", 0755, 0, 0, true); err != nil {
			t.Fatal(err)
		}
		if os.Getenv("STQR_KERNEL_OVERLAY") == "1" {
			dir, err := fs.Lookup(ctx, client.FilesystemRootID(), "live-directory")
			if err != nil {
				t.Fatal(err)
			}
			state, err := fs.Create(ctx, dir.ID, "state.json", 0600, 0, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = fs.WriteAt(ctx, state.ID, []byte("old checkpoint"), 0); err != nil {
				t.Fatal(err)
			}
		}
		if os.Getenv("STQR_KERNEL_OVERLAY_ATTRS") == "1" {
			dir, err := fs.Lookup(ctx, client.FilesystemRootID(), "live-directory")
			if err != nil {
				t.Fatal(err)
			}
			for n := 0; n < 1024; n++ {
				if _, err = fs.Create(ctx, dir.ID, fmt.Sprintf("entry-%04d", n), 0644, 0, 0, false); err != nil {
					t.Fatal(err)
				}
			}
		}
		source, e := fs.Create(ctx, client.FilesystemRootID(), "overlay-source", 0644, 0, 0, false)
		if e != nil {
			t.Fatal(e)
		}
		for off := int64(0); off < 2<<20; off += 1 << 20 {
			if _, e = fs.WriteAt(ctx, source.ID, bytes.Repeat([]byte("L"), 1<<20), off); e != nil {
				t.Fatal(e)
			}
		}
		allowed, e := fs.Create(ctx, client.FilesystemRootID(), "allowed", 0644, 0, 0, false)
		if e != nil {
			t.Fatal(e)
		}
		_ = allowed
		makeUpper := func(name string, policy []string) client.ID {
			upper, _ := createProtocolBucket(t, s, name)
			id := client.ID(upper.ID())
			uc, e := client.Dial(ctx, host.URL, admin.Username, admin.Password, id, "fs")
			if e != nil {
				t.Fatal(e)
			}
			o, e := client.OpenOverlayFilesystem(ctx, conn, uc, client.OverlayOptions{Create: true, LowerBucketID: client.ID(b.ID()), Whitelist: policy})
			if e != nil {
				t.Fatal(e)
			}
			if policy == nil {
				file, e := o.Create(ctx, client.FilesystemRootID(), "go-created", 0644, 0, 0, false)
				if e != nil {
					t.Fatal(e)
				}
				if _, e = o.WriteAt(ctx, file.ID, []byte("from-go"), 0); e != nil {
					t.Fatal(e)
				}
			}
			if e = uc.Sync(ctx); e != nil {
				t.Fatal(e)
			}
			uc.Close()
			// Real PXE boots use an ordinary service account: READ on the
			// published lower, ALL only on this private upper. Administrator
			// credentials would conceal object-reference permission failures.
			grant := client.Encoder{}
			grant.ID(id)
			grant.ID(client.ID(uid))
			grant.U32(uint32(BucketAllPermissions))
			if _, status, _ := adminBucketMessage(t, s, client.BucketGrant, grant.B); status != 200 {
				t.Fatal(status)
			}
			return id
		}
		nativeUpperID = makeUpper("native-upper", nil)
		watcher, e = client.Dial(ctx, host.URL, admin.Username, admin.Password, nativeUpperID, "fs")
		if e != nil {
			t.Fatal(e)
		}
		defer watcher.Close()
		overlayProofClient.Store(watcher)
		watchOverlay, e := client.OpenOverlayFilesystem(ctx, conn, watcher, client.OverlayOptions{LowerBucketID: client.ID(b.ID())})
		if e != nil {
			t.Fatal(e)
		}
		nativeOverlay.Store(watchOverlay)

		policyID := makeUpper("native-policy", []string{"allowed", "work/"})
		handshake := makeUpper("native-boot-upper", nil)
		grant := client.Encoder{}
		grant.ID(client.ID(empty.ID()))
		grant.ID(client.ID(uid))
		grant.U32(uint32(BucketAllPermissions))
		if _, status, _ := adminBucketMessage(t, s, client.BucketGrant, grant.B); status != 200 {
			t.Fatal(status)
		}
		if err = os.WriteFile(filepath.Join(initrdRoot, "credentials"), []byte("username="+user.Name+"\npassword=bucket-test-password\n"), 0600); err != nil {
			t.Fatal(err)
		}
		var held atomic.Bool
		control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/status" {
				fmt.Fprintf(w, "%t", held.Load())
				return
			}
			if r.URL.Path != "/claim/"+strings.Repeat("a", 64) {
				http.NotFound(w, r)
				return
			}
			wire, buffer, e := w.(http.Hijacker).Hijack()
			if e != nil {
				return
			}
			defer wire.Close()
			payload := fmt.Sprintf("STQR-BOOT-1\nuri=%s\nusername=%s\npassword=%s\nlower=%s\nupper=%s\n\n", endpoint, user.Name, "bucket-test-password", client.ID(b.ID()).String(), handshake.String())
			held.Store(true)
			defer held.Store(false)
			fmt.Fprintf(buffer, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(payload), payload)
			buffer.Flush()
			io.Copy(io.Discard, buffer)
		}))
		defer control.Close()
		controlURL, _ := url.Parse(control.URL)
		run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "bin/stqr-boot-root"), filepath.Join(root, "../../networkboot/linux-client/boot-root.c"))
		copyFile(filepath.Join(initrdRoot, "mount.kstqr"), "bin/mount.kstqr", 0755)
		run("cc", "-static", "-O2", "-Wall", "-Wextra", "-Werror", "-o", filepath.Join(initrdRoot, "overlay-test"), filepath.Join(root, "tests/overlay.c"))
		run("cc", "-static", "-O2", "-Wall", "-Wextra", "-Werror", "-o", filepath.Join(initrdRoot, "overlay-cache-quiet"), filepath.Join(root, "tests/overlay_cache_quiet.c"))

		init = fmt.Sprintf(`#!/bin/sh
set -eu
export PATH=/bin
/bin/busybox --install -s /bin
trap 'echo KSTQR_VM_FAIL; poweroff -f' EXIT
mount -t proc proc /proc
echo 30 > /proc/sys/kernel/hung_task_timeout_secs
mount -t sysfs sys /sys
mount -t devtmpfs dev /dev
ip link set lo up
ip link set eth0 up
ip addr add 10.0.2.15/24 dev eth0
ip route add default via 10.0.2.2
insmod /kstqr.ko
if /mount.kstqr --uri %[1]s --bucket %[2]s --credentials /credentials /mnt; then exit 1; fi
/mount.kstqr --uri %[1]s --bucket %[3]s --credentials /credentials --readonly /readonly
/mount.kstqr --uri %[1]s --bucket %[2]s --readonly-bucket %[3]s --credentials /credentials /mnt
test "$(stat -f -c %%t /mnt)" = 53545152
test "$(cat /mnt/go-created)" = from-go
for attempt in 1 2 3; do test "$(stat -c %%a /mnt/live-directory)" = 755; done
test ! -e /mnt/live-directory/new-from-go
wget -qO- %[1]s/__kstqr_test/native-directory
for attempt in 1 2 3 4 5; do test "$(stat -c %%a /mnt/live-directory)" = 700 && break; sleep 1; done
test "$(stat -c %%a /mnt/live-directory)" = 700
for attempt in 1 2 3 4 5; do test -f /mnt/live-directory/new-from-go && break; sleep 1; done
test -f /mnt/live-directory/new-from-go
chmod 0711 /mnt/live-directory
test "$(stat -c %%a /mnt/live-directory)" = 711
wget -qO- %[1]s/__kstqr_test/native-upper
for attempt in 1 2 3 4 5; do test "$(cat /mnt/go-created)" = 'new-go!' && break; sleep 1; done
test "$(cat /mnt/go-created)" = 'new-go!'
test -f /mnt/external
cat /mnt/allowed
wget -qO- %[1]s/__kstqr_test/native-lower
for attempt in 1 2 3 4 5; do test "$(cat /mnt/allowed)" = lower-live && break; sleep 1; done
test "$(cat /mnt/allowed)" = lower-live
test "$(readlink /mnt/go-link)" = go.txt
chmod 0600 /mnt/overlay-source
printf Q | dd of=/mnt/overlay-source bs=1 seek=1048580 count=1 conv=notrunc
/overlay-test edit
ln -s overlay-source /mnt/new-link
mkdir /mnt/directory
echo kernel > /mnt/directory/new
mv /mnt/directory /mnt/moved-directory
test "$(cat /mnt/moved-directory/new)" = kernel
rm /mnt/moved-directory/new
rmdir /mnt/moved-directory
echo kernel-created > /mnt/new-file
chmod 0700 /mnt
sync
umount /mnt
/mount.kstqr --uri %[1]s --bucket %[2]s --readonly-bucket %[3]s --credentials /credentials /mnt
test "$(cat /mnt/new-file)" = kernel-created
/overlay-test remount
rm /mnt/go-link
test ! -L /mnt/go-link
test "$(readlink /mnt/new-link)" = overlay-source
test "$(stat -c %%a /mnt)" = 700
test "$(dd if=/readonly/overlay-source bs=1 skip=1048580 count=1)" = L
test "$(dd if=/mnt/overlay-source bs=1 skip=1048580 count=1)" = Q
umount /mnt
if /mount.kstqr --uri %[1]s --bucket %[4]s --readonly-bucket %[3]s --whitelist other --credentials /credentials /fresh; then exit 1; fi
/mount.kstqr --uri %[1]s --bucket %[4]s --readonly-bucket %[3]s --whitelist allowed,work/ --credentials /credentials /fresh
/overlay-test sibling
if echo blocked > /fresh/go.txt; then exit 1; fi
if chmod 0600 /fresh/go.txt; then exit 1; fi
echo allowed > /fresh/allowed
mkdir /fresh/work
echo allowed > /fresh/work/new
if mkdir /fresh/other; then exit 1; fi
/mount.kstqr --uri %[1]s --bucket %[2]s --readonly-bucket %[3]s --credentials /credentials /mnt
/overlay-test
umount /mnt
# Exercise tightly bounded cache pressure separately from the remote-write
# assertions at their original 8KiB budget. The C probe requires observing
# real invalidation work and rejects any native I/O from that worker.
/mount.kstqr --uri %[1]s --bucket %[2]s --readonly-bucket %[3]s --credentials /credentials --metadata-cache-bytes 512 /mnt
/overlay-cache-quiet --lower-pressure
umount /mnt
/mount.kstqr --uri %[1]s --bucket %[2]s --readonly-bucket %[3]s --credentials /credentials --metadata-cache-bytes 8192 /mnt
/mount.kstqr --uri %[1]s --bucket %[2]s --readonly-bucket %[3]s --credentials /credentials /other
/overlay-cache-quiet --overlay-updates
umount /other
umount /mnt
umount /fresh
umount /readonly
mkdir /run
mount -t tmpfs tmpfs /run
/bin/stqr-boot-root 10.0.2.2 %[5]s %[6]s /mnt
test "$(stat -f -c %%t /mnt)" = 53545152
echo boot-handshake > /mnt/handshake
if pidof stqr-boot-root mount.kstqr; then exit 1; fi
test "$(wget -qO- http://10.0.2.2:%[5]s/status)" = true
sync
umount /mnt
for attempt in 1 2 3 4 5; do test "$(wget -qO- http://10.0.2.2:%[5]s/status)" = false && break; sleep 1; done
test "$(wget -qO- http://10.0.2.2:%[5]s/status)" = false
umount /run
/mount.kstqr --uri %[1]s --bucket %[7]s --readonly-bucket %[3]s --init --whitelist work/,allowed,allowed --credentials /credentials /fresh
mkdir /fresh/work
echo initialized > /fresh/work/native
umount /fresh
if /mount.kstqr --uri %[1]s --bucket %[7]s --readonly-bucket %[3]s --whitelist wrong --credentials /credentials /fresh; then exit 1; fi
/mount.kstqr --uri %[1]s --bucket %[7]s --readonly-bucket %[3]s --whitelist allowed,work/ --credentials /credentials /fresh
test "$(cat /fresh/work/native)" = initialized
umount /fresh
rmmod kstqr
if dmesg | grep -E 'BUG:|WARNING:|Oops:|KASAN:'; then exit 1; fi
echo KSTQR_VM_PASS
trap - EXIT
poweroff -f
`, endpoint, nativeUpperID.String(), client.ID(b.ID()).String(), policyID.String(), controlURL.Port(), strings.Repeat("a", 64), client.ID(empty.ID()).String())
	}

	if os.Getenv("STQR_KERNEL_PLAIN_BIND") == "1" {
		run("cc", "-static", "-O2", "-Wall", "-Wextra", "-Werror", "-o", filepath.Join(initrdRoot, "plain-bind"), filepath.Join(root, "tests/plain_bind.c"))
		plainScript := fmt.Sprintf(`
/mount.kstqr --uri %[1]s --bucket %[2]s --credentials /plain-credentials /mnt
/mount.kstqr --uri %[1]s --bucket %[2]s --credentials /plain-credentials /other
/plain-bind
umount /other
umount /mnt
`, endpoint, plainBindID.String())
		// Run the existing complete suite after the added regression, including
		// interrupted transaction recovery and its host-side assertions.
		init = strings.Replace(init, "insmod /kstqr.ko\n", "insmod /kstqr.ko\n"+plainScript, 1)
	}

	if os.Getenv("STQR_KERNEL_EDIT_RETRY") == "1" {
		probe := fmt.Sprintf("echo KSTQR_EDIT_RETRY_MOUNT_BEGIN\n/mount.kstqr --uri %s --bucket %s --credentials /credentials /mnt\necho KSTQR_EDIT_RETRY_WRITE_BEGIN\n/edit-retry %s\necho KSTQR_EDIT_RETRY_UNMOUNT_BEGIN\numount /mnt\n", endpoint, editRetryID.String(), endpoint)
		init = strings.Replace(init, "insmod /kstqr.ko\n", "insmod /kstqr.ko\n"+probe, 1)
	}

	if os.Getenv("STQR_KERNEL_OVERLAY_PROOF") == "1" {
		run("cc", "-static", "-O2", "-Wall", "-Wextra", "-Werror", "-o", filepath.Join(initrdRoot, "overlay-proof"), filepath.Join(root, "tests/overlay_proof.c"))
		init = fmt.Sprintf(`#!/bin/sh
set -eu
export PATH=/bin
/bin/busybox --install -s /bin
trap 'echo KSTQR_VM_FAIL; poweroff -f' EXIT
mount -t proc proc /proc
mount -t sysfs sys /sys
mount -t devtmpfs dev /dev
ip link set lo up
ip link set eth0 up
ip addr add 10.0.2.15/24 dev eth0
ip route add default via 10.0.2.2
insmod /kstqr.ko
/mount.kstqr --uri %[1]s --bucket %[2]s --readonly-bucket %[3]s --credentials /credentials /mnt
/overlay-proof warm
/overlay-proof quiet
wget -qO- %[1]s/__kstqr_test/overlay-proof/replace
sleep 1
/overlay-proof recover
wget -qO- %[1]s/__kstqr_test/overlay-proof/reconnect
sleep 1
/overlay-proof recover
umount /mnt
rmmod kstqr
if dmesg | grep -E 'BUG:|WARNING:|Oops:|KASAN:'; then exit 1; fi
echo KSTQR_OVERLAY_PROOF_PASS
echo KSTQR_VM_PASS
trap - EXIT
poweroff -f
`, endpoint, nativeUpperID.String(), client.ID(b.ID()).String())
		if os.Getenv("STQR_KERNEL_OVERLAY_ATTRS") == "1" {
			run("cc", "-static", "-O2", "-Wall", "-Wextra", "-Werror", "-o", filepath.Join(initrdRoot, "overlay-attrs"), filepath.Join(root, "tests/overlay_attrs.c"))
			start := strings.Index(init, "/overlay-proof warm\n")
			end := strings.Index(init[start:], "umount /mnt\n") + start
			init = init[:start] + "/overlay-attrs " + endpoint + "\n" + init[end:]
		}
		// Individual cases let the original predicate serve as an independent
		// failing control for cursor changes and subscription replacement.
		switch os.Getenv("STQR_KERNEL_OVERLAY_PROOF_CASE") {
		case "", "all":
		case "replace":
			init = strings.Replace(init, fmt.Sprintf("wget -qO- %s/__kstqr_test/overlay-proof/reconnect\nsleep 1\n/overlay-proof recover\n", endpoint), "", 1)
		case "reconnect":
			init = strings.Replace(init, fmt.Sprintf("wget -qO- %s/__kstqr_test/overlay-proof/replace\nsleep 1\n/overlay-proof recover\n", endpoint), "", 1)
		default:
			t.Fatal("unknown overlay proof case")
		}
	}

	if os.Getenv("STQR_KERNEL_CACHE_NEGATIVE") == "1" {
		run("cc", "-static", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2", "-o", filepath.Join(initrdRoot, "cache-negative"), filepath.Join(root, "tests/cache_negative_invalidation.c"))
		init = fmt.Sprintf(`#!/bin/sh
set -eu
export PATH=/bin
/bin/busybox --install -s /bin
trap 'echo KSTQR_VM_FAIL; poweroff -f' EXIT
mount -t proc proc /proc
mount -t sysfs sys /sys
mount -t devtmpfs dev /dev
mkdir -p /sys/kernel/tracing
ip link set lo up
ip link set eth0 up
ip addr add 10.0.2.15/24 dev eth0
ip route add default via 10.0.2.2
insmod /kstqr.ko
/mount.kstqr --uri %[1]s --bucket %[2]s --readonly-bucket %[3]s --credentials /credentials /mnt
/mount.kstqr --uri %[1]s --bucket %[2]s --readonly-bucket %[3]s --credentials /credentials /other
/cache-negative
umount /other
umount /mnt
rmmod kstqr
if dmesg | grep -E 'BUG:|WARNING:|Oops:|KASAN:'; then exit 1; fi
echo KSTQR_VM_PASS
trap - EXIT
poweroff -f
`, endpoint, nativeUpperID.String(), client.ID(b.ID()).String())
	}

	if os.Getenv("STQR_KERNEL_CACHE_RETENTION") == "1" {
		hot, e := fs.Create(ctx, client.FilesystemRootID(), "retention-hot", 0644, 0, 0, false)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = fs.WriteAt(ctx, hot.ID, bytes.Repeat([]byte("H"), 65536), 0); e != nil {
			t.Fatal(e)
		}
		for group := 0; group < 66; group++ {
			dir, e := fs.Create(ctx, client.FilesystemRootID(), fmt.Sprintf("retention-%02d", group), 0755, 0, 0, true)
			if e != nil {
				t.Fatal(e)
			}
			for number := 0; number < 32; number++ {
				if _, e = fs.Create(ctx, dir.ID, fmt.Sprintf("file-%02d", number), 0644, 0, 0, false); e != nil {
					t.Fatal(e)
				}
			}
		}
		upper, _ := createProtocolBucket(t, s, "retention-upper")
		upperID := client.ID(upper.ID())
		uc, e := client.Dial(ctx, host.URL, admin.Username, admin.Password, upperID, "fs")
		if e != nil {
			t.Fatal(e)
		}
		if _, e = client.OpenOverlayFilesystem(ctx, conn, uc, client.OverlayOptions{Create: true, LowerBucketID: client.ID(b.ID())}); e != nil {
			t.Fatal(e)
		}
		if e = uc.Sync(ctx); e != nil {
			t.Fatal(e)
		}
		uc.Close()
		run("cc", "-static", "-O2", "-Wall", "-Wextra", "-Werror", "-o", filepath.Join(initrdRoot, "cache-retention"), filepath.Join(root, "tests/cache_retention.c"))
		init = fmt.Sprintf(`#!/bin/sh
set -eu
export PATH=/bin
/bin/busybox --install -s /bin
trap 'echo KSTQR_VM_FAIL; poweroff -f' EXIT
mount -t proc proc /proc
echo 30 > /proc/sys/kernel/hung_task_timeout_secs
mount -t sysfs sys /sys
mount -t devtmpfs dev /dev
ip link set lo up
ip link set eth0 up
ip addr add 10.0.2.15/24 dev eth0
ip route add default via 10.0.2.2
insmod /kstqr.ko
/mount.kstqr --uri %[1]s --bucket %[2]s --readonly-bucket %[3]s --credentials /credentials /mnt
/mount.kstqr --uri %[1]s --bucket %[2]s --readonly-bucket %[3]s --credentials /credentials /other
/cache-retention
umount /other
umount /mnt
rmmod kstqr
if dmesg | grep -E 'BUG:|WARNING:|Oops:|KASAN:'; then exit 1; fi
echo KSTQR_VM_PASS
trap - EXIT
poweroff -f
`, endpoint, upperID.String(), client.ID(b.ID()).String())
	}

	if os.Getenv("STQR_KERNEL_OUTAGE") == "1" {
		cold, e := fs.Create(ctx, client.FilesystemRootID(), "outage-cold", 0644, 0, 0, false)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = fs.WriteAt(ctx, cold.ID, bytes.Repeat([]byte("R"), 65536), 0); e != nil {
			t.Fatal(e)
		}
		if _, e = fs.Create(ctx, client.FilesystemRootID(), "append-once", 0644, 0, 0, false); e != nil {
			t.Fatal(e)
		}
		if e = conn.Sync(ctx); e != nil {
			t.Fatal(e)
		}
		busyCold, e := fs.Create(ctx, client.FilesystemRootID(), "busy-cold", 0644, 0, 0, false)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = fs.WriteAt(ctx, busyCold.ID, bytes.Repeat([]byte("B"), 65536), 0); e != nil {
			t.Fatal(e)
		}
		if e = conn.Sync(ctx); e != nil {
			t.Fatal(e)
		}
		mutable, e := fs.Create(ctx, client.FilesystemRootID(), "busy-mutable", 0644, 0, 0, false)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = fs.WriteAt(ctx, mutable.ID, bytes.Repeat([]byte("M"), 65536), 0); e != nil {
			t.Fatal(e)
		}
		for i := 0; i < 12; i++ {
			file, err := fs.Create(ctx, client.FilesystemRootID(), fmt.Sprintf("parallel-cold-%d", i), 0644, 0, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = fs.WriteAt(ctx, file.ID, bytes.Repeat([]byte("P"), 4096), 0); err != nil {
				t.Fatal(err)
			}
		}
		if e = conn.Sync(ctx); e != nil {
			t.Fatal(e)
		}
		native, control, fixture := startKernelOutageFixture(t, s)
		t.Cleanup(func() {
			if !fixture.recoveryChecked.Load() {
				t.Error("parallel readers did not coalesce transport recovery")
			}
			if !fixture.busyChecked.Load() {
				t.Error("transient 503 did not preserve the live owner connection")
			}
			if !fixture.busySyncChecked.Load() || !fixture.busyDeleteChecked.Load() {
				t.Error("SYNC/DELETE transient replies did not preserve the live owner connection")
			}
			if fixture.pauses.Load() != 2 || fixture.drops.Load() != 1 {
				t.Errorf("outage fixture did not exercise both failures: pauses=%d dropped_replies=%d", fixture.pauses.Load(), fixture.drops.Load())
			}
		})
		run("cc", "-static", "-O2", "-Wall", "-Wextra", "-Werror", "-o", filepath.Join(initrdRoot, "outage-test"), filepath.Join(root, "tests/outage.c"))
		init = fmt.Sprintf(`#!/bin/sh
set -eu
export PATH=/bin
/bin/busybox --install -s /bin
trap 'echo KSTQR_VM_FAIL; poweroff -f' EXIT
mount -t proc proc /proc
echo 30 > /proc/sys/kernel/hung_task_timeout_secs
mount -t sysfs sys /sys
mount -t devtmpfs dev /dev
ip link set lo up
ip link set eth0 up
ip addr add 10.0.2.15/24 dev eth0
ip route add default via 10.0.2.2
insmod /kstqr.ko
/mount.kstqr --uri %[1]s --bucket %[2]s --credentials /credentials /mnt
/outage-test %[3]s mixed-busy
umount /mnt
# Finish orphan cleanup and its accepted writes before a fresh read-outage
# mount, so the recovery oracle does not invent durability for background I/O.
/mount.kstqr --uri %[1]s --bucket %[2]s --credentials /credentials /mnt
/outage-test %[3]s
umount /mnt
rmmod kstqr
if dmesg | grep -E 'BUG:|WARNING:|Oops:|KASAN:'; then exit 1; fi
echo KSTQR_VM_PASS
trap - EXIT
poweroff -f
`, native, client.ID(b.ID()).String(), control)
	}
	var encryptedID client.ID
	if selectedMode == "ENCRYPTED" {
		draft := newTestBucket(t, "kernel-encrypted")
		create := client.Encoder{B: bucketPolicyBody(t, draft)}
		create.Bool(true)
		if _, status, _ := adminBucketMessage(t, s, client.BucketCreate, create.B); status != 201 {
			t.Fatal("encrypted create", status)
		}
		encryptedID = client.ID(draft.ID())
		frame, e := client.SealForCredential(user.PublicKey, bytes.Repeat([]byte{0x42}, 32))
		if e != nil {
			t.Fatal(e)
		}
		grant := client.Encoder{}
		grant.ID(encryptedID)
		grant.ID(client.ID(uid))
		grant.U32(uint32(BucketAllPermissions))
		grant.Text(hex.EncodeToString(frame))
		if _, status, _ := adminBucketMessage(t, s, client.BucketGrant, grant.B); status != 200 {
			t.Fatal("encrypted grant", status)
		}
		// Reuse the non-admin test identity. Exercise many GCM frames, an
		// unaligned overwrite and a fresh connection after unmount.
		prefix, _, ok := strings.Cut(init, "insmod /kstqr.ko\n")
		if !ok {
			t.Fatal("missing module setup")
		}
		init = prefix + fmt.Sprintf(`insmod /kstqr.ko
/mount.kstqr --uri %[1]s --bucket %[2]s --credentials /readonly-credentials --init /mnt
dd if=/dev/zero of=/mnt/profile bs=4096 count=32
printf desktop | dd of=/mnt/profile bs=1 seek=4094 conv=notrunc
sync
umount /mnt
/mount.kstqr --uri %[1]s --bucket %[2]s --credentials /readonly-credentials /mnt
test "$(dd if=/mnt/profile bs=1 skip=4094 count=7 2>/dev/null)" = desktop
umount /mnt
rmmod kstqr
if dmesg | grep -E 'BUG:|WARNING:|Oops:|KASAN:'; then exit 1; fi
echo KSTQR_VM_PASS
trap - EXIT
poweroff -f
`, endpoint, encryptedID.String())
	}
	// Exercise names through the real kernel parameter parser and native upgrade;
	// raw object tests and other fixture buckets retain hexadecimal IDs.
	init = strings.ReplaceAll(init, "--bucket "+b.ID().String()+" ", "--bucket kernel-vm ")
	init = strings.ReplaceAll(init, "--readonly-bucket "+b.ID().String()+" ", "--readonly-bucket kernel-vm ")
	// Some hosted CPUs report these two boot advisories before /init even
	// runs. Keep them in the serial log. Every kernel WARN, including any
	// after module loading, must still fail the test.
	const bootFilter = `awk '/kstqr: loading/{loaded=1} !loaded && /^\[ *[0-9.]+\] (RETBleed: WARNING: Spectre v2 mitigation leaves CPU vulnerable to RETBleed attacks, data leaks possible!|Speculative Return Stack Overflow: WARNING: See https:\/\/kernel[.]org\/doc\/html\/latest\/admin-guide\/hw-vuln\/srso[.]html for mitigation options[.])$/ {next} {print}'`
	init = strings.ReplaceAll(init, "if dmesg | grep -E", "if dmesg | "+bootFilter+" | grep -E")
	if preload.Len() > 0 {
		init = strings.Replace(init, "insmod /kstqr.ko\n", preload.String()+"insmod /kstqr.ko\n", 1)
	}
	if selectedMode == "UDP_GET" {
		init = strings.ReplaceAll(init, "insmod /kstqr.ko\n", "insmod /kstqr.ko udp_get=1\n")
	}
	if err = os.WriteFile(filepath.Join(initrdRoot, "init"), []byte(init), 0755); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(t.TempDir(), "initrd.cpio")
	out, err := os.Create(archive)
	if err != nil {
		t.Fatal(err)
	}
	pack := exec.CommandContext(ctx, "sh", "-c", "find . -print0 | cpio --null -o -H newc --owner=0:0")
	pack.Dir = initrdRoot
	pack.Stdout = out
	var packErr bytes.Buffer
	pack.Stderr = &packErr
	err = pack.Run()
	out.Close()
	if err != nil {
		t.Fatalf("cpio: %v %s", err, packErr.String())
	}
	// The complete static probe set and debug module no longer fit while
	// unpacking into the old 512 MiB guest. Keep room for the AIO stress
	// buffers as well as initramfs and the running kernel.
	guestMemory := "1024M"
	guestCPUs := "2"
	if os.Getenv("STQR_KERNEL_TCG") == "1" {
		guestCPUs = "1"
	}
	args := []string{"-machine", "q35", "-m", guestMemory, "-smp", guestCPUs, "-display", "none", "-serial", "stdio", "-monitor", "none", "-no-reboot", "-kernel", image, "-initrd", archive, "-append", "console=ttyS0 panic=1 oops=panic panic_on_warn=1 rdinit=/init loglevel=6", "-nic", "user,model=virtio-net-pci"}
	if os.Getenv("STQR_KERNEL_TCG") != "1" {
		args = append(args, "-enable-kvm", "-cpu", "host")
	}
	vm := exec.CommandContext(ctx, "qemu-system-x86_64", args...)
	var captured bytes.Buffer
	var writer io.Writer = &captured
	if logPath := os.Getenv("STQR_KERNEL_LOG"); logPath != "" {
		log, e := os.OpenFile(logPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
		if e != nil {
			t.Fatal(e)
		}
		defer log.Close()
		writer = io.MultiWriter(writer, log)
	}
	vm.Stdout, vm.Stderr = writer, writer
	err = vm.Run()
	output := captured.Bytes()
	if os.Getenv("STQR_KERNEL_PLAIN_BIND") == "1" {
		if !strings.Contains(string(output), "KSTQR_PLAIN_DIRECTORY_MOUNTS_PASS") {
			t.Fatalf("plain directory mount retention test did not pass: %v\n%s", err, output)
		}
		if !strings.Contains(string(output), "KSTQR_PLAIN_BIND_PASS") {
			t.Fatalf("plain bind test did not pass: %v\n%s", err, output)
		}
		t.Log("KSTQR_PLAIN_BIND_PASS")
		t.Log("KSTQR_PLAIN_DIRECTORY_MOUNTS_PASS")
	}

	if os.Getenv("STQR_KERNEL_CACHE_RETENTION") == "1" && !strings.Contains(string(output), "KSTQR_CACHE_RETENTION_PASS") {
		t.Fatalf("cache retention test did not pass: %v\n%s", err, output)
	}
	if os.Getenv("STQR_KERNEL_EDIT_RETRY") == "1" {
		if !strings.Contains(string(output), "KSTQR_EDIT_RETRY_PASS") {
			t.Fatalf("edit retry test did not pass: %v\n%s", err, output)
		}
		t.Log("KSTQR_EDIT_RETRY_PASS")
	}
	if os.Getenv("STQR_KERNEL_OUTAGE") == "1" && !strings.Contains(string(output), "KSTQR_OUTAGE_PASS") {
		t.Fatalf("outage test did not pass: %v\n%s", err, output)
	}
	if err != nil || !strings.Contains(string(output), "KSTQR_VM_PASS") || strings.Contains(string(output), "KSTQR_VM_FAIL") {
		t.Fatalf("kernel VM: %v\n%s", err, output)
	}
	if selectedMode == "UDP_GET" {
		n := s.udpGetBytes.Load()
		if n == 0 {
			t.Fatal("kernel read used no UDP data")
		}
		t.Logf("kernel UDP payload bytes: %d", n)
		return
	}
	if selectedMode == "DAMAGED" {
		if !bytes.Contains(output, []byte("KSTQR_DAMAGED_METADATA_PASS")) {
			t.Fatal("missing damaged metadata probe")
		}
		for id, expected := range damaged {
			actual, _, e := conn.Get(ctx, id)
			if e != nil || !bytes.Equal(actual, expected) {
				t.Fatalf("damaged object %x changed: %v", id, e)
			}
		}
		return
	}
	if selectedMode == "ENCRYPTED" {
		conn, e := client.Dial(ctx, host.URL, user.Name, "bucket-test-password", encryptedID, "fs")
		if e != nil {
			t.Fatal(e)
		}
		defer conn.Close()
		fs, e := client.OpenFilesystem(ctx, conn, client.FSOptions{})
		if e != nil {
			t.Fatal(e)
		}
		info, e := fs.Lookup(ctx, client.FilesystemRootID(), "profile")
		if e != nil {
			t.Fatal(e)
		}
		want := make([]byte, 32*4096)
		copy(want[4094:], "desktop")
		got := make([]byte, len(want))
		if n, e := fs.ReadAt(ctx, info.ID, got, 0); e != nil || n != len(want) || !bytes.Equal(got, want) {
			t.Fatalf("encrypted kernel to Go read: %d bytes, %v", n, e)
		}
		return
	}
	if os.Getenv("STQR_KERNEL_POSTRESTART_PIN") == "1" {
		if !strings.Contains(string(output), "KSTQR_POSTRESTART_PIN_PASS") {
			t.Fatal("postrestart PIN fixture did not complete")
		}
		for _, line := range strings.Split(string(output), "\n") {
			if strings.Contains(line, "POSTRESTART_") {
				t.Log(strings.TrimSpace(line))
			}
		}
		return
	}

	if os.Getenv("STQR_KERNEL_ASYNC_UNPIN") == "1" {
		if !strings.Contains(string(output), "KSTQR_ASYNC_UNPIN_PASS") {
			t.Fatal("async UNPIN fixture did not complete")
		}
		for _, line := range strings.Split(string(output), "\n") {
			if strings.Contains(line, "KSTQR_ASYNC_UNPIN") {
				t.Log(strings.TrimSpace(line))
			}
		}
		return
	}

	if os.Getenv("STQR_KERNEL_SHARED_PINS") == "1" {
		if !strings.Contains(string(output), "KSTQR_SHARED_PINS_PASS") {
			t.Fatal("shared PIN fixture did not complete")
		}
		for _, line := range strings.Split(string(output), "\n") {
			if strings.Contains(line, "KSTQR_SHARED_PINS") {
				t.Log(strings.TrimSpace(line))
			}
		}
		return
	}

	if os.Getenv("STQR_KERNEL_OVERLAY_ATTRS") == "1" {
		if !strings.Contains(string(output), "KSTQR_OVERLAY_ATTRS_PASS") {
			t.Fatal("overlay attrs oracle failed")
		}
		for _, line := range strings.Split(string(output), "\n") {
			if strings.Contains(line, "overlay-attrs") {
				t.Log(strings.TrimSpace(line))
			}
		}
		return
	}
	if os.Getenv("STQR_KERNEL_OVERLAY_PROOF") == "1" {
		if !strings.Contains(string(output), "KSTQR_OVERLAY_PROOF_PASS") {
			t.Fatal("overlay proof regression did not finish")
		}
		for _, line := range strings.Split(string(output), "\n") {
			if strings.Contains(line, "overlay-proof:") {
				t.Log(strings.TrimSpace(line))
			}
		}
		return
	}

	if os.Getenv("STQR_KERNEL_REFERENCE_LIMIT") == "1" {
		if !strings.Contains(string(output), "KSTQR_REFERENCE_LIMIT_PASS") {
			t.Fatal("dynamic reference admission probe did not complete")
		}
		// Admission must not make space by dropping or changing protected roots.
		raw, _, readErr := conn.Get(ctx, legacyReferenceRootID())
		if readErr != nil {
			t.Fatal("read protected reference holders after VM", readErr)
		}
		entries, decodeErr := decodeObjectReferences(raw, b.ID())
		if decodeErr != nil {
			t.Fatal("decode protected reference holders after VM", decodeErr)
		}
		retained := make(map[objectReferenceEntry]int, len(entries))
		for _, entry := range entries {
			retained[entry]++
		}
		for i, entry := range referenceLimitSeed {
			if retained[entry] != 1 {
				t.Fatalf("protected dependency holder %d changed or disappeared: exact matches=%d", i, retained[entry])
			}
		}
		t.Logf("protected dependency holders unchanged after VM: %d", len(referenceLimitSeed))
		for _, line := range strings.Split(string(output), "\n") {
			if strings.Contains(line, "reference-limit:") || strings.Contains(line, "KSTQR_REFERENCE_LIMIT_PASS") {
				t.Log(strings.TrimSpace(line))
			}
		}
		return
	}

	if os.Getenv("STQR_KERNEL_CACHE_NEGATIVE") == "1" {
		if !strings.Contains(string(output), "KSTQR_NEGATIVE_INVALIDATION_PASS") {
			t.Fatalf("negative invalidation probe did not pass: %s", output)
		}
		for _, line := range strings.Split(string(output), "\n") {
			if strings.Contains(line, "negative-cache:") || strings.Contains(line, "KSTQR_NEGATIVE_INVALIDATION_PASS") {
				t.Log(strings.TrimSpace(line))
			}
		}
		return
	}

	if selectedMode == "INOTIFY" {
		if !bytes.Contains(output, []byte("KSTQR_INOTIFY_CROSS_MOUNT_PASS")) {
			t.Fatal("missing cross-mount inotify result")
		}
		t.Log("KSTQR_INOTIFY_CROSS_MOUNT_PASS")
		return
	}
	if os.Getenv("STQR_KERNEL_DIRECTORY_CACHE") == "1" {
		if !strings.Contains(string(output), "KSTQR_DIRECTORY_CACHE_PASS") {
			t.Fatalf("guarded directory cache regression failed: %s", output)
		}
		for _, line := range strings.Split(string(output), "\n") {
			if strings.Contains(line, "KSTQR_DIRECTORY_CACHE") {
				t.Log(strings.TrimSpace(line))
			}
		}
		return
	}

	if os.Getenv("STQR_KERNEL_CACHE_REOPEN") == "1" {
		if !strings.Contains(string(output), "KSTQR_CACHE_REOPEN_PASS") || !strings.Contains(string(output), "KSTQR_LOCAL_IO_PASS") {
			t.Fatal("cache reopen probe did not complete")
		}
		for _, line := range strings.Split(string(output), "\n") {
			if strings.Contains(line, "KSTQR_CACHE_REOPEN") || strings.Contains(line, "KSTQR_LOCAL_IO_PASS") {
				t.Log(strings.TrimSpace(line))
			}
		}
		return
	}

	if os.Getenv("STQR_KERNEL_RESTART_ONLY") == "1" {
		if !strings.Contains(string(output), "KSTQR_CRASH_RECONNECT_PASS") {
			t.Fatal("targeted restart regression did not complete")
		}
		t.Log("Readonly reopen and fresh accepted writes survive restart; lost prefixes remain unconfirmed")
		return
	}
	if os.Getenv("STQR_KERNEL_OVERLAY") == "1" {
		if !strings.Contains(string(output), "KSTQR_LEGACY_LOCAL_INDEX_PASS") {
			t.Fatal("legacy local-index read/mmap oracle missing")
		}
		t.Log("KSTQR_LEGACY_LOCAL_INDEX_PASS")
		if !strings.Contains(string(output), "KSTQR_ATOMIC_CHECKPOINT_PASS") {
			t.Fatal("overlay atomic checkpoint probe missing")
		}
		t.Log("KSTQR_ATOMIC_CHECKPOINT_PASS")
		if !strings.Contains(string(output), "KSTQR_SPARSE_WRITEBACK_PASS") {
			t.Fatal("overlay sparse writeback probe missing")
		}
		t.Log("KSTQR_SPARSE_WRITEBACK_PASS")
		uc, e := client.Dial(ctx, host.URL, admin.Username, admin.Password, nativeUpperID, "fs")
		if e != nil {
			t.Fatal(e)
		}
		o, e := client.OpenOverlayFilesystem(ctx, conn, uc, client.OverlayOptions{LowerBucketID: client.ID(b.ID())})
		if e != nil {
			t.Fatal(e)
		}
		file, e := o.Lookup(ctx, client.FilesystemRootID(), "overlay-source")
		if e != nil {
			t.Fatal(e)
		}
		data := make([]byte, 2<<20)
		if n, e := o.ReadAt(ctx, file.ID, data, 0); e != nil || n != len(data) {
			t.Fatal(n, e)
		}
		expected := bytes.Repeat([]byte("L"), 2<<20)
		expected[1048580] = 'Q'
		expected[4096] = 'M'
		expected[4097] = 'M'
		if !bytes.Equal(data, expected) {
			t.Fatal("partial lower references changed unrelated content")
		}
		if _, e = o.Lookup(ctx, client.FilesystemRootID(), "go-link"); e == nil {
			t.Fatal("whiteout missing")
		}
		link, e := o.Lookup(ctx, client.FilesystemRootID(), "new-link")
		if e != nil {
			t.Fatal(e)
		}
		if target, e := o.Readlink(ctx, link.ID); e != nil || string(target) != "overlay-source" {
			t.Fatal(string(target), e)
		}
		if x, e := o.GetXattr(ctx, client.FilesystemRootID(), "user.native"); e != nil || string(x) != "directory" {
			t.Fatal("directory xattr", string(x), e)
		}
		watcher.Close()
		deadline := time.Now().Add(3 * time.Second)
		for {
			s.wsMu.Lock()
			connected := 0
			for ws := range s.sockets {
				if ws.authorization != nil && ws.authorization.bucket != nil && ws.authorization.bucket.ID() == volume.ID(nativeUpperID) {
					connected++
				}
			}
			s.wsMu.Unlock()
			if connected <= 1 || time.Now().After(deadline) {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if _, e := uc.CheckOverlayFilesystem(ctx, conn, client.ID(b.ID())); e != nil {
			t.Fatal("native overlay fsck", e)
		}

		uc.Close()
		t.Log("Native STOR/STOM kernel overlay, lazy range copy-up, whitelist, Go compatibility and boot lifetime passed")
		return
	}

	if os.Getenv("STQR_KERNEL_LOOP") == "1" {
		if !strings.Contains(string(output), "KSTQR_SQUASHFS_PASS") {
			t.Fatal("loop/squashfs probe did not complete")
		}
		for _, line := range strings.Split(string(output), "\n") {
			if strings.Contains(line, "KSTQR_SQUASHFS_") || strings.Contains(line, "stqr: cache_hits=") {
				t.Log(strings.TrimSpace(line))
			}
		}
		return
	}

	if os.Getenv("STQR_KERNEL_READ_WINDOW") == "1" {
		for _, line := range strings.Split(string(output), "\n") {
			if strings.Contains(line, "KSTQR_READ_") || strings.Contains(line, "stqr: cache_hits=") {
				t.Log(strings.TrimSpace(line))
			}
		}
		return
	}

	if adaptive && !strings.Contains(string(output), "KSTQR_ADAPTIVE_PASS") {
		t.Fatal("missing adaptive benchmark result")
	}
	if benchmark {
		for _, line := range strings.Split(string(output), "\n") {
			if adaptive && (strings.Contains(line, "KSTQR_") || strings.Contains(line, "stqr_cache:")) || strings.Contains(line, "KSTQR_BENCH ") || strings.Contains(line, "KSTQR_WRITE_BENCH ") || strings.Contains(line, "stqr: cache_hits=") {
				t.Log(strings.TrimSpace(line))
			}
		}
		if writeBenchmark {
			for rep := 0; rep < 3; rep++ {
				for _, test := range []struct {
					name   string
					length int
					data   byte
				}{{"direct", 8 << 20, 'D'}, {"dense", 1 << 20, 'M'}, {"commit4k", 4096, 'f'}} {
					file, err := fs.Lookup(ctx, client.FilesystemRootID(), fmt.Sprintf("wb-%s-%d", test.name, rep))
					if err != nil {
						t.Fatal(err)
					}
					data := make([]byte, test.length)
					n, err := fs.ReadAt(ctx, file.ID, data, 0)
					if err != nil || n != len(data) || !bytes.Equal(data, bytes.Repeat([]byte{test.data}, len(data))) {
						t.Fatalf("post-exit writeback validation %s: %d %v", test.name, n, err)
					}
				}
			}
			if _, err := conn.CheckFilesystem(ctx); err != nil {
				t.Fatal(err)
			}
		}
		return
	}
	if os.Getenv("STQR_KERNEL_OUTAGE") == "1" {
		file, e := fs.Lookup(ctx, client.FilesystemRootID(), "append-once")
		if e != nil {
			t.Fatal(e)
		}
		data := make([]byte, 4)
		n, e := fs.ReadAt(ctx, file.ID, data, 0)
		if e != nil || n != 4 || string(data) != "once" {
			t.Fatal("uncertain append was applied more than once", string(data), e)
		}
		return
	}
	if os.Getenv("STQR_KERNEL_CACHE_RETENTION") == "1" {
		t.Log("Cache pressure, retained mapped data, remote copy-up and clean unload passed")
		return
	}
	t.Log("Standalone kernel mount, Go interoperability, filesystem operations and clean unload passed")
	entries, err := fs.ReadDir(ctx, client.FilesystemRootID())
	if err != nil {
		t.Fatal(err)
	}
	var kernel client.ObjectID
	for _, entry := range entries {
		if entry.Name == "kernel.txt" {
			if entry.Kind != client.FSRegular {
				t.Fatalf("kernel directory hint = %d", entry.Kind)
			}
			kernel = entry.ID
		}
	}
	if kernel == (client.ObjectID{}) {
		t.Fatal("kernel-created file is missing")
	}
	data := make([]byte, 16)
	n, err := fs.ReadAt(ctx, kernel, data, 0)
	if err != nil || n != 16 || string(data) != "written by kstqr" {
		t.Fatalf("Go read: %q %d %v", data, n, err)
	}
	recovered, err := fs.Lookup(ctx, client.FilesystemRootID(), "mmap-error")
	if err != nil {
		t.Fatal(err)
	}
	recoveredData := make([]byte, (1<<20)+37)
	n, err = fs.ReadAt(ctx, recovered.ID, recoveredData, 0)
	expectedRecovery := bytes.Repeat([]byte("r"), len(recoveredData))
	copy(expectedRecovery, []byte("recovered"))
	if err != nil || n != len(recoveredData) || !bytes.Equal(recoveredData, expectedRecovery) {
		t.Fatalf("multi-batch failed-writeback recovery did not persist every page: %d %v", n, err)
	}
	link, err := fs.Lookup(ctx, client.FilesystemRootID(), "kernel-link")
	if err != nil || link.Kind != client.FSSymlink {
		t.Fatal(link, err)
	}
	if target, err := fs.Readlink(ctx, link.ID); err != nil || string(target) != "kernel.txt" {
		t.Fatal(string(target), err)
	}
	if value, err := fs.GetXattr(ctx, file.ID, "user.kernel"); err != nil || string(value) != "kernel metadata" {
		t.Fatal(string(value), err)
	}
	if info, err := fs.Stat(ctx, file.ID); err != nil || info.Nlink != 2 {
		t.Fatal(info, err)
	}
	initialized, err := client.Dial(ctx, host.URL, admin.Username, admin.Password, client.ID(empty.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer initialized.Close()
	initializedFS, err := client.OpenFilesystem(ctx, initialized, client.FSOptions{})
	if err != nil {
		t.Fatal(err)
	}
	initializedFile, err := initializedFS.Lookup(ctx, client.FilesystemRootID(), "new.txt")
	if err != nil {
		t.Fatal(err)
	}
	expected := []byte("initialized-by-kernel\n")
	actual := make([]byte, len(expected))
	if n, err := initializedFS.ReadAt(ctx, initializedFile.ID, actual, 0); err != nil || n != len(expected) || !bytes.Equal(actual, expected) {
		t.Fatalf("kernel initialized filesystem: %q %v", actual, err)
	}
	if _, err = initialized.CheckFilesystem(ctx); err != nil {
		t.Fatal(err)
	}

	// No kernel connection remains, so the normal Go collector can validate every
	// published inode, segment index and namespace intent produced by the module.
	result, err := conn.CheckFilesystem(ctx)
	if err != nil {
		t.Fatalf("post-kernel fsck: %+v %v", result, err)
	}
}
