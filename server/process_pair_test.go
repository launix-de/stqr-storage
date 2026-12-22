// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Each subprocess reopens only its own config and volumes. No live server,
// cache or request ledger crosses the process boundary.
func TestStorageProcessHelper(t *testing.T) {
	path := os.Getenv("STQR_TEST_PROCESS_CONFIG")
	if path == "" {
		t.Skip("subprocess only")
	}
	ln, err := net.Listen("tcp", os.Getenv("STQR_TEST_PROCESS_ADDRESS"))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	s, err := Open(Options{ConfigPath: path, manualRanges: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// Only the primary sends replica RPCs. The parent can stop it at an
	// exact decision boundary, including before the client sees a result.
	call := s.replicas.call
	s.replicas.call = func(ctx context.Context, node client.ID, op uint16, body []byte) ([]byte, error) {
		if op == peerReplicaPrepare || op == peerReplicaCommit {
			if data, err := os.ReadFile(path + ".arm"); err == nil && string(data) == fmt.Sprint(op) {
				if err := os.Rename(path+".arm", path+".paused"); err != nil {
					return nil, err
				}
				<-s.ctx.Done()
				return nil, s.ctx.Err()
			}
		}
		return call(ctx, node, op, body)
	}
	h := &http.Server{Handler: s.Handler()}
	defer h.Close()
	go h.Serve(ln)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	if err = s.WaitStorageReady(ctx); err != nil {
		t.Fatal(err)
	}
	id, err := parseID(os.Getenv("STQR_TEST_PROCESS_BUCKET"))
	if err != nil {
		t.Fatal(err)
	}
	for {
		pm, ok := s.routingPatch(id, [32]byte{17})
		if ok && len(pm.Entries) == 1 && len(pm.Entries[0].Locations) == 2 {
			if os.Getenv("STQR_TEST_PROCESS_RESTART") == "yes" {
				// A successful client GET could otherwise be served by the surviving peer.
				local := false
				for _, loc := range pm.Entries[0].Locations {
					s.mu.RLock()
					m := s.volumes[loc.Volume.String()]
					s.mu.RUnlock()
					if m == nil {
						continue
					}
					h, e := m.store.Open(false)
					if e != nil {
						t.Fatal(e)
					}
					got, _, e := h.Get(volume.Key{Bucket: id, Object: volume.ObjectID{17}})
					h.Close()
					if e != nil || string(got) != "synced marker" {
						t.Fatalf("local replica after restart got %q: %v", got, e)
					}
					local = true
				}
				if !local {
					t.Fatal("no local owner")
				}
			}
			data := []byte(fmt.Sprint(pm.Entries[0].Locations))
			if err = os.WriteFile(path+".pending", data, 0600); err != nil {
				t.Fatal(err)
			}
			if err = os.Rename(path+".pending", path+".ready"); err != nil {
				t.Fatal(err)
			}
			break
		}
		if ctx.Err() != nil {
			t.Fatal("missing two-owner placement")
		}
		time.Sleep(20 * time.Millisecond)
	}
	<-s.ctx.Done()
}

type storageProcess struct {
	path, address, bucket string
	cmd                   *exec.Cmd
	done                  chan struct{}
	err                   error
}

func (p *storageProcess) start(t *testing.T) {
	t.Helper()
	if err := os.Remove(p.path + ".ready"); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	log, err := os.Create(p.path + ".log")
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestStorageProcessHelper$", "-test.timeout=120s")
	cmd.Env = append(os.Environ(), "STQR_TEST_PROCESS_CONFIG="+p.path, "STQR_TEST_PROCESS_ADDRESS="+p.address, "STQR_TEST_PROCESS_BUCKET="+p.bucket)
	if p.done != nil {
		cmd.Env = append(cmd.Env, "STQR_TEST_PROCESS_RESTART=yes")
	}
	cmd.Stdout, cmd.Stderr = log, log
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p.cmd = cmd
	p.done = make(chan struct{})
	go func() { p.err = cmd.Wait(); close(p.done) }()
	t.Cleanup(func() { p.stop(t) })
}
func (p *storageProcess) stop(t *testing.T) {
	t.Helper()
	if p.cmd == nil {
		return
	}
	_ = p.cmd.Process.Kill()
	select {
	case <-p.done:
		p.cmd = nil
	case <-time.After(5 * time.Second):
		t.Fatal("child did not exit", p.address)
	}
}
func (p *storageProcess) ready(t *testing.T) string {
	t.Helper()
	deadline := time.After(30 * time.Second)
	for {
		data, err := os.ReadFile(p.path + ".ready")
		if err == nil {
			return string(data)
		}
		select {
		case <-deadline:
			t.Fatal("placement timeout", p.address)
		case <-p.done:
			log, _ := os.ReadFile(p.path + ".log")
			t.Fatalf("startup %s: %v %s", p.address, p.err, log)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func processPair(t *testing.T) ([]*storageProcess, BootstrapAdmin, volume.ID, string) {

	// Bootstrap offline fixture files using the same controller as daemon tests.
	// All client operations below run exclusively against child processes.
	a, b := startAutomaticDaemonPair(t, false)
	addReplicaDataVolume(t, a.node, "first", "hdd", 16<<20)
	addReplicaDataVolume(t, b.node, "second", "hdd", 16<<20)
	awaitReplicaDestinations(t, a.node, 2)
	group := volume.ID(client.NewRequestID())
	policy := storagePolicy(DefaultBucketPolicy())
	policy.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
	centralPGRequest(t, a.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &policy})
	bucket := replicaTestBucket(t, a.node, group, "process-pair").ID()
	admin := a.node.cfg.Auth.BootstrapAdmin
	row, _ := a.node.placement.Load().lookup(client.ID(bucket), client.ObjectID{17})
	if row.Locations[0].Node != a.node.scopes.node {
		a, b = b, a
	}
	nodes := []*storageProcess{}
	for _, d := range []*daemonTestNode{a, b} {
		nodes = append(nodes, &storageProcess{path: d.path, address: d.listener.Addr().String(), bucket: bucket.String()})
		d.close()
	}
	for _, p := range nodes {
		p.start(t)
	}
	placement := nodes[0].ready(t)
	if nodes[1].ready(t) != placement {
		t.Fatal("owners disagree")
	}

	return nodes, admin, bucket, placement
}
func TestStorageProcessPair(t *testing.T) {
	nodes, admin, bucket, placement := processPair(t)
	check := func(p *storageProcess, write bool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		c, err := client.Dial(ctx, "http://"+p.address, admin.Username, admin.Password, client.ID(bucket), "fs")
		if err != nil {
			t.Fatal("connect", p.address, err)
		}
		defer c.Close()
		oid := client.ObjectID{17}
		if write {
			if _, err = c.Put(ctx, oid, []byte("synced marker"), client.PutOptions{}); err != nil {
				t.Fatal("write", err)
			}
			if err = c.Sync(ctx); err != nil {
				t.Fatal("sync", err)
			}
		}
		data, _, err := c.Get(ctx, oid)
		if err != nil || string(data) != "synced marker" {
			t.Fatalf("readback %s got %q: %v", p.address, data, err)
		}
	}
	check(nodes[0], true)
	check(nodes[1], false)
	for _, p := range nodes {
		p.stop(t)
		p.start(t)
		if p.ready(t) != placement {
			t.Fatal("placement changed on restart")
		}
		check(p, false)
	}
}

func TestStorageProcessFailureCleanup(t *testing.T) {
	var path, address string
	t.Run("invalid-config", func(t *testing.T) {
		path = filepath.Join(t.TempDir(), "invalid.yaml")
		if err := os.WriteFile(path, []byte("node: ["), 0600); err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		address = ln.Addr().String()
		ln.Close()
		p := &storageProcess{path: path, address: address}
		p.start(t)
		select {
		case <-p.done:
			if p.err == nil {
				t.Fatal("invalid configuration accepted")
			}
		case <-time.After(10 * time.Second):
			t.Fatal("startup did not fail")
		}
	})
	if _, err := os.Stat(filepath.Dir(path)); !os.IsNotExist(err) {
		t.Fatal("fixture directory leaked", err)
	}
	ln, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal("listener leaked", err)
	}
	ln.Close()
}
