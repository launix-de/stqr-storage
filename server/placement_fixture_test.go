// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"
)

type daemonTestNode struct {
	node      *Server
	http      *http.Server
	listener  net.Listener
	automatic bool
	path      string
}

// Unlike transport fixtures, these use production Open and its default
// controller, bootstrap, automatic peer managers and metadata publication.
func startDaemonTestNode(t *testing.T, path string, config *Config, automatic ...bool) *daemonTestNode {
	t.Helper()
	_, bootstrapKey, keyErr := client.DeriveCredential("normal-admin-test-password", [16]byte{16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1})
	if keyErr != nil {
		t.Fatal(keyErr)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if config != nil {
		config.Node.Listen = ln.Addr().String()
		config.Node.Advertise = "http://" + ln.Addr().String()
		if err := saveConfig(path, *config); err != nil {
			ln.Close()
			t.Fatal(err)
		}
	} else {
		opts := Options{ConfigPath: path, values: map[string]string{"listen": ln.Addr().String(), "advertise": "http://" + ln.Addr().String(), "bootstrap-public-key": bootstrapKey}}
		cfg, err := loadConfig(path, opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := saveConfig(path, cfg); err != nil {
			t.Fatal(err)
		}
	}
	auto := len(automatic) > 0 && automatic[0]
	s, err := Open(Options{ConfigPath: path, manualRanges: !auto})
	if err != nil {
		ln.Close()
		t.Fatal(err)
	}
	s.mu.Lock()
	s.cfg.Auth.BootstrapAdmin.Password = "normal-admin-test-password"
	s.mu.Unlock()
	// Most daemon fixtures require a write-ready node. Availability during
	// cold recovery is tested independently through the real Run listener.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	err = s.WaitStorageReady(ctx)
	cancel()
	if err != nil {
		ln.Close()
		s.Close()
		t.Fatal(err)
	}
	h := &http.Server{Handler: s.Handler()}
	go h.Serve(ln)
	d := &daemonTestNode{node: s, http: h, listener: ln, path: path, automatic: auto}
	t.Cleanup(func() { d.close() })
	return d
}
func (d *daemonTestNode) close() { d.http.Close(); d.node.Close() }

func startAutomaticDaemonPair(t *testing.T, automatic ...bool) (*daemonTestNode, *daemonTestNode) {
	t.Helper()
	auto := len(automatic) == 0 || automatic[0]
	source := startDaemonTestNode(t, filepath.Join(t.TempDir(), "source.yaml"), nil, auto)
	cfg := copyConfig(source.node.cfg)
	cfg.Node.ID = newID()
	cfg.Node.Name = "extension-peer"
	cfg.Node.DataDir = "."
	cfg.Volumes = nil
	cfg.Peers = []PeerConfig{{NodeID: source.node.cfg.Node.ID, URL: source.node.cfg.Node.Advertise}}
	cfg.ControlVersion = 0
	cfg.RangeVersion = 0
	cfg.QuotaVersion = 0
	cfg.PeerDirectoryVersion = 0
	cfg.BucketCatalogVersion = 0
	cfg.PlacementGroupsVersion = 0
	cfg.JoinPending = true
	cfg.Auth.BootstrapAdmin = BootstrapAdmin{}
	target := startDaemonTestNode(t, filepath.Join(t.TempDir(), "target.yaml"), &cfg, auto)
	deadline := time.Now().Add(20 * time.Second)
	for {
		a, b := source.node.currentSystem.Load(), target.node.currentSystem.Load()
		if a != nil && b != nil && a.root == b.root && len(a.manifest.Membership.Members) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("automatic admission timed out")
		}
		time.Sleep(25 * time.Millisecond)
	}
	return source, target
}

func addReplicaThirdNode(t *testing.T, source *daemonTestNode) *daemonTestNode {
	t.Helper()
	expectedMembers := len(source.node.currentSystem.Load().manifest.Membership.Members) + 1
	source.node.mu.RLock()
	cfg := copyConfig(source.node.cfg)
	source.node.mu.RUnlock()
	seed := PeerConfig{NodeID: cfg.Node.ID, URL: cfg.Node.Advertise}
	cfg.Node.ID, cfg.Node.Name, cfg.Node.DataDir = newID(), "third", "."
	cfg.Volumes = nil
	cfg.Peers = []PeerConfig{seed}
	cfg.ControlVersion, cfg.RangeVersion, cfg.QuotaVersion, cfg.PeerDirectoryVersion, cfg.BucketCatalogVersion, cfg.PlacementGroupsVersion = 0, 0, 0, 0, 0, 0
	cfg.JoinPending = true
	cfg.Auth.BootstrapAdmin = BootstrapAdmin{}
	third := startDaemonTestNode(t, filepath.Join(t.TempDir(), "third.yaml"), &cfg, source.automatic)
	deadline := time.Now().Add(15 * time.Second)
	for {
		a, b := source.node.currentSystem.Load(), third.node.currentSystem.Load()
		if a != nil && b != nil && a.root == b.root && len(a.manifest.Membership.Members) == expectedMembers && !third.node.joinPending() {
			return third
		}
		if time.Now().After(deadline) {
			t.Fatal("third member did not join")
		}
		time.Sleep(25 * time.Millisecond)
	}
}
func awaitReplicaDestinations(t *testing.T, s *Server, count int) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		destinations, _ := s.scopes.destinations(BucketDescription{Policy: DefaultBucketPolicy()})
		if len(destinations) >= count {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("replica destination statistics missing")
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func addReplicaDataVolume(t *testing.T, s *Server, name, class string, size int64) *volume.Volume {
	t.Helper()
	op := addTestVolume(t, s, name, class, size)
	s.mu.RLock()
	managed := s.volumes[op.VolumeID]
	s.mu.RUnlock()
	if managed == nil {
		t.Fatal("new volume missing")
	}
	return managed.store
}
