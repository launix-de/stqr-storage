// SPDX-License-Identifier: GPL-3.0-only
//go:build rustintegration

package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestRustProtocol(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.Command("cargo", "build", "--locked", "--example", "interop", "--manifest-path", "../client/rust/Cargo.toml", "--target-dir", dir)
	if cache := os.Getenv("STQR_RUST_TARGET"); cache != "" {
		dir = cache
		cmd.Args[len(cmd.Args)-1] = dir
	}
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Rust build: %v\n%s", err, b)
	}
	run := func(t *testing.T, url, name, password, bucket, mode string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, filepath.Join(dir, "debug/examples/interop"))
		cmd.Env = append(os.Environ(), "URL="+url, "USER_NAME="+name, "PASSWORD="+password, "BUCKET="+bucket, "MODE="+mode)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("Rust client %v: %s", err, out)
		}
	}
	for _, mode := range []string{"plain", "encrypted"} {
		t.Run(mode, func(t *testing.T) {
			s, host := cTestHost(t)
			addTestVolume(t, s, "rust", "hdd", 64<<20)
			user := bucketProtocolUser(t, s)
			draft := newTestBucket(t, "rust")
			create := client.Encoder{B: bucketPolicyBody(t, draft)}
			create.Bool(mode == "encrypted")
			if _, status, _ := adminBucketMessage(t, s, client.BucketCreate, create.B); status != 201 {
				t.Fatal(status)
			}
			var frame []byte
			if mode == "encrypted" {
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
			grant.U32(uint32(BucketRead | BucketWrite | BucketDelete | BucketAppend))
			grant.Text(hex.EncodeToString(frame))
			if _, status, _ := adminBucketMessage(t, s, client.BucketGrant, grant.B); status != 200 {
				t.Fatal(status)
			}
			host.Start()
			run(t, host.URL, user.Name, "bucket-test-password", draft.ID().String(), mode)
			c, err := client.Dial(t.Context(), host.URL, user.Name, "bucket-test-password", client.ID(draft.ID()), "fs")
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			v, _, err := c.Get(t.Context(), client.ObjectID{0x10})
			if err != nil || string(v) != "Rust to Go" {
				t.Fatal(string(v), err)
			}
		})
	}
	t.Run("lost-append", func(t *testing.T) {
		s, proxy := cTestHost(t)
		addTestVolume(t, s, "retry", "hdd", 32<<20)
		b, _ := createProtocolBucket(t, s, "retry")
		attempts, dropped := lostMutationProxy(t, s, proxy, client.ObjectAccepted, 200, 1, false)
		admin := s.cfg.Auth.BootstrapAdmin
		run(t, proxy.URL, admin.Username, admin.Password, b.ID().String(), "retry")
		if attempts.Load() != 2 || dropped.Load() != 1 {
			t.Fatal("append reply was not replayed exactly once", attempts.Load(), dropped.Load())
		}
	})
	t.Run("split", func(t *testing.T) {
		source, target := startAutomaticDaemonPair(t, false)
		admin := source.node.cfg.Auth.BootstrapAdmin
		origin := addReplicaDataVolume(t, source.node, "data", "hdd", 32<<20)
		destination := addReplicaDataVolume(t, target.node, "data", "hdd", 32<<20)
		awaitReplicaDestinations(t, source.node, 2)
		b, _ := createProtocolBucket(t, source.node, "rust-split")
		before, _ := source.node.routingPatch(b.ID(), volume.ObjectID{0x90})
		_, moving, err := client.SplitRange(before.Entries[0])
		if err != nil {
			t.Fatal(err)
		}
		if before.Entries[0].Locations[0].Node == target.node.scopes.node {
			source, target = target, source
			origin, destination = destination, origin
		}
		plan, err := planRangeMove(before, moving, target.node.control.ledger.node, destination.Identity().VolumeID, uint8(volume.HDD), 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		splitNext(t, plan, source, target)
		if err = source.node.scopes.move(t.Context(), plan); err != nil {
			t.Fatal(err)
		}
		run(t, source.node.cfg.Node.Advertise, admin.Username, admin.Password, b.ID().String(), "split")
		var tunnels atomic.Int64
		handler := source.node.Handler()
		gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/bucket-tunnel" {
				tunnels.Add(1)
			}
			handler.ServeHTTP(w, r)
		}))
		defer gateway.Close()
		run(t, gateway.URL, admin.Username, admin.Password, b.ID().String(), "gateway")
		if tunnels.Load() == 0 {
			t.Fatal("remote owner bypassed gateway")
		}
		for i, v := range []*volume.Volume{origin, destination} {
			if !v.IsDurableThrough(v.Header().Generation) {
				t.Fatal("unconfirmed owner", i)
			}
			h, err := v.Open(false)
			if err != nil {
				t.Fatal(err)
			}
			data, _, err := h.Get(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{byte(16 + 128*i)}})
			h.Close()
			if err != nil || string(data) != []string{"owner A", "owner B"}[i] {
				t.Fatal(i, string(data), err)
			}
		}
	})
}
