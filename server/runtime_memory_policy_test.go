// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestBundleMaxRAMChangesOnlyMemoryPolicy(t *testing.T) {
	original := systemManifest{Schema: 2, Sequence: 29, MaxRAMPercent: 25,
		QuotaProtocol: 1, ReplicationProtocol: 2, Generation: 7, Revision: 8,
		Buckets: []volume.ObjectID{{8}}, Cluster: client.ID{3}}
	raw, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	bundle := &systemBundle{Objects: make(map[volume.ObjectID][]byte)}
	bundle.Root = bundle.add(raw)
	previous := bundle.Root
	if err := setBundleMaxRAM(bundle, 40); err != nil {
		t.Fatal(err)
	}
	var got systemManifest
	if err := json.Unmarshal(bundle.Objects[bundle.Root], &got); err != nil {
		t.Fatal(err)
	}
	original.MaxRAMPercent = 40
	want, _ := json.Marshal(original)
	actual, _ := json.Marshal(got)
	if string(actual) != string(want) || bundle.Root == previous || string(bundle.Objects[previous]) != string(raw) {
		t.Fatal("policy update changed unrelated authority or overwrote its predecessor")
	}
}

func TestSystemMemoryPolicyOverridesLocalConfigAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.yaml")
	opts := Options{ConfigPath: path, values: map[string]string{"maxram": "25", "bootstrap-public-key": testBootstrapPublicKey()}}
	s, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if got := s.currentSystem.Load().manifest.MaxRAMPercent; got != 25 {
		t.Fatalf("bootstrap policy = %d", got)
	}
	actor, err := s.findAccount(s.running.Auth.BootstrapAdmin.Username)
	if err != nil {
		t.Fatal(err)
	}
	before := s.currentSystem.Load()
	if err := s.updateClusterMaxRAM(context.Background(), principal{}, 30); statusOf(err) != 403 {
		t.Fatalf("unauthenticated policy mutation: %v", err)
	}
	if s.currentSystem.Load() != before {
		t.Fatal("unauthenticated mutation changed committed authority")
	}
	if err := s.updateClusterMaxRAM(context.Background(), principal{User: actor}, 30); err != nil {
		t.Fatal(err)
	}
	committed := s.currentSystem.Load()
	if committed.manifest.MaxRAMPercent != 30 || committed.manifest.Sequence <= before.manifest.Sequence {
		t.Fatal("memory policy did not commit through system authority")
	}
	if got := s.configView()["config"].(Config).MaxRAMPercent; got != 30 {
		t.Fatalf("configuration API exposed stale bootstrap percentage: %d", got)
	}
	physical, effective, _ := s.memoryLimits()
	wantEffective := max(uint64(16<<20), physical/100*30+(physical%100)*30/100)
	if effective != wantEffective {
		t.Fatalf("committed memory cap not applied: %d", effective)
	}
	// Ordinary administration is prepared on a private metadata preview whose
	// bootstrap config can be stale. Capturing that preview must carry forward
	// the live committed percentage instead of restoring the local default.
	e := client.Encoder{}
	e.ID(client.NewRequestID())
	e.Text("memory-policy-regression-user")
	e.U8(0)
	e.Bool(false)
	public, err := client.NewPublicCredential("test-password")
	if err != nil {
		t.Fatal(err)
	}
	e.Text(public)
	_, status := s.dispatchAs(client.Message{Kind: client.Request, Opcode: client.UserCreate, ID: client.NewRequestID(), Body: e.B}, nil, principal{User: actor})
	if status != 201 {
		t.Fatalf("unrelated administrative update failed: %d", status)
	}
	if s.currentSystem.Load().manifest.MaxRAMPercent != 30 {
		t.Fatal("administrative preview replaced committed memory policy")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// A stale/different local startup setting must not replace the committed
	// percentage. Joiners use the same installed manifest path.
	opts.values["maxram"] = "40"
	s, err = Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	if s.currentSystem.Load().manifest.MaxRAMPercent != 30 {
		t.Fatal("local startup option replaced committed memory policy")
	}
	_, effective, _ = s.memoryLimits()
	if effective != wantEffective {
		t.Fatalf("restart ignored committed memory policy: %d", effective)
	}
}

func TestMemoryPolicyRejectsMixedAndInvalidUpdates(t *testing.T) {
	s := testServer(t)
	for _, patch := range []string{`{"maxram":null}`, `{"maxram":-1}`, `{"maxram":32,"name":"other"}`} {
		e := client.Encoder{}
		e.Text(patch)
		_, _, err, handled := s.executeMemoryPolicy(client.Message{Kind: client.Request, Opcode: client.NodeConfigSet, Body: e.B}, principal{})
		if !handled || statusOf(err) != 400 {
			t.Fatalf("invalid policy %s: handled=%t error=%v", patch, handled, err)
		}
	}
	e := client.Encoder{}
	e.Text(`{"name":"local"}`)
	if _, _, _, handled := s.executeMemoryPolicy(client.Message{Kind: client.Request, Opcode: client.NodeConfigSet, Body: e.B}, principal{}); handled {
		t.Fatal("ordinary node-local setting became a cluster operation")
	}
}
