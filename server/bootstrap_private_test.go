// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func TestInitialAdminCredentialIsRetiredOnPasswordChange(t *testing.T) {
	s, err := openTransportTestNode(Options{ConfigPath: filepath.Join(t.TempDir(), "node.yaml"), values: map[string]string{"system-volume-bytes": "262144"}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	initial := s.cfg.Auth.BootstrapAdmin
	if initial.Password == "" || initial.PublicKey == "" {
		t.Fatal("initial credential missing")
	}
	yaml, err := os.ReadFile(s.configPath)
	if err != nil || !bytes.Contains(yaml, []byte(initial.Password)) {
		t.Fatal("initial password not recoverable in YAML", err)
	}
	admin, err := s.findAccount(initial.Username)
	if err != nil {
		t.Fatal(err)
	}
	private, err := hex.DecodeString(admin.BootstrapPrivateKey)
	if err != nil || len(private) != 64 {
		t.Fatal("initial private key missing from admin bucket", err)
	}
	if s.configView()["bootstrap_password_active"] != true {
		t.Fatal("initial password warning missing")
	}
	next, err := client.NewPublicCredential("changed-admin-password")
	if err != nil {
		t.Fatal(err)
	}
	e := client.Encoder{}
	id, err := parseID(admin.ID)
	if err != nil {
		t.Fatal(err)
	}
	e.ID(client.ID(id))
	e.Text(next)
	if _, status := s.dispatchAs(userMessage(client.UserSetPassword, e), nil, userPrincipal(t, s)); status != 200 {
		t.Fatalf("password change: %d", status)
	}
	admin, err = s.findAccount(initial.Username)
	if err != nil || admin.PublicKey != next || admin.BootstrapPrivateKey != "" {
		t.Fatal("initial key not retired", err)
	}
	if s.configView()["bootstrap_password_active"] == true {
		t.Fatal("stale initial password warning")
	}
}

func TestSaveConfigRetainsInitialCredentialOnJoinedNode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.yaml")
	initial := Config{ClusterID: "cluster-a", Auth: AuthConfig{BootstrapAdmin: BootstrapAdmin{Username: "admin", Password: "initial-secret", PublicKey: "initial-public"}}}
	if err := saveConfig(path, initial); err != nil {
		t.Fatal(err)
	}
	joined := initial
	joined.Auth.BootstrapAdmin = BootstrapAdmin{}
	if err := saveConfig(path, joined); err != nil {
		t.Fatal(err)
	}
	marker := initialBootstrapMarker(path)
	if marker.Username != "admin" || marker.PublicKey != "initial-public" {
		t.Fatalf("bootstrap marker lost on joined node: %#v", marker)
	}
	data, err := os.ReadFile(path)
	if err != nil || !bytes.Contains(data, []byte("initial-secret")) {
		t.Fatal("initial password lost from YAML", err)
	}
}
