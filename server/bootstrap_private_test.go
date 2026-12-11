// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"gopkg.in/yaml.v3"
)

func TestReleasedBootstrapPasswordIsDiscardedOnYAMLLoad(t *testing.T) {
	var admin BootstrapAdmin
	if err := yaml.Unmarshal([]byte("username: admin\npassword: old-secret\n"), &admin); err != nil {
		t.Fatal(err)
	}
	if admin.Username != "admin" || admin.Password != "" {
		t.Fatal("released bootstrap password was retained")
	}
	if err := yaml.Unmarshal([]byte("username: admin\nunknown: value\n"), &admin); err == nil {
		t.Fatal("unknown bootstrap field was accepted")
	}
}

func TestInitialAdminCredentialNeverStoredPrivate(t *testing.T) {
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
	if err != nil || bytes.Contains(yaml, []byte(initial.Password)) || bytes.Contains(yaml, []byte("password:")) {
		t.Fatal("initial password was stored in YAML", err)
	}
	admin, err := s.findAccount(initial.Username)
	if err != nil {
		t.Fatal(err)
	}
	assertNoStoredPrivateKey := func() {
		t.Helper()
		var stored struct {
			Users []map[string]json.RawMessage `json:"users"`
		}
		if err := s.readStoredBlob("accounts", &stored); err != nil {
			t.Fatal(err)
		}
		if len(stored.Users) != 1 {
			t.Fatalf("unexpected account count: %d", len(stored.Users))
		}
		if _, present := stored.Users[0]["bootstrap_private_key"]; present {
			t.Fatal("initial private key was stored in admin bucket")
		}
	}
	assertNoStoredPrivateKey()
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
	if err != nil || admin.PublicKey != next {
		t.Fatal("initial key not retired", err)
	}
	assertNoStoredPrivateKey()
	if s.configView()["bootstrap_password_active"] == true {
		t.Fatal("stale initial password warning")
	}
}

func TestSaveConfigRetainsOnlyPublicCredentialOnJoinedNode(t *testing.T) {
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
	if err != nil || bytes.Contains(data, []byte("initial-secret")) {
		t.Fatal("initial password stored in YAML", err)
	}
}

func TestNewClusterRequiresClientGeneratedPublicCredential(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.yaml")
	if _, err := loadConfig(path, Options{ConfigPath: path, values: map[string]string{}}); err == nil {
		t.Fatal("server generated a bootstrap password or private key")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("bootstrap failure wrote a config file", err)
	}
}
