package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPrepareLoginsDoesNotEnumerateOrExportCredentials(t *testing.T) {
	path := filepath.Join(t.TempDir(), "login.json")
	if err := prepareLogins(config{URI: "http://127.0.0.1:7419", Username: "admin-secret", Password: "password-secret"}, path); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var plan map[string]any
	if err := json.Unmarshal(raw, &plan); err != nil {
		t.Fatal(err)
	}
	if len(plan) != 2 || plan["schema"] != float64(2) || plan["uri"] != "http://127.0.0.1:7419" || strings.Contains(string(raw), "secret") {
		t.Fatalf("unsafe login config: %s", raw)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("permissions: %v %v", info, err)
	}
}
