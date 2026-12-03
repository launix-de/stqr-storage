// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestConnectTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"bucket is under exclusive maintenance"}`))
	}))
	defer server.Close()
	config := filepath.Join(t.TempDir(), "credentials.json")
	raw, err := json.Marshal(map[string]string{"uri": server.URL, "username": "user", "password": "private-password"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(config, raw, 0600); err != nil {
		t.Fatal(err)
	}
	prior := os.Args
	os.Args = []string{"stqr-nbd", "--config", config, "--bucket", "vm", "--connect-timeout", "80ms", "list"}
	defer func() { os.Args = prior }()
	started := time.Now()
	err = run()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected bounded 503 retry, got %v", err)
	}
	if !strings.Contains(err.Error(), "bucket is under exclusive maintenance") {
		t.Fatalf("lost the useful server reason: %v", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("startup deadline exceeded by %s", elapsed)
	}
}
