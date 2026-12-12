// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"os"
	"strings"
	"testing"
)

func TestLoadCredentialsFromStdin(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	previous := os.Stdin
	os.Stdin = reader
	defer func() { os.Stdin = previous }()
	secret := "private-test-secret"
	if _, err = writer.WriteString(`{"uri":"http://127.0.0.1:7419","username":"admin","password":"` + secret + `"}`); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	config, err := loadConfig("-")
	if err != nil || config.URI != "http://127.0.0.1:7419" || config.Username != "admin" || config.Password != secret {
		t.Fatal("stdin credentials not loaded", err)
	}
	_, err = loadConfig("-")
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatal("missing or leaked credentials error", err)
	}
}
