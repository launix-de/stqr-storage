// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestSafeAddUnknown(t *testing.T) {
	for _, kind := range []string{"foreign", "damaged", "unknown"} {
		t.Run(kind, func(t *testing.T) {
			s := testServer(t)
			path := filepath.Join(s.volumesDir, kind)
			if err := os.MkdirAll(s.volumesDir, 0700); err != nil {
				t.Fatal(err)
			}
			if kind == "unknown" {
				b := make([]byte, 1<<20)
				b[len(b)-1] = 1
				if err := os.WriteFile(path, b, 0600); err != nil {
					t.Fatal(err)
				}
			} else {
				v, err := volume.New(path, 1<<20, volume.HDD)
				if err != nil {
					t.Fatal(err)
				}
				if err = v.Bind(volume.ID{1}, volume.ID{2}); err != nil {
					t.Fatal(err)
				}
				if err = v.Close(); err != nil {
					t.Fatal(err)
				}
			}
			read := func() []byte {
				b, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				return b
			}
			before := read()
			if kind == "damaged" {
				before[0] ^= 255
				before[volume.PageSize] ^= 255
				if err := os.WriteFile(path, before, 0600); err != nil {
					t.Fatal(err)
				}
			}
			q := AddVolumeRequest{Name: kind, Path: path, Class: "hdd"}
			reject := func() string {
				t.Helper()
				_, err := s.AddVolume(newID(), q)
				if err == nil || statusOf(err) != 409 {
					t.Fatalf("expected refusal, got %v", err)
				}
				_, token, ok := strings.Cut(err.Error(), "format-if=")
				if !ok || len(token) != 64 || !bytes.Equal(read(), before) {
					t.Fatalf("unsafe probe %v", err)
				}
				return token
			}
			q.FormatIf = reject()
			if err := os.Rename(path, path+".original"); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, before, 0600); err != nil {
				t.Fatal(err)
			}
			q.FormatIf = reject()
			admin := s.cfg.Auth.BootstrapAdmin
			e := client.Encoder{B: existingVolumeBody(path)}
			e.Text(q.FormatIf)
			m := client.Message{Kind: client.Request, Opcode: client.VolumeAdd, ID: client.NewRequestID(), Body: e.B}
			for i := 0; i < 2; i++ {
				status, _ := bucketHTTPReply(t, s, m, admin.Username, admin.Password)
				if status != 201 || bytes.Equal(read(), before) {
					t.Fatalf("explicit format status %d", status)
				}

			}
		})
	}
}

func TestSafeAddUnfenced(t *testing.T) {
	s := testServer(t)
	path := filepath.Join(s.volumesDir, "unfenced")
	if err := os.MkdirAll(s.volumesDir, 0700); err != nil {
		t.Fatal(err)
	}
	v, err := volume.New(path, 1<<20, volume.HDD)
	if err != nil {
		t.Fatal(err)
	}
	cluster, _ := parseID(s.cfg.ClusterID)
	if err = v.Bind(cluster, volume.ID{11}); err != nil {
		t.Fatal(err)
	}
	if err = v.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	admin := s.cfg.Auth.BootstrapAdmin
	m := client.Message{Kind: client.Request, Opcode: client.VolumeAdd, ID: client.NewRequestID(), Body: existingVolumeBody(path)}
	status, reply := bucketHTTPReply(t, s, m, admin.Username, admin.Password)
	after, err := os.ReadFile(path)
	if err != nil || status != 409 || bytes.Contains(reply.Body, []byte("format-if=")) || !bytes.Equal(before, after) {
		t.Fatalf("unfenced disk: %d %v", status, err)
	}
}
