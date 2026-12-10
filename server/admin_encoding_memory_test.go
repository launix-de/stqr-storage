// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestAdminEncodingMemoryUserProjectionPressure(t *testing.T) {
	s := testServer(t)
	image := accountsImage{Schema: 1}
	for i := 0; i < 200; i++ {
		image.Users = append(image.Users, account{ID: volume.ID{14: byte(i), 15: 1}.String(), Name: fmt.Sprintf("name-%03d", i), Role: "USER"})
	}
	query := client.Encoder{}
	query.U16(1)
	query.Text("")
	query.U32(10)
	query.Text("")
	query.V(0)
	ctx, owner := httpMemoryFixture(t, 4096, 4096)
	before, _ := owner.pool.Usage()
	if _, _, err := userListPageContext(ctx, query.B, image, s); objectStatus(err) != 503 {
		t.Fatal("unpaid account projection", err)
	}
	if after, _ := owner.pool.Usage(); after != before {
		t.Fatal("projection refusal leaked", before, after)
	}
}
func TestAdminEncodingMemoryRealHTTPConfigPressure(t *testing.T) {
	s := testServer(t)
	quiesceProofFixture(s)
	pool := s.memoryBudgetPool()
	baseline, oldLimit := pool.Usage()
	pool.SetLimit(baseline + 4096)
	defer pool.SetLimit(oldLimit)
	m := client.Message{Kind: client.Request, Opcode: client.NodeConfigGet, ID: client.NewRequestID()}
	r := httptest.NewRequest("POST", "http://example.test/api/message", bytes.NewReader(client.EncodeMessage(m)))
	r.RemoteAddr = "127.0.0.1:12345"
	auth := s.cfg.Auth.BootstrapAdmin
	r.Header = testAuthHeaders(t, s, auth.Username, auth.Password)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 503 {
		t.Fatalf("config pressure status%d: %q", w.Code, w.Body.Bytes())
	}
	if after, _ := pool.Usage(); after != baseline {
		t.Fatal("HTTP metadata scope leaked", baseline, after)
	}
}
func TestAdminEncodingMemoryStatsCancellationAndPressure(t *testing.T) {
	s := testServer(t)
	ctx, owner := httpMemoryFixture(t, 4096, 4096)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.collectStatsMetadata(canceled, client.StatsFilter{}); err == nil {
		t.Fatal("canceled stats projection admitted")
	}
	owner.Close()
}

func TestAdminEncodingMemoryStatsCacheOwnsOnlyCurrentImage(t *testing.T) {
	s := testServer(t)
	quiesceProofFixture(s)
	s.publishStats()
	baseline, limit := s.memoryBudgetPool().Usage()
	var sequence uint64
	s.withLatestStats(func(snapshot *client.StatsSnapshot) {
		if snapshot == nil {
			t.Fatal("missing prepared snapshot")
		}
		sequence = snapshot.Sequence
	})
	for i := 0; i < 8; i++ {
		s.publishStats()
		if used, _ := s.memoryBudgetPool().Usage(); used != baseline {
			t.Fatal("replacement retained builder/old cache", baseline, used)
		}
	}
	var latest uint64
	s.withLatestStats(func(snapshot *client.StatsSnapshot) { latest = snapshot.Sequence })
	if latest <= sequence {
		t.Fatal("stats did not replace image")
	}
	s.memoryBudgetPool().SetLimit(baseline + 128)
	s.publishStats()
	s.withLatestStats(func(snapshot *client.StatsSnapshot) {
		if snapshot == nil || snapshot.Sequence != latest {
			t.Fatal("pressure fabricated/replaced cached stats")
		}
	})
	s.memoryBudgetPool().SetLimit(limit)
	s.publishStats()
	if used, _ := s.memoryBudgetPool().Usage(); used != baseline {
		t.Fatal("resumed producer leaked", baseline, used)
	}
}

func TestAdminEncodingMemoryCandidatesNativeResultHandoff(t *testing.T) {
	s := testServer(t)
	path := filepath.Join(s.volumesDir, "unclaimed-candidate")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = file.Truncate(1 << 20); err != nil {
		file.Close()
		t.Fatal(err)
	}
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, owner := httpMemoryFixture(t, 64<<20, 64<<20)
	baseline, _ := owner.pool.Usage()
	devices, cleanup, err := s.candidatesMetadata(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	found := false
	for _, device := range devices {
		if device.Path == path {
			found = true
		}
	}
	if !found {
		t.Fatal("unclaimed backing file missing from native candidates")
	}
	source, _ := owner.pool.Usage()
	if source <= baseline {
		t.Fatal("native returned projection has no memory owner")
	}
	frame, err := s.metadataJSON(ctx, devices)
	if err != nil {
		t.Fatal(err)
	}
	both, _ := owner.pool.Usage()
	cleanup()
	encoded, _ := owner.pool.Usage()
	if len(frame) == 0 || encoded >= both || encoded <= baseline {
		t.Fatal("native→JSON handoff lost/retained wrong allocation", baseline, source, both, encoded)
	}
	owner.Close()
	if used, _ := owner.pool.Usage(); used != 0 {
		t.Fatal("candidate consumer leaked", used)
	}
}
