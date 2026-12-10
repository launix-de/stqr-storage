// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestUnlinkedVolumeHealth(t *testing.T) {
	s := testServer(t)
	op := addTestVolume(t, s, "unlinked", "hdd", 4<<20)
	m := s.volumes[op.VolumeID]
	check := func(status int, detail string) {
		t.Helper()
		r := httptest.NewRequest("GET", "http://localhost/api/health", nil)
		r.RemoteAddr = "127.0.0.1:1234"
		a := s.cfg.Auth.BootstrapAdmin
		r.Header = testAuthHeaders(t, s, a.Username, a.Password)
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		if w.Code != status || !strings.Contains(w.Body.String(), detail) {
			t.Fatalf("health %d: %s", w.Code, w.Body.String())
		}
	}
	check(200, "active")
	s.mu.Lock()
	m.config.PlacementGroupsPending = []string{defaultPlacementGroup.String()}
	s.mu.Unlock()
	if err := os.Remove(m.config.Path); err != nil {
		t.Fatal(err)
	}
	check(503, "data at risk on restart")
	snap := s.CollectStats(client.StatsFilter{})
	found := false
	for _, v := range snap.Volumes {
		if v.ID.String() == op.VolumeID {
			found = true
			if v.State != uint8(volume.Failed) || v.Health != 2 {
				t.Fatalf("stats: %+v", v)
			}
		}
	}
	if !found {
		t.Fatal("volume absent from stats")
	}
}
