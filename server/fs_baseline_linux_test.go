//go:build fsbaseline

package server

import (
	"net/http/httptest"
	"os"
	"testing"
)

// TestBaselineNode runs only inside the disposable benchmark guest.
func TestBaselineNode(t *testing.T) {
	if os.Getenv("STQR_BASELINE_GUEST") != "1" {
		t.Skip("requires the filesystem benchmark guest")
	}
	s := testServer(t)
	addTestVolume(t, s, "baseline", "hdd", 256<<20)
	createProtocolBucket(t, s, "fuse")
	createProtocolBucket(t, s, "kstqr")
	node := httptest.NewServer(s.Handler())
	defer node.Close()
	if err := os.WriteFile("/run/endpoint.tmp", []byte(node.URL+" "+s.cfg.Auth.BootstrapAdmin.Username+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename("/run/endpoint.tmp", "/run/endpoint"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.ReadFile("/run/stop"); err != nil {
		t.Fatal(err)
	}
}
