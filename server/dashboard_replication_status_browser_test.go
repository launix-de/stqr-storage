// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"os"
	"os/exec"
	"testing"
	"time"
)

func TestDashboardReplicationDeficitBrowser(t *testing.T) {
	if os.Getenv("STQR_TEST_BROWSER_MODULE") == "" {
		t.Skip("set STQR_TEST_BROWSER_MODULE for Playwright")
	}
	source, target := startAutomaticDaemonPair(t, false)
	for _, node := range []*daemonTestNode{source, target} {
		addTestVolume(t, node.node, "replica-data", "hdd", 8<<20)
	}
	awaitReplicaDestinations(t, source.node, 2)
	storage := storagePolicy(DefaultBucketPolicy())
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 3, ACK: "all"}
	group := volume.ID(client.NewRequestID())
	centralPGRequest(t, source.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	bucket := replicaTestBucket(t, source.node, group, "degraded-three")
	credentials := source.node.cfg.Auth.BootstrapAdmin
	input, _ := json.Marshal(map[string]string{"url": source.node.cfg.Node.Advertise, "username": credentials.Username, "password": credentials.Password, "bucket": bucket.ID().String(), "group": group.String()})
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "dashboard_replication_status_browser.mjs")
	cmd.Stdin = bytes.NewReader(input)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("replication deficit browser: %v\n%s", err, output)
	}
	t.Log(string(output))
}
