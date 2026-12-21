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
	third := addReplicaThirdNode(t, source)
	nodes := []*daemonTestNode{source, target, third}
	for _, node := range nodes {
		addTestVolume(t, node.node, "replica-data", "hdd", 8<<20)
	}
	for _, node := range nodes {
		awaitReplicaDestinations(t, node.node, 3)
	}
	storage := storagePolicy(DefaultBucketPolicy())
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 3, ACK: "all"}
	group := volume.ID(client.NewRequestID())
	centralPGRequest(t, source.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	bucket := replicaTestBucket(t, source.node, group, "degraded-three")
	// A deficit can only arise after admission. Exclude an actual owner
	// and let the coordinator validate and publish both surviving copies.
	epoch := source.node.currentSystem.Load().manifest.Membership.Epoch
	victim := third.node.scopes.node
	third.close()
	e := client.Encoder{}
	e.V(1)
	e.ID(victim)
	e.Bool(true)
	e.Bool(true)
	e.U64(epoch)
	m := client.Message{Kind: client.Request, Opcode: client.ForceDisconnect, ID: client.NewRequestID(), Body: e.B}
	credentials := source.node.cfg.Auth.BootstrapAdmin
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(25 * time.Millisecond) {
		status, reply := bucketHTTPReply(t, source.node, m, credentials.Username, credentials.Password)
		if status == 200 {
			break
		}
		if status != 202 || time.Now().After(deadline) {
			op, _ := source.node.operation(m.ID.String())
			t.Fatal("exclude replica", status, op.Detail, reply)
		}
	}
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
