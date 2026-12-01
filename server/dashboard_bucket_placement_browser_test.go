// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestDashboardBucketPlacementBrowser(t *testing.T) {
	if os.Getenv("STQR_TEST_BROWSER_MODULE") == "" {
		t.Skip("set STQR_TEST_BROWSER_MODULE for Playwright")
	}
	source, target := startAutomaticDaemonPair(t, true)
	for _, node := range []*daemonTestNode{source, target} {
		addTestVolume(t, node.node, "data", "hdd", 16<<20)
	}
	awaitReplicaDestinations(t, source.node, 2)
	group := volume.ID(client.NewRequestID())
	storage := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, source.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	first := replicaTestBucket(t, source.node, group, "bucket-placement-first")
	second := replicaTestBucket(t, source.node, group, "bucket-placement-shared")
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	credentials := source.node.cfg.Auth.BootstrapAdmin
	object := client.ObjectID{1}
	for _, b := range []*Bucket{first, second} {
		c, err := client.Dial(ctx, source.node.cfg.Node.Advertise, credentials.Username, credentials.Password, client.ID(b.ID()), "fs")
		if err != nil {
			t.Fatal(err)
		}
		_, err = c.Put(ctx, object, []byte("before replica increase"), client.PutOptions{})
		c.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	runBrowser := func(verifyOnly bool) {
		t.Helper()
		input, _ := json.Marshal(map[string]any{"url": source.node.cfg.Node.Advertise, "username": credentials.Username, "password": credentials.Password, "bucket": first.ID().String(), "shared": second.ID().String(), "verifyOnly": verifyOnly})
		cmd := exec.CommandContext(ctx, "node", "dashboard_bucket_placement_browser.mjs")
		cmd.Stdin = bytes.NewReader(input)
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("bucket placement browser: %v\n%s", err, output)
		}
		t.Log(string(output))
	}
	runBrowser(false)
	for _, b := range []*Bucket{first, second} {
		d := b.Describe()
		want := uint16(1)
		if b == first {
			want = 2
		}
		if d.DesiredPolicy != nil || d.Policy.PlacementGroup != group.String() || d.Policy.Redundancy.Replicas != want {
			t.Fatal("bucket copy override did not complete", d)
		}
		if b == second {
			continue
		}
		follower, err := target.node.Bucket(b.ID())
		if err != nil {
			t.Fatal(err)
		}
		data, _, err := follower.Get(ctx, userPrincipal(t, source.node), volume.ObjectID(object))
		if err != nil || string(data) != "before replica increase" {
			t.Fatal("existing data did not reach new replica", string(data), err)
		}
	}
	mask, _ := source.node.placementGroups.Load().mask(group.String(), 0)
	if mask.Storage.Redundancy.Replicas != 1 {
		t.Fatal("bucket override changed the PG minimum", mask)
	}
	target = restartDaemonTestNode(t, target)
	awaitReplicaDestinations(t, source.node, 2)
	runBrowser(true)
}
