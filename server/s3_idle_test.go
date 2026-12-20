// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

func TestDaemonS3IdleBucketDoesNotReadObjects(t *testing.T) {
	// Use a production daemon. Transport-only fixtures used to skip housekeeping.
	s := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil).node
	addTestVolume(t, s, "data", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, s, "idle-s3")
	ctx := context.Background()
	api, closeAPI, err := s.openS3(ctx, b, userPrincipal(t, s))
	if err != nil {
		t.Fatal(err)
	}
	defer closeAPI()
	payload := bytes.Repeat([]byte("x"), 1<<20)
	if _, err := api.Put(ctx, "object", bytes.NewReader(payload), uint64(len(payload)), client.S3PutOptions{}); err != nil {
		t.Fatal(err)
	}
	before := b.ioSnapshot().LogicalReadBytes
	// Observe more than two former polling intervals.
	time.Sleep(2200 * time.Millisecond)
	if after := b.ioSnapshot().LogicalReadBytes; after != before {
		t.Fatalf("idle S3 bucket read %d bytes", after-before)
	}
}
