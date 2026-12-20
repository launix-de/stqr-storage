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
	s := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, true).node
	addTestVolume(t, s, "data", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, s, "idle-s3")
	ctx := context.Background()
	api, closeAPI, err := s.openS3(ctx, b, userPrincipal(t, s))
	if err != nil {
		t.Fatal(err)
	}

	payload := bytes.Repeat([]byte("x"), 1<<20)
	if _, err := api.Put(ctx, "object", bytes.NewReader(payload), uint64(len(payload)), client.S3PutOptions{}); err != nil {
		t.Fatal(err)
	}
	closeAPI()
	volumes := append(b.allVolumes(), s.system)
	type traffic struct{ reads, writes uint64 }
	snapshot := func() []traffic {
		io := b.ioSnapshot()
		out := []traffic{{io.LogicalReadBytes, io.LogicalWriteBytes}}
		for _, v := range volumes {
			stats := v.IOStats()
			out = append(out, traffic{testStorageReadBytes(stats), stats.WriteBytes})
		}
		return out
	}
	before := snapshot()
	// Observe more than two former polling intervals.
	time.Sleep(2200 * time.Millisecond)
	for i, after := range snapshot() {
		if after != before[i] {
			t.Errorf("idle I/O at index %d (bucket, data volumes, system volume): %d bytes read, %d written", i, after.reads-before[i].reads, after.writes-before[i].writes)
		}
	}
}
