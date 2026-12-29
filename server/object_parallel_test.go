// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

func TestObjectRequestsOnOneSocketUseIndependentVolumeLocks(t *testing.T) {
	for _, size := range []int{5, 2 << 20} {
		name := "inline"
		if size > 1<<20 {
			name = "stream"
		}
		t.Run(name, func(t *testing.T) { testIndependentVolumeQueries(t, bytes.Repeat([]byte{'x'}, size)) })
	}
}

func testIndependentVolumeQueries(t *testing.T, payload []byte) {
	node := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false)
	s := node.node
	leftVolume := addReplicaDataVolume(t, s, "left", "hdd", 8<<20)
	rightVolume := addReplicaDataVolume(t, s, "right", "hdd", 8<<20)
	bucket, _ := createProtocolBucket(t, s, "parallel-volumes")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	admin := s.cfg.Auth.BootstrapAdmin
	c, err := client.Dial(ctx, s.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(bucket.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	left, right := client.ObjectID{31: 1}, client.ObjectID{0: 0x81, 31: 2}
	// Numeric range placement and lock stripes are different dimensions. Choose
	// distinct low words and avoid intentional pool aliases with the right reader.
	actor := quotaPrincipal(t, s)
	readAdmission, err := acquireObjectAdmission(ctx, bucket, actor, volume.ObjectID(right), volume.ID{}, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	distinct := false
	for n := uint64(1); n <= stripelock.Count; n++ {
		binary.BigEndian.PutUint64(left[24:], n)
		if !readAdmission.guard.Covers(stripelock.Object(bucket.ID(), left), false) {
			distinct = true
			break
		}
	}
	readAdmission.Close()
	if !distinct {
		t.Fatal("reader mask leaves no independent object stripe")
	}

	for _, id := range []client.ObjectID{left, right} {
		if _, err := c.Put(ctx, id, []byte("before"), client.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	source, _, _, err := bucket.selectVolume(bucket.storageDescription(), volume.Key{Bucket: bucket.ID(), Object: volume.ObjectID(left)}, volume.ID{}, false)
	if err != nil {
		t.Fatal("resolve left physical owner", err)
	}
	target := rightVolume
	if source == rightVolume {
		target = leftVolume
	} else if source != leftVolume {
		t.Fatal("left object is outside the two-volume fixture")
	}
	before, _ := s.routingPatch(bucket.ID(), volume.ObjectID(right))
	lower, moving, err := client.SplitRange(before.Entries[0])
	if bytes.Compare(right[:], moving.Start[:]) < 0 {
		moving = lower
	}
	if err != nil {
		t.Fatal(err)
	}
	p, err := planRangeMove(before, moving, s.control.ledger.node, target.Identity().VolumeID, uint8(volume.HDD), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if !p.contains(volume.ObjectID(right)) || p.contains(volume.ObjectID(left)) {
		t.Fatal("fixture plan does not separate requested objects")
	}
	p = publishDaemonMove(t, ctx, s, p)
	if err := s.scopes.move(ctx, p); err != nil {
		t.Fatal(err)
	}
	for _, id := range []client.ObjectID{left, right} {
		if _, _, err := c.Get(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	actualRight, _, _, err := bucket.selectVolume(bucket.storageDescription(), volume.Key{Bucket: bucket.ID(), Object: volume.ObjectID(right)}, volume.ID{}, false)
	if err != nil || actualRight != target || actualRight == source {
		t.Fatal("fixture did not establish independent physical owners", err)
	}
	// The left request pauses on the actual native metadata mutex. No idle
	// Handle or process-wide stripe is retained by this observer fixture.
	hold := holdNativeMetadata(t, s, source)
	defer hold.Close()
	done := make(chan error, 1)
	go func() { _, err := c.Put(ctx, left, payload, client.PutOptions{}); done <- err }()
	waitForBlockedMetadataRequest(t, done)
	read, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	data, _, err := c.Get(read, right)
	if err != nil || string(data) != "before" {
		t.Fatal("independent query queued behind another volume", string(data), err)
	}
	if err := hold.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A storage-priority counter alone cannot prove that a streamed upload reached
// native selection. Inspect the blocked server phase, with no scheduling sleep.
func waitForBlockedMetadataRequest(t *testing.T, done <-chan error) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	buffer := make([]byte, 1<<20)
	for {
		select {
		case err := <-done:
			t.Fatalf("request escaped actual metadata pause: %v", err)
		default:
		}
		n := runtime.Stack(buffer, true)
		for _, stack := range strings.Split(string(buffer[:n]), "\n\n") {
			if strings.Contains(stack, ".(*Server).waitUserMetadata(") || strings.Contains(stack, ".(*Server).waitQuotaProtection(") || strings.Contains(stack, ".(*Bucket).beginMutationPayload(") && strings.Contains(stack, "volume.(*Volume).BeginPayload(") {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("blocked request did not reach native metadata selection/wait")
		}
		runtime.Gosched()
	}
}
