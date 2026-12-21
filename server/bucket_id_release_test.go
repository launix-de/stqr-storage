// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestDeletedBucketIDReleaseAndRecreate(t *testing.T) {
	s := startDaemonTestNode(t, t.TempDir()+"/release.yaml", nil, true).node
	addTestVolume(t, s, "bucket-id-release", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, s, "plain")
	id := b.ID()
	request := client.Encoder{}
	request.ID(client.ID(id))
	request.U64(0)
	if _, status, reply := adminBucketMessage(t, s, client.BucketReleaseID, request.B); status != 409 {
		t.Fatalf("released active namespace: HTTP %d: %v", status, reply)
	}
	deleteRequest := client.Encoder{}
	deleteRequest.ID(client.ID(id))
	if _, status, _ := adminBucketMessage(t, s, client.BucketDelete, deleteRequest.B); status != 202 {
		t.Fatalf("delete HTTP %d", status)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !b.Describe().DeletionComplete && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !b.Describe().DeletionComplete {
		t.Fatal("original namespace did not finish cleanup")
	}
	if _, status, reply := adminBucketMessage(t, s, client.BucketReleaseID, request.B); status != 200 {
		t.Fatal("release HTTP", status, reply)
	}
	if _, err := s.Bucket(id); err != ErrBucketNotFound {
		t.Fatal("released namespace is still published", err)
	}
	replacement, err := NewBucket(volume.ID(id), "encrypted-replacement")
	if err != nil {
		t.Fatal(err)
	}
	if _, status, reply := adminBucketMessage(t, s, client.BucketCreate, bucketPolicyBody(t, replacement)); status != 201 {
		t.Fatal("recreate HTTP", status, reply)
	}
	if got, err := s.Bucket(id); err != nil || got.Describe().Name != "encrypted-replacement" {
		t.Fatal("original ID was not reused", err)
	}
}

func TestConfidentialBucketIDReleaseAcrossCluster(t *testing.T) {
	first, second := startAutomaticDaemonPair(t, true)
	s := first.node
	addTestVolume(t, s, "data", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, s, "cluster-plaintext")
	id := b.ID()
	request := client.Encoder{}
	request.ID(client.ID(id))
	request.Bool(false)
	request.Bool(true)
	if _, status, reply := adminBucketMessage(t, s, client.BucketDelete, request.B); status != 202 {
		t.Fatal("confidential delete", status, reply)
	}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if left, err := s.buckets.Lookup(id); err == nil && left.Describe().DeletionComplete {
			if right, err := second.node.buckets.Lookup(id); err == nil && right.Describe().DeletionComplete {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, node := range []*Server{s, second.node} {
		got, err := node.buckets.Lookup(id)
		if err != nil || !got.Describe().DeletionComplete {
			t.Fatal("cluster cleanup incomplete", err)
		}
	}
	release := client.Encoder{}
	release.ID(client.ID(id))
	release.U64(0)
	if _, status, reply := adminBucketMessage(t, s, client.BucketReleaseID, release.B); status != 200 {
		t.Fatal("release", status, reply)
	}
	for _, node := range []*Server{s, second.node} {
		if _, err := node.Bucket(id); err != ErrBucketNotFound {
			t.Fatal("released namespace is still published", err)
		}
	}
}
