// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestCowDetachSelectionRotatesPastUnfinishedBucket(t *testing.T) {
	peers := []BucketClonePeer{{Bucket: "parent", Direction: "parent"}}
	descriptions := []BucketDescription{
		{ID: "c", State: BucketDeleting, ClonePeers: peers},
		{ID: "a", State: BucketDeleting, ClonePeers: peers},
		{ID: "b", State: BucketActive, ClonePeers: peers},
	}
	for _, step := range []struct{ after, want string }{{"", "a"}, {"a", "c"}, {"c", "a"}} {
		d := nextCowDetachDescription(descriptions, step.after)
		if d == nil || d.ID != step.want {
			t.Fatalf("after %q: got %v, want %q", step.after, d, step.want)
		}
	}
}

// Publish the same durable deletion boundary as administration, but drive its
// pages explicitly so the interleaving does not depend on a worker/timer race.
func beginSteppedBackupDeletion(f *backupDeletionFixture) client.ID {
	f.t.Helper()
	d := f.buckets["backup-2.12"].Describe()
	operation := client.NewRequestID()
	d.State = BucketDeleting
	digest := sha256.Sum256([]byte("stepped COW deletion"))
	d.Receipts = append(d.Receipts, BucketReceipt{ID: operation.String(), Actor: userPrincipal(f.t, f.s).User.ID, Digest: fmt.Sprintf("%x", digest), Opcode: client.BucketDelete, Status: 202, Running: true})
	f.s.opMu.Lock()
	_, err := f.s.buckets.Save(d, d.Revision)
	f.s.opMu.Unlock()
	if err != nil {
		f.t.Fatal(err)
	}
	delete(f.images, "backup-2.12")
	return operation
}

func TestCOWRebaseDeletingChainDetachesLeafFirst(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "deleting-chain", "hdd", 16<<20)
	a, _ := createProtocolBucket(t, s, "deleting-chain-a")
	b, _ := createProtocolBucket(t, s, "deleting-chain-b")
	c, _ := createProtocolBucket(t, s, "deleting-chain-c")
	ctx := context.Background()
	actor := userPrincipal(t, s)
	object := volume.ObjectID{1}
	if _, err := a.Put(ctx, actor, object, []byte("survives"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]*Bucket{{a, b}, {b, c}} {
		e := client.Encoder{}
		e.ID(client.ID(pair[0].ID()))
		e.ID(client.ID(pair[1].ID()))
		if _, err := s.executeBucketCopy(ctx, client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}, actor); err != nil {
			t.Fatal(err)
		}
	}
	for _, bucket := range []*Bucket{b, c} {
		d := bucket.Describe()
		d.State = BucketDeleting
		if _, err := s.buckets.Save(d, d.Revision); err != nil {
			t.Fatal(err)
		}
	}
	if plan, ok := s.cowDeletionRebasePlan(c.Describe()); !ok || plan.parent != b.ID() || len(plan.children) != 0 {
		t.Fatal("deleting leaf must detach from deleting parent", plan, ok)
	}
	for _, bucket := range []*Bucket{c, b} {
		done, err := s.cowDetachStep(ctx, bucket.ID())
		if err != nil || !done {
			t.Fatal("deleting chain did not detach", bucket.ID(), done, err)
		}
		if len(bucket.Describe().ClonePeers) != 0 {
			t.Fatal("deleting bucket retained clone peers", bucket.ID())
		}
	}
	if got, _, err := a.Get(ctx, actor, object); err != nil || string(got) != "survives" {
		t.Fatal("surviving parent changed", string(got), err)
	}
}

func TestCOWRebaseConcurrentWritesAndBranching(t *testing.T) {
	f := newBackupDeletionFixture(t)
	f.buckets["data3"], _ = createProtocolBucket(t, f.s, "data3")
	f.images["data3"] = map[volume.ObjectID][]byte{}
	f.clone("backup-2.12", "data3")
	f.put("data3", "0", []byte("independent sibling"))
	operation := beginSteppedBackupDeletion(f)
	middle := f.buckets["backup-2.12"].ID()
	done, err := f.s.cowDetachStep(f.ctx, middle)
	if err != nil || done {
		t.Fatal("first delta page must yield", done, err)
	}
	f.s.cow.mu.Lock()
	progress := f.s.cow.detaches[middle]
	f.s.cow.mu.Unlock()
	if progress.after == nil || !progress.rebase {
		t.Fatal("missing real rebase cursor")
	}
	// Find a still-shared base object BELOW the completed cursor. Without the
	// native deleting-source fence, this P write creates a late M preimage and
	// the old cursor misses it; bypass would expose P's new bytes in both C's.
	found := false
	for id, before := range f.images["data"] {
		if bytes.Compare(id[:], progress.after[:]) >= 0 {
			continue
		}
		own, err := f.s.cowCaptureLocal(f.ctx, middle, id, true)
		if err != nil {
			t.Fatal(err)
		}
		if own != nil {
			own.close()
			continue
		}
		_, err = f.buckets["data"].Put(f.ctx, userPrincipal(t, f.s), id, []byte("late ancestor overwrite"), f.options())
		if statusOf(err) != 503 {
			t.Fatal("late source preservation must be retryable, not cross the cursor", err)
		}
		got, _, err := f.buckets["data"].Get(f.ctx, userPrincipal(t, f.s), id)
		if err != nil || !bytes.Equal(got, before) {
			t.Fatal("rejected ancestor write changed visible bytes", err)
		}
		own, err = f.s.cowCaptureLocal(f.ctx, middle, id, true)
		if err != nil || own != nil {
			own.close()
			t.Fatal("deleting source acquired a new boundary behind its cursor", err)
		}
		found = true
		break
	}
	if !found {
		t.Fatal("fixture has no shared object below the cursor")
	}
	// A parent write with an existing M boundary remains legal, and child
	// writes keep using ordinary accepted semantics while the copy is pending.
	f.put("data", "20", []byte("parent continues with a protected boundary"))
	var syncs uint64
	for _, v := range f.buckets["data2"].allVolumes() {
		syncs += v.IOStats().SyncOps
	}
	f.put("data2", "20", []byte("child wins during rebase"))
	f.put("data2", "during-rebase", []byte("child-only creation"))
	var after uint64
	for _, v := range f.buckets["data2"].allVolumes() {
		after += v.IOStats().SyncOps
	}
	if after != syncs {
		t.Fatal("ordinary accepted child writes introduced Sync", syncs, after)
	}
	f.check("during rebase")
	for steps := 0; !done && steps < 10; steps++ {
		done, err = f.s.cowDetachStep(f.ctx, middle)
		if err != nil {
			t.Fatal(err)
		}
	}
	if !done {
		t.Fatal("rebase did not finish")
	}
	f.s.opMu.Lock()
	err = f.s.bucketLifecycleOnce(middle)
	f.s.opMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	f.finishDeletion(operation)
	physical, err := f.s.cowCaptureLocal(f.ctx, f.buckets["data3"].ID(), backupObject("payload"), true)
	if err != nil || physical != nil {
		physical.close()
		t.Fatal("sibling lost base sharing", err)
	}
	f.sync()
	f.restart()
	f.check("restarted branching rebase")
	f.checkSharing("restarted branching rebase")
}

func TestCOWRebaseMissingCoverageAndCancellationKeepOldGraph(t *testing.T) {
	f := newBackupDeletionFixture(t)
	beginSteppedBackupDeletion(f)
	bucket := f.buckets["backup-2.12"].ID()
	g, err := f.s.cowTopology()
	if err != nil {
		t.Fatal(err)
	}
	proof, err := g.proof(bucket)
	if err != nil {
		t.Fatal(err)
	}
	plan, ok := f.s.cowDeletionRebasePlan(f.buckets["backup-2.12"].Describe())
	if !ok {
		t.Fatal("missing directed rebase plan")
	}
	ctx := context.WithValue(f.ctx, cowProofKey{}, proof)
	f.s.opMu.Lock()
	err = f.s.verifyCowRebase(ctx, bucket, plan)
	f.s.opMu.Unlock()
	if statusOf(err) != 503 {
		t.Fatal("unpreserved deltas must reject finalization", err)
	}
	cancelled, cancel := context.WithCancel(f.ctx)
	cancel()
	if done, err := f.s.cowDetachStep(cancelled, bucket); done || !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled copy proceeded", done, err)
	}
	current, err := f.s.cowTopology()
	if err != nil {
		t.Fatal(err)
	}
	got, err := current.proof(bucket)
	if err != nil || got != proof || len(f.buckets["backup-2.12"].Describe().ClonePeers) != 2 {
		t.Fatal("failed/cancelled rebase severed the old graph", err)
	}
	f.check("failed and cancelled rebase")
}

func TestCOWRebaseRootAndLeafDeletion(t *testing.T) {
	for _, root := range []bool{false, true} {
		t.Run(fmt.Sprintf("delete-root-%v", root), func(t *testing.T) {
			s := testServer(t)
			addTestVolume(t, s, "root-leaf", "hdd", 8<<20)
			parent, _ := createProtocolBucket(t, s, "parent")
			child, _ := createProtocolBucket(t, s, "child")
			actor := userPrincipal(t, s)
			ctx := context.Background()
			opt := func() volume.Options {
				return volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: true}
			}
			shared, changed, childOnly := backupObject("shared"), backupObject("changed"), backupObject("child-only")
			for _, id := range []volume.ObjectID{shared, changed} {
				if _, err := parent.Put(ctx, actor, id, []byte("base"), opt()); err != nil {
					t.Fatal(err)
				}
			}
			e := client.Encoder{}
			e.ID(client.ID(parent.ID()))
			e.ID(client.ID(child.ID()))
			if _, status, reply := adminBucketMessage(t, s, client.BucketClone, e.B); status != 200 {
				t.Fatal(status, reply)
			}
			for _, id := range []volume.ObjectID{changed, childOnly} {
				if _, err := child.Put(ctx, actor, id, []byte("child"), opt()); err != nil {
					t.Fatal(err)
				}
			}
			deleting, surviving := child, parent
			if root {
				deleting, surviving = parent, child
			}
			e = client.Encoder{}
			e.ID(client.ID(deleting.ID()))
			operation, status, reply := adminBucketMessage(t, s, client.BucketDelete, e.B)
			if status != 202 {
				t.Fatal(status, reply)
			}
			deadline := time.Now().Add(10 * time.Second)
			for {
				op, err := s.operation(operation.ID.String())
				if err != nil || op.State == "failed" || time.Now().After(deadline) {
					t.Fatal("root/leaf deletion failed", op, err)
				}
				if op.State == "fulfilled" {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if len(surviving.Describe().ClonePeers) != 0 {
				t.Fatal("last peer left an inheritance edge")
			}
			for _, id := range []volume.ObjectID{shared, changed, childOnly} {
				got, _, err := surviving.Get(ctx, actor, id)
				want := "base"
				if root && id != shared {
					want = "child"
				}
				if !root && id == childOnly {
					if !errors.Is(err, volume.ErrNotFound) {
						t.Fatal("deleted leaf leaked its private object into the parent", err)
					}
					physical, err := s.cowCaptureLocal(ctx, parent.ID(), id, true)
					if err != nil || physical != nil {
						physical.close()
						t.Fatal("leaf deletion materialized an unnecessary parent tombstone", err)
					}
				} else if err != nil || string(got) != want {
					t.Fatal("root/leaf deletion changed survivor", string(got), want, err)
				}
			}
		})
	}
}

func TestDirectedLeafDetachDoesNotWalkDelta(t *testing.T) {
	s := testServer(t)
	addTestVolume(t, s, "leaf-delta", "hdd", 16<<20)
	parent, _ := createProtocolBucket(t, s, "leaf-parent")
	child, _ := createProtocolBucket(t, s, "leaf-child")
	if err := referenceAdminClone(t, s, parent, child); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	actor := userPrincipal(t, s)
	for i := 1; i <= 70; i++ {
		if _, err := child.Put(ctx, actor, volume.ObjectID{byte(i)}, []byte("private"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
	}
	// A cold logical page on the parent must not enumerate its child's private keys.
	page, _, more, err := s.cowLogicalPage(ctx, parent.ID(), nil, 1, true)
	if err != nil || len(page) != 0 || more {
		t.Errorf("child-only keys forced extra parent pages: more=%v err=%v", more, err)
	}
	d := child.Describe()
	d.State = BucketDeleting
	if _, err := s.buckets.Save(d, d.Revision); err != nil {
		t.Fatal(err)
	}
	before := usageTestIO(s)
	done, err := s.cowDetachStep(ctx, child.ID())
	if err != nil || !done {
		t.Fatal("directed leaf with no inheritors must detach in one step", done, err)
	}
	if after := usageTestIO(s); after != before {
		t.Fatal("detaching a leaf touched object storage", before, after)
	}
	if len(parent.Describe().ClonePeers) != 0 || len(child.Describe().ClonePeers) != 0 {
		t.Fatal("edge remains")
	}
}
