// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Keep the expected namespace images independent of COW traversal and physical
// records. Missing keys and present zero-length objects have different meanings.
type backupDeletionFixture struct {
	t       *testing.T
	s       *Server
	ctx     context.Context
	buckets map[string]*Bucket
	images  map[string]map[volume.ObjectID][]byte
	known   map[volume.ObjectID]bool
}

func backupObject(name string) volume.ObjectID {
	return volume.ObjectID(sha256.Sum256([]byte("backup-deletion/" + name)))
}

func newBackupDeletionFixture(t *testing.T, manual ...bool) *backupDeletionFixture {
	t.Helper()
	f := &backupDeletionFixture{t: t, s: startDaemonTestNode(t, t.TempDir()+"/backup.yaml", nil, len(manual) == 0).node, ctx: context.Background(), buckets: map[string]*Bucket{}, images: map[string]map[volume.ObjectID][]byte{}, known: map[volume.ObjectID]bool{}}
	addTestVolume(t, f.s, "backup-data", "hdd", 32<<20)
	for _, name := range []string{"data", "backup-1.12", "backup-2.12", "backup-3.12", "data2"} {
		f.buckets[name], _ = createProtocolBucket(t, f.s, name)
		f.images[name] = map[volume.ObjectID][]byte{}
	}
	// More than two detach pages; hashed IDs exercise the real inventory cursor.
	for i := range 80 {
		f.put("data", fmt.Sprint(i), []byte(fmt.Sprintf("day-1/object-%d", i)))
	}
	f.put("data", "empty", []byte{})
	f.put("data", "payload", bytes.Repeat([]byte{0xa5}, (64<<10)+13))
	f.clone("data", "backup-1.12")
	f.put("data", "0", []byte("day-2"))
	f.remove("data", "1")
	f.put("data", "new-day-2", []byte("created before second backup"))
	f.clone("data", "backup-2.12")
	// Preserve more than one page of physical middle-backup deltas. A
	// sharing-preserving detach scans M's records rather than the whole graph.
	for i := 10; i < 79; i++ {
		f.put("data", fmt.Sprint(i), []byte(fmt.Sprintf("day-3/object-%d", i)))
	}
	f.put("data", "0", []byte("day-3"))
	f.put("data", "2", []byte("changed after second backup"))
	f.put("data", "new-day-3", []byte("not in second backup"))
	f.clone("data", "backup-3.12")
	// The incident changes the live namespace, never the historical images.
	f.put("data", "0", []byte("compromised"))
	// A tombstone in the second backup must hide a newly recreated ancestor
	// object after that intermediate namespace has been removed as well.
	f.put("data", "1", []byte("recreated after second backup"))
	f.remove("data", "4")
	f.put("data", "incident-only", []byte("must not reach restored data"))
	f.clone("backup-2.12", "data2")
	f.put("data", "0", []byte("live data after restore"))
	f.remove("data", "5")
	f.put("data", "live-only", []byte("only in data"))
	f.put("data2", "0", []byte("recovered data after restore"))
	f.remove("data2", "6")
	f.put("data2", "restored-only", []byte("only in data2"))
	f.rangePut("data2", "3", 37, []byte("range beyond EOF"))
	id := backupObject("7")
	old := bytes.Clone(f.images["data2"][id][:4])
	if _, err := f.buckets["data2"].CAS(f.ctx, userPrincipal(t, f.s), id, 0, old, []byte("CAS!"), f.options()); err != nil {
		t.Fatal(err)
	}
	f.images["data2"][id] = append([]byte("CAS!"), f.images["data2"][id][4:]...)
	id = backupObject("8")
	if _, err := f.buckets["data2"].Trunc(f.ctx, userPrincipal(t, f.s), id, 31, f.options()); err != nil {
		t.Fatal(err)
	}
	expanded := make([]byte, 31)
	copy(expanded, f.images["data2"][id])
	f.images["data2"][id] = expanded
	f.check("before deletion")
	return f
}

func (f *backupDeletionFixture) options() volume.Options {
	return volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: true}
}

func (f *backupDeletionFixture) put(bucket, name string, data []byte) {
	f.t.Helper()
	id := backupObject(name)
	if _, err := f.buckets[bucket].Put(f.ctx, userPrincipal(f.t, f.s), id, data, f.options()); err != nil {
		f.t.Fatal(bucket, name, err)
	}
	f.known[id] = true
	f.images[bucket][id] = bytes.Clone(data)
}

func (f *backupDeletionFixture) remove(bucket, name string) {
	f.t.Helper()
	id := backupObject(name)
	if err := f.buckets[bucket].Delete(f.ctx, userPrincipal(f.t, f.s), id, f.options()); err != nil {
		f.t.Fatal(bucket, name, err)
	}
	f.known[id] = true
	delete(f.images[bucket], id)
}

func (f *backupDeletionFixture) rangePut(bucket, name string, offset uint64, data []byte) {
	f.t.Helper()
	id := backupObject(name)
	if _, err := f.buckets[bucket].PutRange(f.ctx, userPrincipal(f.t, f.s), id, offset, data, f.options()); err != nil {
		f.t.Fatal(bucket, name, err)
	}
	old := f.images[bucket][id]
	next := make([]byte, max(len(old), int(offset)+len(data)))
	copy(next, old)
	copy(next[offset:], data)
	f.known[id] = true
	f.images[bucket][id] = next
}

func (f *backupDeletionFixture) clone(source, destination string) {
	f.t.Helper()
	e := client.Encoder{}
	e.ID(client.ID(f.buckets[source].ID()))
	e.ID(client.ID(f.buckets[destination].ID()))
	_, status, reply := adminBucketMessage(f.t, f.s, client.BucketClone, e.B)
	if status != 200 {
		f.t.Fatal("clone", source, destination, status, reply)
	}
	if records, _, err := f.s.cowPhysicalSlice(f.ctx, f.buckets[destination].ID(), nil, 1, client.RangeEntry{}); err != nil || len(records) != 0 {
		f.t.Fatal("COW clone eagerly copied object records", destination, records, err)
	}
	// Mutations always replace slices; map-copy therefore preserves the model's
	// previous image without consulting the server's clone implementation.
	f.images[destination] = maps.Clone(f.images[source])
}

func (f *backupDeletionFixture) check(stage string) {
	f.t.Helper()
	for name, image := range f.images {
		bucket, err := f.s.Bucket(f.buckets[name].ID())
		if err != nil {
			f.t.Fatal(stage, name, err)
		}
		for id := range f.known {
			got, info, err := bucket.Get(f.ctx, userPrincipal(f.t, f.s), id)
			// A catalog batch can be observed between endpoint publications.
			// That cut must fail closed with a retryable error, never fabricate
			// absence or return another namespace's data. Do not hide a stuck
			// graph or any non-retryable/read-content failure.
			deadline := time.Now().Add(5 * time.Second)
			for statusOf(err) == 503 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
				got, info, err = bucket.Get(f.ctx, userPrincipal(f.t, f.s), id)
			}
			want, exists := image[id]
			if !exists {
				if !errors.Is(err, volume.ErrNotFound) {
					f.t.Fatalf("%s: %s/%x must be absent; got %q, %v", stage, name, id, got, err)
				}
			} else if err != nil || !bytes.Equal(got, want) || info.Length != uint64(len(want)) {
				f.t.Fatalf("%s: %s/%x got %q (length %d), want %q: %v", stage, name, id, got, info.Length, want, err)
			}
		}
	}
}

func (f *backupDeletionFixture) sync() {
	f.t.Helper()
	// Restart assertions concern explicitly fenced bytes, not accidental survival
	// of accepted writes. Ordinary mutations in this fixture do not request Sync.
	for name := range f.images {
		if err := f.s.checkpointCloneSource(f.buckets[name].ID()); err != nil {
			f.t.Fatal(err)
		}
	}
}

func (f *backupDeletionFixture) restart(pendingDeletion ...volume.ID) {
	f.t.Helper()
	path := f.s.configPath
	if err := f.s.Close(); err != nil {
		f.t.Fatal(err)
	}
	for _, id := range pendingDeletion {
		// Inspect the final RAM image after all workers joined and before
		// reopening anything. A completed deletion is not a recovery test.
		d := f.s.bucketsByID[id].Describe()
		if d.State != BucketDeleting || d.DeletionComplete || len(d.ClonePeers) == 0 {
			f.t.Fatal("shutdown did not retain a pending COW deletion", d)
		}
	}
	s := startDaemonTestNode(f.t, path, nil, true).node
	f.s = s
	if err := s.WaitStorageReady(f.ctx); err != nil {
		f.t.Fatal(err)
	}
	for name := range f.images {
		bucket, err := s.Bucket(f.buckets[name].ID())
		if err != nil {
			f.t.Fatal(name, err)
		}
		f.buckets[name] = bucket
	}
}

func (f *backupDeletionFixture) startDeletion() client.ID {
	f.t.Helper()
	e := client.Encoder{}
	e.ID(client.ID(f.buckets["backup-2.12"].ID()))
	m, status, reply := adminBucketMessage(f.t, f.s, client.BucketDelete, e.B)
	if status != 202 {
		f.t.Fatal("delete second backup", status, reply)
	}
	delete(f.images, "backup-2.12")
	return m.ID
}

// Validate sharing independently of the logical read oracle: copying all bytes
// would preserve values but defeat removal of an intermediate COW namespace.
func (f *backupDeletionFixture) checkSharing(stage string) {
	f.t.Helper()
	data, err := f.s.Bucket(f.buckets["data"].ID())
	if err != nil {
		f.t.Fatal(stage, err)
	}
	child, err := f.s.Bucket(f.buckets["data2"].ID())
	if err != nil {
		f.t.Fatal(stage, err)
	}
	physical, err := (cowServerObjects{server: f.s, metadata: true}).capture(f.ctx, child.ID(), backupObject("payload"))
	if err != nil {
		f.t.Fatal(stage, "capture unchanged child payload", err)
	}
	if physical != nil {
		physical.close()
		f.t.Fatal(stage, "unchanged payload was physically copied into data2 instead of remaining shared")
	}
	var parentLink string
	parents := 0
	for _, edge := range child.Describe().ClonePeers {
		if edge.Bucket == data.ID().String() && edge.Direction == "parent" {
			parents++
			parentLink = edge.Link
		}
	}
	if parents != 1 || parentLink == "" {
		f.t.Fatal(stage, "data2 must retain exactly one directed parent edge to data", child.Describe().ClonePeers)
	}
	children := 0
	for _, edge := range data.Describe().ClonePeers {
		if edge.Bucket == child.ID().String() && edge.Direction == "child" && edge.Link == parentLink {
			children++
		}
	}
	if children != 1 {
		f.t.Fatal(stage, "data must retain the reciprocal child edge to data2 with the same link identity", data.Describe().ClonePeers)
	}
}

func (f *backupDeletionFixture) finishDeletion(operation client.ID) {
	f.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		op, err := f.s.operation(operation.String())
		if err != nil {
			f.t.Fatal(err)
		}
		if op.State == "fulfilled" {
			break
		}
		if op.State == "failed" || time.Now().After(deadline) {
			f.t.Fatal("backup deletion did not finish", op)
		}
		f.check("while deletion is pending")
		time.Sleep(20 * time.Millisecond)
	}
	f.checkDeletedBackup()
}

func (f *backupDeletionFixture) checkDeletedBackup() {
	f.t.Helper()
	deleted := f.buckets["backup-2.12"].ID()
	if _, err := f.s.Bucket(deleted); !errors.Is(err, ErrBucketNotFound) {
		f.t.Fatal("deleted backing bucket remains accessible", err)
	}
	for name := range f.images {
		bucket, err := f.s.Bucket(f.buckets[name].ID())
		if err != nil {
			f.t.Fatal(err)
		}
		for _, edge := range bucket.Describe().ClonePeers {
			if edge.Bucket == deleted.String() {
				f.t.Fatal("surviving namespace still depends on deleted backing", name)
			}
		}
	}
	f.check("after completed deletion")
	f.checkSharing("after completed deletion")
	// A rewired or materialized graph must remain isolated on subsequent edits.
	f.put("data", "0", []byte("live after deletion"))
	f.rangePut("data2", "2", 0, []byte("restored after deletion"))
	f.put("data2", "empty", []byte("formerly empty in data2"))
	f.check("independent writes after deletion")
}

func TestCOWBackupDeletionAfterRestore(t *testing.T) {
	f := newBackupDeletionFixture(t)
	operation := f.startDeletion()
	f.finishDeletion(operation)
	f.sync()
	f.restart()
	f.check("restart after completed deletion")
	f.checkSharing("restart after completed deletion")
}

func TestCOWBackupDeletionResumesAfterRestart(t *testing.T) {
	f := newBackupDeletionFixture(t)
	f.sync()
	operation := f.startDeletion()
	// Observe actual per-object progress rather than interrupting before the
	// worker ever started. More than 32 preserved middle-backup deltas require
	// multiple pages even when detach never inventories the unchanged ancestors.
	deadline := time.Now().Add(10 * time.Second)
	id := f.buckets["backup-2.12"].ID()
	for {
		partial := f.interruptClonePage(id)
		if partial {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("did not observe a partially materialized deletion")
		}
		time.Sleep(time.Millisecond)
	}
	f.restart(id)
	f.check("restart during paginated deletion")
	f.finishDeletion(operation)
	f.sync()
	f.restart()
	f.check("second restart after completed deletion")
	f.checkSharing("second restart after completed deletion")
}

func (f *backupDeletionFixture) interruptClonePage(id volume.ID) bool {
	c, release := f.s.scopes.pinPGCatalog()
	defer release()
	if c != nil && c.cloneProgress(id).after != nil {
		f.s.cancel()
		return true
	}
	return false
}
