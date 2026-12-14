// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestIssue199PendingPGResumesAfterShortRestart(t *testing.T) {
	for _, change := range []string{"volume-mask"} {
		t.Run(change, func(t *testing.T) {
			node := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false)
			s := node.node
			addTestVolume(t, s, "first", "hdd", 16<<20)
			second := addTestVolume(t, s, "second", "hdd", 16<<20)
			storage := storagePolicy(DefaultBucketPolicy())
			group := volume.ID(client.NewRequestID())
			mask := PlacementMask{NodeSelection: "all", Storage: &storage}
			centralPGRequest(t, s, group, 0, mask)
			bucket := centralBucket(t, s, group, "restart-filesystem", 4<<20)
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
			defer cancel()
			admin := s.cfg.Auth.BootstrapAdmin
			objects, err := client.Dial(ctx, s.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(bucket.ID()), "fs")
			if err != nil {
				t.Fatal(err)
			}
			defer objects.Close()
			fs, err := client.OpenFilesystem(ctx, objects, client.FSOptions{Create: true})
			if err != nil {
				t.Fatal(err)
			}
			file, err := fs.Create(ctx, client.FilesystemRootID(), "retained.txt", 0644, 0, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			payload := bytes.Repeat([]byte("pending PG restart data"), 1000)
			if _, err := fs.WriteAt(ctx, file.ID, payload, 0); err != nil {
				t.Fatal(err)
			}
			if err := objects.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if change == "volume-mask" {
				destination := second.VolumeID
				mask.NodeSelection = "list"
				mask.Nodes = []PlacementNode{{NodeID: s.running.Node.ID, Mode: VolumesWhitelist, Volumes: []string{destination}}}
			}
			centralPGRequest(t, s, group, 1, mask)
			if bucket.Describe().DesiredPolicy == nil {
				t.Fatal("fixture did not retain a pending policy")
			}
			id := bucket.ID()
			if err := s.prepareShortShutdown(context.Background()); err != nil {
				t.Fatal(err)
			}
			node.automatic = true
			node = restartDaemonTestNode(t, node)
			s = node.node
			deadline := time.Now().Add(20 * time.Second)
			for {
				next, err := s.Bucket(id)
				if err != nil {
					t.Fatal(err)
				}
				pg, _ := s.placementGroups.Load().mask(group.String(), 0)
				if next.Describe().DesiredPolicy == nil && pg.Version == 2 {
					break
				}
				if time.Now().After(deadline) {
					d := next.Describe()
					t.Logf("nodeState=%d warming=%v statsReason=%x desired=%+v ranges=%+v", s.CollectStats(client.StatsFilter{}).NodeState, s.storageWarming.Load(), s.CollectStats(client.StatsFilter{}).ReasonBits, d.DesiredPolicy, s.placement.Load().bucketEntries(client.ID(id)))
					for _, v := range s.quotaVolumes() {
						a, known, e := v.QueryAccountingRange(volume.AccountingRange{Bucket: id})
						t.Logf("accounting volume=%s ready=%v known=%v totals=%+v err=%v", v.Identity().VolumeID, v.AccountingReady(), known, a, e)
					}
					t.Fatal("pending PG did not complete after SHORT/restart")
				}
				time.Sleep(50 * time.Millisecond)
			}
			reopened, err := client.Dial(ctx, s.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(id), "fs")
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			filesystem, err := client.OpenFilesystem(ctx, reopened, client.FSOptions{ReadOnly: true})
			if err != nil {
				t.Fatal("reopen existing FS without --init", err)
			}
			data := make([]byte, len(payload))
			if _, err := filesystem.ReadAt(ctx, file.ID, data, 0); err != nil || !bytes.Equal(data, payload) {
				t.Fatal("restarted filesystem content", err)
			}
		})
	}
}

func TestIssue199LegacyInfeasiblePGAvailability(t *testing.T) {
	for _, pauseFinalization := range []bool{false, true} {
		name := "automatic"
		if pauseFinalization {
			name = "pending-across-restart"
		}
		t.Run(name, func(t *testing.T) {
			issue199LegacyInfeasiblePGAvailability(t, pauseFinalization)
		})
	}
}

func issue199LegacyInfeasiblePGAvailability(t *testing.T, pauseFinalization bool) {
	t.Helper()
	node := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, true)
	s := node.node
	addTestVolume(t, s, "first", "hdd", 16<<20)
	addTestVolume(t, s, "second", "hdd", 16<<20)
	storage := storagePolicy(DefaultBucketPolicy())
	group := volume.ID(client.NewRequestID())
	mask := PlacementMask{NodeSelection: "all", Storage: &storage}
	centralPGRequest(t, s, group, 0, mask)
	b := centralBucket(t, s, group, "legacy-shortage", 4<<20)
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	actor := userPrincipal(t, s)
	id := volume.ObjectID{7}
	if _, e := b.Put(ctx, actor, id, []byte("original primary"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); e != nil {
		t.Fatal(e)
	}
	before, _ := s.placement.Load().lookup(client.ID(b.ID()), client.ObjectID(id))
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 3, ACK: "all"}
	// One case runs the normal automatic worker. The other retains the same
	// valid pending goal through SHORT by pausing administrative finalization;
	// ordinary object I/O must remain independent of that coordinator mutex.
	releasePhase := installIssue199LegacyReplicaGoal(t, s, group, b, mask, pauseFinalization)
	defer func() {
		if releasePhase != nil {
			releasePhase()
		}
	}()
	// Give the production worker an opportunity to encounter the infeasible goal.
	time.Sleep(1500 * time.Millisecond)
	probe := make(chan error, 1)
	go func() {
		var err error
		for deadline := time.Now().Add(7 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
			data, _, e := b.Get(ctx, actor, id)
			err = e
			if err == nil && string(data) != "original primary" && string(data) != "still live" {
				err = fmt.Errorf("primary data changed")
				break
			}
			if err == nil {
				_, err = b.Put(ctx, actor, id, []byte("still live"), volume.Options{RequestID: volume.ID(client.NewRequestID())})
			}
			if err == nil || statusOf(err) != 503 && statusOf(err) != 409 {
				break
			}
		}
		probe <- err
	}()
	select {
	case err := <-probe:
		if err != nil {
			t.Fatal("legacy shortage blocked effective-policy I/O", err)
		}
	case <-time.After(8 * time.Second):
		s.cancel()
		t.Fatal("legacy shortage froze I/O")
	}
	after, _ := s.placement.Load().lookup(client.ID(b.ID()), client.ObjectID(id))
	if len(after.Locations) == 0 || after.Locations[0].Node != before.Locations[0].Node {
		t.Fatal("primary bypassed", before, after)
	}
	t.Logf("legacy shortage retains primary=%s, policy=%+v desired=%+v", after.Locations[0].Node, b.Describe().Policy.Redundancy, b.Describe().DesiredPolicy)
	if err := s.prepareShortShutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if releasePhase != nil {
		releasePhase()
		releasePhase = nil
	}
	node = restartDaemonTestNode(t, node)
	s = node.node
	b, _ = s.Bucket(b.ID())
	pollInterval := 50 * time.Millisecond
	if pauseFinalization {
		// Observe the bucket-publication/PG-finalization interval instead of
		// letting a coarse poll accidentally hide a stale-revision request.
		pollInterval = time.Millisecond
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(pollInterval) {
		data, _, err := b.Get(ctx, actor, id)
		description := b.Describe()
		groupFinalized := false
		for _, g := range s.placementGroups.Load().object.Groups {
			if g.ID == group.String() {
				// Bucket policy and central PG completion are separate committed
				// transitions. A bucket can already serve the new policy while
				// PG finalization still has to advance its optimistic revision.
				groupFinalized = g.Desired == nil && g.Effective.Version == description.Policy.PlacementMaskVersion
			}
		}
		if err == nil && string(data) == "still live" && description.DesiredPolicy == nil && groupFinalized {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("legacy configuration did not resume after restart", string(data), err, description, s.placementGroups.Load().object.Groups)
		}
	}
	status := s.bucketReplicationStatus(client.ID(b.ID()))
	if status == nil || status.RequiredCopies != 3 || status.MinimumCopies != 1 || status.MissingCopies == 0 {
		t.Fatal("legacy warning or requested target disappeared", status)
	}
	// A shortage is not a global admin barrier: correct the policy explicitly.
	storage.Redundancy = DefaultBucketPolicy().Redundancy
	mask.Storage = &storage
	var revision, version uint64
	var correctionSnapshot PlacementGroup
	for _, g := range s.placementGroups.Load().object.Groups {
		if g.ID == group.String() {
			revision, version = g.Revision, g.Effective.Version+1
			correctionSnapshot = g
		}
	}
	defer func() {
		if t.Failed() {
			for _, g := range s.placementGroups.Load().object.Groups {
				if g.ID == group.String() {
					t.Logf("correction sampled revision=%d effective=%d desired=%v; final revision=%d effective=%d desired=%v; bucket=%+v", correctionSnapshot.Revision, correctionSnapshot.Effective.Version, correctionSnapshot.Desired, g.Revision, g.Effective.Version, g.Desired, b.Describe())
				}
			}
		}
	}()
	centralPGRequest(t, s, group, revision, mask)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		pg, _ := s.placementGroups.Load().mask(group.String(), 0)
		status = s.bucketReplicationStatus(client.ID(b.ID()))
		if pg.Version == version && b.Describe().DesiredPolicy == nil && status != nil && status.MissingCopies == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("explicit correction blocked", pg, status, b.Describe())
		}
	}
}

// Install the catalog accepted by the old version. This fixture deliberately
// bypasses new request admission, not the normal committed metadata protocol.
// A paused case receives ownership of the already-held coordinator mutex so
// the worker cannot finalize the goal in a gap between setup and the barrier.
func installIssue199LegacyReplicaGoal(t *testing.T, s *Server, group volume.ID, bucket *Bucket, mask PlacementMask, pauseFinalization bool) func() {
	t.Helper()
	s.controller.mu.Lock()
	retainLock := false
	defer func() {
		if !retainLock {
			s.controller.mu.Unlock()
		}
	}()
	_, _, err := s.controller.change(s.ctx, nil, func() (*adminDraft, error) {
		s.opMu.Lock()
		preview, e := s.newAdminPreview()
		s.opMu.Unlock()
		if e != nil {
			return nil, e
		}
		draft := &adminDraft{server: preview, status: 202}
		object := preview.placementGroups.Load().object
		object.Groups = append([]PlacementGroup(nil), object.Groups...)
		for i, g := range object.Groups {
			if g.ID == group.String() {
				mask.Version = g.Effective.Version + 1
				g.Revision++
				g.Desired = &mask
				object.Groups[i] = g
			}
		}
		if e = preview.savePlacementGroups(object); e != nil {
			draft.close()
			return nil, e
		}
		b, e := preview.Bucket(bucket.ID())
		if e != nil {
			draft.close()
			return nil, e
		}
		d := b.Describe()
		goal := mask.Storage.project(d.Policy)
		goal.Version++
		goal.PlacementMaskVersion = mask.Version
		d.DesiredPolicy = &goal
		if _, e = preview.buckets.Save(d, d.Revision); e != nil {
			draft.close()
			return nil, e
		}
		return draft, nil
	}, client.ID(bucket.ID()))
	if err != nil {
		t.Fatal("install legacy replica target", err)
	}
	if pauseFinalization {
		retainLock = true
		return s.controller.mu.Unlock
	}
	return nil
}

func TestIssue199NewReplicationNeedsMoreThanOneNode(t *testing.T) {
	node := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, true)
	s := node.node
	addTestVolume(t, s, "first", "hdd", 8<<20)
	addTestVolume(t, s, "second", "hdd", 8<<20)
	storage := storagePolicy(DefaultBucketPolicy())
	group := volume.ID(client.NewRequestID())
	centralPGRequest(t, s, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	b := centralBucket(t, s, group, "admission-live", 1<<20)
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 3, ACK: "all"}
	for _, revision := range []uint64{0, 1} {
		id := group
		if revision == 0 {
			id = volume.ID(client.NewRequestID())
		}
		raw, _ := json.Marshal(PlacementMask{NodeSelection: "all", Storage: &storage})
		e := client.Encoder{}
		e.U16(2)
		e.ID(client.ID(id))
		e.U64(revision)
		e.Text("invalid replica request")
		e.Blob(raw)
		_, status, _ := adminBucketMessage(t, s, placementGroupSet, e.B)
		if status != 409 {
			t.Fatal("one node with two local volumes accepted replication", status)
		}
		if b.Describe().DesiredPolicy != nil {
			t.Fatal("rejected configuration published a desired policy")
		}
		s.control.ledger.mu.Lock()
		held := s.control.ledger.slot != nil || s.control.ledger.request != nil
		s.control.ledger.mu.Unlock()
		if held {
			t.Fatal("rejected configuration retained a global fence")
		}
	}
}

func TestIssue199ThreeCopiesTwoNodesThenCatchUp(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, true)
	for _, n := range []*daemonTestNode{source, target} {
		addTestVolume(t, n.node, "data", "hdd", 16<<20)
	}
	awaitReplicaDestinations(t, source.node, 2)
	s := source.node
	storage := storagePolicy(DefaultBucketPolicy())
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 3, ACK: "all"}
	group := volume.ID(client.NewRequestID())
	centralPGRequest(t, s, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	b := replicaTestBucket(t, s, group, "three-on-two")
	before, _ := s.placement.Load().lookup(client.ID(b.ID()), client.ObjectID{})
	if len(before.Locations) != 2 || before.Locations[0].Role != 0 || before.Locations[1].Role != 1 {
		t.Fatal("expected primary plus one replica", before)
	}
	status := s.bucketReplicationStatus(client.ID(b.ID()))
	if status == nil || status.RequiredCopies != 3 || status.MinimumCopies != 2 || status.MissingCopies != 1 {
		t.Fatal("cached deficit missing", status)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	actor := userPrincipal(t, s)
	object := volume.ObjectID{7}
	payload := []byte("write on the active primary and replica")
	if _, err := b.Put(ctx, actor, object, payload, volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal("partial set is not writable", err)
	}
	follower, err := target.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	if got, _, err := follower.Get(ctx, actor, object); err != nil || !bytes.Equal(got, payload) {
		t.Fatal("active replica missed write", string(got), err)
	}
	third := addReplicaThirdNode(t, source)
	addTestVolume(t, third.node, "data", "hdd", 16<<20)
	deadline := time.Now().Add(20 * time.Second)
	for {
		entry, _ := s.placement.Load().lookup(client.ID(b.ID()), client.ObjectID(object))
		status = s.bucketReplicationStatus(client.ID(b.ID()))
		if len(entry.Locations) == 3 && status != nil && status.MissingCopies == 0 {
			if entry.Locations[0].Node != before.Locations[0].Node {
				t.Fatal("catch-up bypassed the primary", before, entry)
			}
			// The source can publish all three locations before the target
			// has committed the handoff. Wait for the target's read fence
			// within the same deadline, then verify the first read below.
			if !third.node.scopes.incoming(b.ID(), object) {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("third replica did not finish catch-up", entry, status, "incoming", third.node.scopes.incoming(b.ID(), object))
		}
		time.Sleep(50 * time.Millisecond)
	}
	if b.Describe().Policy.Redundancy.Replicas != 3 {
		t.Fatal("target count was silently reduced")
	}
	replica, err := third.node.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	if got, _, err := replica.Get(ctx, actor, object); err != nil || !bytes.Equal(got, payload) {
		t.Fatal("later replica lost contents", string(got), err)
	}
}

func TestIssue199PartialSetNeverBypassesUnavailablePrimary(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	for _, n := range []*daemonTestNode{source, target} {
		addTestVolume(t, n.node, "data", "hdd", 8<<20)
	}
	awaitReplicaDestinations(t, source.node, 2)
	storage := storagePolicy(DefaultBucketPolicy())
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 3, ACK: "all"}
	group := volume.ID(client.NewRequestID())
	centralPGRequest(t, source.node, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	b := replicaTestBucket(t, source.node, group, "primary-authority")
	before, _ := source.node.placement.Load().lookup(client.ID(b.ID()), client.ObjectID{})
	primary, follower := source, target
	if before.Locations[0].Node != source.node.control.ledger.node {
		primary, follower = target, source
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	admin := source.node.cfg.Auth.BootstrapAdmin
	c, err := client.Dial(ctx, follower.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(b.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	id := client.ObjectID{1}
	if _, err := c.Put(ctx, id, []byte("retained"), client.PutOptions{}); err != nil {
		t.Fatal("positive control: follower must route writes to primary", err)
	}
	actor := userPrincipal(t, source.node)
	primary.close()
	short, stop := context.WithTimeout(ctx, 1500*time.Millisecond)
	_, err = c.Append(short, id, []byte("must not apply"), client.AppendOptions{})
	stop()
	if err == nil {
		t.Fatal("write bypassed unavailable primary")
	}
	after, _ := follower.node.placement.Load().lookup(client.ID(b.ID()), id)
	if len(after.Locations) != 2 || after.Locations[0].Node != before.Locations[0].Node || after.OwnerEpoch != before.OwnerEpoch {
		t.Fatal("outage silently changed authority", before, after)
	}
	copy, _ := follower.node.Bucket(b.ID())
	data, _, err := copy.Get(ctx, actor, volume.ObjectID(id))
	if err != nil || string(data) != "retained" {
		t.Fatal("unconfirmed write became visible", string(data), err)
	}
}
