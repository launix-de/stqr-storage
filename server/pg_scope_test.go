// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type outsidePGGuard struct {
	controlParticipants
	outside client.ID
	hit     bool
}

func (p *outsidePGGuard) Reserve(ctx context.Context, n client.ID, c controlClaim) error {
	if n == p.outside {
		p.hit = true
		return errors.New("outside PG unavailable")
	}
	return p.controlParticipants.Reserve(ctx, n, c)
}
func TestPlacementGroupIgnoresUnrelatedControlParticipant(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	s := a.node
	disk := addReplicaDataVolume(t, s, "source", "hdd", 16<<20)
	addReplicaDataVolume(t, b.node, "other", "hdd", 32<<20)
	awaitReplicaDestinations(t, s, 2)
	gid := volume.ID(client.NewRequestID())
	policy := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, s, gid, 0, PlacementMask{Nodes: []PlacementNode{{NodeID: s.cfg.Node.ID, Mode: VolumesAll}}, Storage: &policy})
	bucket := replicaTestBucket(t, s, gid, "scope")
	addReplicaDataVolume(t, s, "relief", "hdd", 32<<20)
	r := s.scopes
	members, err := r.placementMembers(bucket.Describe())
	if err != nil || len(members) != 1 {
		t.Fatal(members, err)
	}
	if !r.requestSpace(bucket.ID(), volume.ObjectID{1}, 64<<10, disk.Identity().VolumeID) {
		t.Fatal("no pressure")
	}
	c, _, _, err := r.preparePGCatalog(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	r.replacePGCatalog(c)
	co := s.controller.coordinator
	p := &outsidePGGuard{controlParticipants: co.participants, outside: b.node.scopes.node}
	co.participants = p
	defer func() { co.participants = p.controlParticipants }()
	err = r.advanceGroup(c, gid.String(), true)
	t.Logf("PG members=%v outside contacted=%v error=%v", members, p.hit, err)
	if err != nil || p.hit {
		t.FailNow()
	}

	scope := r.scoped(gid.String())
	if scope == nil || scope.Stage != scopeLive {
		t.Fatal("missing durable NEXT")
	}
	conflict := *scope
	conflict.ID = client.ID(client.NewRequestID())
	conflict.Stage = scopePrepared
	if r.pgInfo(gid.String()).State != "rebuilding" {
		t.Fatal("active NEXT missing from group status")
	}
	if r.acceptScope(r.node, &conflict) == nil {
		t.Fatal("accepted competing decision")
	}
	a = restartDaemonTestNode(t, a)
	r = a.node.scopes
	if restored := r.scoped(gid.String()); restored == nil || restored.ID != scope.ID {
		t.Fatal("lost NEXT on restart")
	}
	c, _, _, err = r.preparePGCatalog(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	r.replacePGCatalog(c)
	b.close()
	for i := 0; i < 8 && r.scoped(gid.String()) != nil; i++ {
		if err = r.advanceGroup(c, gid.String(), false); err != nil {
			t.Fatal("resume", i, err)
		}
	}
	if r.scoped(gid.String()) != nil {
		t.Fatal("promotion blocked by outsider")
	}
	if r.acceptScope(r.node, &conflict) == nil {
		t.Fatal("accepted stale predecessor")
	}
	row, ok := a.node.placement.Load().lookup(client.ID(bucket.ID()), client.ObjectID{1})
	if !ok || row.Locations[0].Volume == client.ID(disk.Identity().VolumeID) {
		t.Fatal("pressure was not relieved", row)
	}
}

func TestScopedPublicationNeedsEveryParticipant(t *testing.T) {
	g, nodes := splitDaemons(t, 3)
	a, b := nodes[0], nodes[1]
	disk := addReplicaDataVolume(t, a.node, "first", "hdd", 16<<20)
	group := auditSplitPG(t, a.node, "pair", nodes[:2])
	bucket := replicaTestBucket(t, a.node, group, "pair-bucket")
	addReplicaDataVolume(t, b.node, "second", "hdd", 32<<20)
	awaitReplicaDestinations(t, a.node, 2)
	r := a.node.scopes
	if !r.requestSpace(bucket.ID(), volume.ObjectID{1}, 64<<10, disk.Identity().VolumeID) {
		t.Fatal("missing pressure")
	}
	catalog, _, _, err := r.preparePGCatalog(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	r.replacePGCatalog(catalog)
	targets, err := r.coordinatedTargets(catalog, group.String())
	if err != nil {
		t.Fatal(err)
	}
	members, err := r.placementMembers(bucket.Describe())
	if err != nil || len(members) != 2 {
		t.Fatal(members, err)
	}
	g.split(nodes)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err = r.startScope(ctx, group.String(), members, &generationIntent{a.node.currentSystem.Load(), a.node.placement.Load(), targets}); err == nil {
		t.Fatal("published despite missing participant")
	}
	pending := r.scoped(group.String())
	if pending == nil || pending.Stage != scopePrepared || !equalIDs(pending.Members, members) {
		t.Fatal("lost participant binding", pending)
	}
	if r.pgInfo(group.String()).State != "preparing" {
		t.Fatal("pending decision missing from group status")
	}
	if _, ok := a.node.publishedKeyStep(volume.Key{Bucket: bucket.ID(), Object: volume.ObjectID{1}}); ok {
		t.Fatal("unconfirmed NEXT visible")
	}
	g.cut.Store(false)
	auditSplitWait(t, func() bool { _, err := a.node.controller.info(ctx, b.node.scopes.node); return err == nil })
	nodes[2].close()
	for i := 0; i < 8 && r.scoped(group.String()) != nil; i++ {
		if err = r.advanceGroup(catalog, group.String(), false); err != nil {
			t.Fatal("resume", i, err)
		}
	}
	for _, node := range nodes[:2] {
		head, ok := node.node.scopes.scopeHeads.Load(group.String())
		if !ok || head.(*scopeDecision).Stage != scopeDone || head.(*scopeDecision).ID != pending.ID {
			t.Fatal("not promoted", head)
		}
	}
}
