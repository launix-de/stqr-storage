// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestCatalogPlacement(t *testing.T) {
	_, public, err := client.DeriveCredential("test-placement-password", [16]byte{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{ConfigPath: filepath.Join(t.TempDir(), "node.yaml"), values: map[string]string{"bootstrap-public-key": public, "listen": "127.0.0.1:7419", "advertise": "http://127.0.0.1:7419"}, manualRanges: true}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	open := func() *Server {
		s, err := Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		if err = s.WaitStorageReady(ctx); err != nil {
			s.Close()
			t.Fatal(err)
		}
		return s
	}
	s := open()
	defer func() { s.Close() }()
	id := volume.ID(client.NewRequestID())
	b, err := NewBucket(id, "test-placement")
	if err != nil {
		t.Fatal(err)
	}
	d := b.Describe()
	d.Revision = 0
	d.Policy.StorageStrategy = "ssd"
	admin, err := s.findAccount(s.cfg.Auth.BootstrapAdmin.Username)
	if err != nil {
		t.Fatal(err)
	}
	change := func(op uint16, body []byte) error {
		c := s.controller
		c.mu.Lock()
		defer c.mu.Unlock()
		m := client.Message{Kind: client.Request, ID: client.NewRequestID(), Opcode: op, Body: body}
		_, _, err := c.change(ctx, nil, func() (*adminDraft, error) { return s.prepareAdminDraft(m, principal{User: admin}) })
		return err
	}
	group := client.NewRequestID()
	storage := storagePolicy(d.Policy)
	mask, err := json.Marshal(PlacementMask{NodeSelection: "all", Storage: &storage})
	if err != nil {
		t.Fatal(err)
	}
	var e client.Encoder
	e.U16(2)
	e.ID(group)
	e.U64(0)
	e.Text("ssd-only")
	e.Blob(mask)
	if err = change(placementGroupSet, e.B); err != nil {
		t.Fatal("group", err)
	}
	create := func() error {
		var e client.Encoder
		e.U16(1)
		e.ID(client.ID(id))
		e.Text(d.Name)
		e.ID(group)
		e.U8(0)
		e.U64(0)
		e.Bool(true)
		e.U64(0)
		e.U32(540)
		return change(client.BucketCreateInGroup, e.B)
	}
	if err = create(); statusOf(err) != 409 {
		t.Fatal("infeasible placement must be rejected", err)
	}
	if _, ok := s.placement.Load().lookup(client.ID(id), client.ObjectID{}); ok {
		t.Fatal("empty pool assigned an owner")
	}
	if _, err = s.Bucket(id); err == nil {
		t.Fatal("failed create published bucket")
	}
	s.Close()
	s = open()
	if _, ok := s.placement.Load().lookup(client.ID(id), client.ObjectID{}); ok {
		t.Fatal("restart invented owner")
	}
	var pin, other string
	for _, class := range []string{"hdd", "ssd"} {
		op, err := s.AddVolume(newID(), AddVolumeRequest{Name: class, Class: class, SizeBytes: 16 << 20})
		if err != nil {
			t.Fatal(err)
		}
		other, pin = pin, op.VolumeID
	}
	if err = create(); err != nil {
		t.Fatal(err)
	}
	live, err := s.Bucket(id)
	if err != nil {
		t.Fatal(err)
	}
	d = live.Describe()
	check := func() {
		e, ok := s.placement.Load().lookup(client.ID(id), client.ObjectID{})
		if !ok || len(e.Locations) != 1 || e.Locations[0].Volume.String() != pin {
			t.Fatal("lost selected volume", e)
		}
		if err := s.requireCommittedCopies(d, e, ok); err != nil {
			t.Fatal(err)
		}
		raised := d
		raised.Policy.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 3, ACK: "all"}
		if err := s.requireCommittedCopies(raised, e, ok); err == nil {
			t.Fatal("short replica set passed admission")
		}
	}
	check()
	live, err = s.Bucket(id)
	if err != nil {
		t.Fatal(err)
	}
	key := volume.ObjectID{17}
	opt := volume.Options{RequestID: volume.ID(client.NewRequestID())}
	if _, err = live.Put(ctx, principal{User: admin}, key, []byte("first"), opt); err != nil {
		t.Fatal("write", err)
	}
	receipt := volume.Options{RequestID: volume.ID(client.NewRequestID())}
	if _, err = live.Append(ctx, principal{User: admin}, key, []byte("!"), receipt); err != nil {
		t.Fatal(err)
	}
	deleted := volume.ObjectID{31}
	if _, err = live.Put(ctx, principal{User: admin}, deleted, []byte("discard"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s = open()
	check()
	h, err := s.volumes[pin].store.Open(false)
	if err != nil {
		t.Fatal(err)
	}

	if info, err := h.RecordInfo(volume.Key{Bucket: id, Object: key}); err != nil || info.Length != 6 {
		t.Fatal("physical record", info, err)
	}
	h.Close()
	storage.StorageStrategy = "hdd"
	mask, err = json.Marshal(PlacementMask{Nodes: []PlacementNode{{NodeID: s.scopes.node.String(), Mode: VolumesWhitelist, Volumes: []string{other}}}, Storage: &storage})
	if err != nil {
		t.Fatal(err)
	}
	e = client.Encoder{}
	e.U16(2)
	e.ID(group)
	e.U64(1)
	e.Text("hdd-only")
	e.Blob(mask)
	if err = change(placementGroupSet, e.B); err != nil {
		t.Fatal(err)
	}
	step := func() error {
		c, _, _, err := s.scopes.preparePGCatalog(time.Now())
		if err != nil {
			return err
		}
		s.scopes.replacePGCatalog(c)
		// manualRanges disables both workers. Also drive the cluster-wide
		// reclamation phase when this generation has unlinked buckets.
		if c.reclaim {
			s.continueReclamation(c.sequence)
		}
		return s.scopes.advanceGroup(c, group.String(), true)
	}

	for i := 0; i < 2; i++ {
		if i == 1 {
			s.Close()
			s = open()
		}
		check()
		next := s.currentSystem.Load().next.bucketEntries(client.ID(id))
		if len(next) != 1 || next[0].Locations[0].Volume.String() != other {
			t.Fatal("missing persisted NEXT", next)
		}
	}
	// Stop after reservation and exercise DELETE with no copier running.
	live, err = s.Bucket(id)
	if err != nil {
		t.Fatal(err)
	}
	next := s.currentSystem.Load().next.bucketEntries(client.ID(id))[0]
	old, ok := s.routingPatch(id, deleted)
	if !ok {
		t.Fatal("missing source")
	}
	plan, ok := s.scopes.diffPlacementTarget(placementTarget{description: live.Describe(), shape: placementShape{bucket: client.ID(id), copies: 1}, locations: next.Locations}, old)
	if !ok {
		t.Fatal("no published diff")
	}
	if err = s.scopes.reserve(plan); err != nil {
		t.Fatal(err)
	}
	short, stop := context.WithTimeout(ctx, time.Second)
	err = live.Delete(short, principal{User: admin}, deleted, volume.Options{RequestID: volume.ID(client.NewRequestID())})
	stop()
	if err != nil {
		t.Fatal("delete waited for payload migration", err)
	}
	for _, disk := range []string{pin, other} {
		h, err := s.volumes[disk].store.Open(false)
		if err != nil {
			t.Fatal(err)
		}
		_, err = h.RecordInfo(volume.Key{Bucket: id, Object: deleted})
		h.Close()
		if !errors.Is(err, volume.ErrNotFound) {
			t.Fatal("delete retained record", disk, err)
		}
	}
	s.Close()
	s = open()
	for {
		err = step()
		if !errors.Is(err, volume.ErrBusy) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err != nil && err != errControlConflict {
		t.Fatal("resume", err)
	}
	if err = step(); err != nil {
		t.Fatal("complete", err)
	}
	live, err = s.Bucket(id)
	if err != nil {
		t.Fatal(err)
	}
	d = live.Describe()
	if d.DesiredPolicy != nil || d.Policy.StorageStrategy != "hdd" {
		t.Fatal("uncommitted policy")
	}
	pin = other
	check()
	if _, err = live.Append(ctx, principal{User: admin}, key, []byte("!"), receipt); err != nil {
		t.Fatal("retry after transfer", err)
	}
	got, _, err := live.Get(ctx, principal{User: admin}, key)
	if err != nil || string(got) != "first!" {
		t.Fatal("resumed payload", string(got), err)
	}
	// Relaxing the mask preserves the current disk. Only policy metadata changes.
	before, _ := s.placement.Load().lookup(client.ID(id), client.ObjectID{})
	mask, err = json.Marshal(PlacementMask{NodeSelection: "all", Storage: &storage})
	if err != nil {
		t.Fatal(err)
	}
	e = client.Encoder{}
	e.U16(2)
	e.ID(group)
	e.U64(3)
	e.Text("all disks")
	e.Blob(mask)
	if err = change(placementGroupSet, e.B); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err = step(); err != nil {
			t.Fatal("policy-only change", err)
		}
	}
	after, _ := s.placement.Load().lookup(client.ID(id), client.ObjectID{})
	if after.OwnerEpoch != before.OwnerEpoch || after.PolicyVersion <= before.PolicyVersion || after.Locations[0] != before.Locations[0] {
		t.Fatal("policy-only change moved data or stalled", before, after)
	}
	hidden := volume.ObjectID{101}
	if _, err = live.Put(ctx, principal{User: admin}, hidden, []byte("parent only"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	makeLeaf := func(name string, limit uint64) client.ID {
		t.Helper()
		clone := client.NewRequestID()
		e = client.Encoder{}
		e.U16(1)
		e.ID(clone)
		e.Text(name)
		e.ID(group)
		e.U8(0)
		e.U64(0)
		e.Bool(false)
		e.U64(limit)
		e.U32(540)
		if err = change(client.BucketCreateInGroup, e.B); err != nil {
			t.Fatal(err)
		}
		return clone
	}
	tiny := makeLeaf("tiny", 16)
	e = client.Encoder{}
	e.ID(client.ID(id))
	e.ID(tiny)
	if _, err = s.cloneCow(ctx, client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}, principal{User: admin}); err == nil {
		t.Fatal("clone exceeded logical quota")
	} else if statusOf(err) != 507 {
		t.Fatal("expected quota rejection", err)
	}
	if b, e := s.Bucket(volume.ID(tiny)); e != nil || len(b.Describe().ClonePeers) != 0 || len(live.Describe().ClonePeers) != 0 {
		t.Fatal("failed clone published edges", e)
	}
	clone := makeLeaf("leaf", 17)
	e = client.Encoder{}
	e.ID(client.ID(id))
	e.ID(clone)
	if _, err = s.cloneCow(ctx, client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}, principal{User: admin}); err != nil {
		t.Fatal("clone", err)
	}
	child, err := s.Bucket(volume.ID(clone))
	if err != nil {
		t.Fatal(err)
	}
	if size, e := child.logicalUsage(); e != nil || size != 17 {
		t.Fatal("clone usage", size, e)
	}
	got, _, err = child.Get(ctx, principal{User: admin}, key)
	if err != nil || string(got) != "first!" {
		t.Fatal("inherited payload", string(got), err)
	}
	if _, err = live.Put(ctx, principal{User: admin}, key, []byte("second"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal("source overwrite", err)
	}
	got, _, err = child.Get(ctx, principal{User: admin}, key)
	if err != nil || string(got) != "first!" {
		t.Fatal("lost preimage", string(got), err)
	}
	if err = child.Delete(ctx, principal{User: admin}, hidden, volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal("hide inherited", err)
	}
	grandID := client.NewRequestID()
	e = client.Encoder{}
	e.ID(clone)
	e.ID(grandID)
	e.Text("grandchild")
	if _, err = s.cloneCow(ctx, client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}, principal{User: admin}); err != nil {
		t.Fatal("clone again", err)
	}
	grand, err := s.Bucket(volume.ID(grandID))
	if err != nil {
		t.Fatal(err)
	}
	if n, e := grand.logicalUsage(); e != nil || n != 6 {
		t.Fatal("grandchild inherited size", n, e)
	}
	remove := func(target client.ID, victim *Bucket) {
		t.Helper()
		if err = change(client.BucketDelete, target[:]); err != nil {
			t.Fatal("delete leaf", err)
		}
		for !victim.Describe().DeletionComplete {
			if err = step(); err != nil && statusOf(err) != 503 {
				t.Fatal("reclaim", err)
			}
			select {
			case <-ctx.Done():
				t.Fatal("leaf not reclaimed", err)
			case <-time.After(15 * time.Millisecond):
			}
		}
	}
	remove(clone, child)
	if n, e := grand.logicalUsage(); e != nil || n != 6 {
		t.Fatal("reparented size", n, e)
	}
	got, _, err = grand.Get(ctx, principal{User: admin}, key)
	if err != nil || string(got) != "first!" {
		t.Fatal("middle deletion lost preimage", string(got), err)
	}
	if _, _, err = grand.Get(ctx, principal{User: admin}, hidden); !errors.Is(err, volume.ErrNotFound) {
		t.Fatal("resurrected inherited deletion", err)
	}
	if edges := grand.Describe().ClonePeers; len(edges) != 1 || edges[0].Bucket != id.String() {
		t.Fatal("incorrect reparent", edges)
	}
	remove(grandID, grand)
	if len(live.Describe().ClonePeers) != 0 {
		t.Fatal("stale edge")
	}
	got, _, err = live.Get(ctx, principal{User: admin}, key)
	if err != nil || string(got) != "second" {
		t.Fatal("deleted live payload", string(got), err)
	}

}

func TestCatalogPlacementThreeCopies(t *testing.T)  { checkCopies(t, false, false) }
func TestCatalogPlacementRaise(t *testing.T)        { checkCopies(t, true, false) }
func TestCatalogPlacementOutsideGroup(t *testing.T) { checkCopies(t, false, true) }
func checkCopies(t *testing.T, raise, outside bool) {
	a, b := startAutomaticDaemonPair(t, !outside)
	nodes := []*daemonTestNode{a, b}
	add := func(n *daemonTestNode) {
		if _, err := n.node.AddVolume(newID(), AddVolumeRequest{Name: "data", Class: "hdd", SizeBytes: 16 << 20}); err != nil {
			t.Fatal(err)
		}
	}
	add(a)
	if !outside {
		add(b)
		awaitReplicaDestinations(t, a.node, 2)
	}
	s := a.node
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := s.findAccount(s.cfg.Auth.BootstrapAdmin.Username)
	if err != nil {
		t.Fatal(err)
	}
	change := func(op uint16, body []byte, reject bool) {
		t.Helper()
		c := s.controller
		c.mu.Lock()
		defer c.mu.Unlock()
		m := client.Message{Kind: client.Request, ID: client.NewRequestID(), Opcode: op, Body: body}
		if _, _, err := c.change(ctx, nil, func() (*adminDraft, error) { return s.prepareAdminDraft(m, principal{User: admin}) }); reject && statusOf(err) != 409 || !reject && err != nil {
			t.Fatal("catalog mutation", op, reject, err)
		}
	}
	group, id := client.NewRequestID(), client.NewRequestID()
	storage := storagePolicy(DefaultBucketPolicy())
	set := func(rev uint64, reject bool) {
		if rev > 1 {
			storage = storagePolicy(DefaultBucketPolicy())
		} else if !raise || rev > 0 {
			storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 3, ACK: "all"}
		}
		mask := PlacementMask{NodeSelection: "all", Storage: &storage}
		if outside {
			storage = storagePolicy(DefaultBucketPolicy())
			target := b.node
			if rev > 0 {
				target = a.node
			}
			mask = PlacementMask{Nodes: []PlacementNode{{NodeID: target.scopes.node.String(), Mode: VolumesAll}}, Storage: &storage}
		}
		raw, err := json.Marshal(mask)
		if err != nil {
			t.Fatal(err)
		}
		var e client.Encoder
		e.U16(2)
		e.ID(group)
		e.U64(rev)
		e.Text("three")
		e.Blob(raw)
		change(placementGroupSet, e.B, reject)
	}
	join := func() {
		third := addReplicaThirdNode(t, a)
		nodes = append(nodes, third)
		add(third)
		for _, n := range nodes {
			awaitReplicaDestinations(t, n.node, 3)
		}
	}
	if !raise && !outside {
		set(0, true)
		if _, ok := s.placementGroups.Load().mask(group.String(), 0); ok {
			t.Fatal("rejected group published")
		}
		join()
	}
	set(0, false)
	var e = client.Encoder{}
	e.U16(1)
	e.ID(id)
	e.Text("copies")
	e.ID(group)
	e.U8(0)
	e.U64(0)
	e.Bool(true)
	e.U64(0)
	e.U32(540)
	change(client.BucketCreateInGroup, e.B, outside)
	write := func(s *Server) error {
		bucket, err := s.Bucket(volume.ID(id))
		if err != nil {
			return err
		}
		opt := volume.Options{RequestID: volume.ID(client.NewRequestID())}
		for {
			_, err = bucket.Put(ctx, principal{User: admin}, volume.ObjectID{1}, []byte("data"), opt)
			if err == nil || statusOf(err) != 503 {
				return err
			}
			select {
			case <-ctx.Done():
				return err
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	if raise {
		set(1, true)
		row, ok := s.placement.Load().lookup(id, client.ObjectID{})
		if !ok || len(row.Locations) != 1 {
			t.Fatal("lost prior placement", row)
		}
		for _, n := range nodes {
			if n.node.scopes.node == row.Locations[0].Node {
				bucket, err := n.node.Bucket(volume.ID(id))
				if err != nil {
					t.Fatal(err)
				}
				d := bucket.Describe()
				if d.DesiredPolicy != nil || d.Policy.Redundancy.Replicas == 3 {
					t.Fatal("premature policy")
				}
				if err := write(n.node); err != nil {
					t.Fatal("pending policy interrupted writes", err)
				}
			}
		}
		join()
		set(1, false)
	}
	if outside {
		for _, n := range nodes {
			if _, ok := n.node.placement.Load().lookup(id, client.ObjectID{}); ok {
				t.Fatal("assigned proposer outside placement group")
			}
		}
		add(b)
		awaitReplicaDestinations(t, s, 2)
		change(client.BucketCreateInGroup, e.B, false)
		row, ok := b.node.placement.Load().lookup(id, client.ObjectID{})
		if !ok || len(row.Locations) != 1 || row.Locations[0].Node != b.node.scopes.node {
			t.Fatal(row)
		}
		if err := write(b.node); err != nil {
			t.Fatal(err)
		}
		discard := volume.ObjectID{22}
		victim, err := b.node.Bucket(volume.ID(id))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = victim.Put(ctx, principal{User: admin}, discard, []byte("discard"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
		set(1, false)
		coord := s
		if b.node.scopes.node.String() < s.scopes.node.String() {
			coord = b.node
		}
		advance := func(n *Server) error {
			c, _, _, err := n.scopes.preparePGCatalog(time.Now())
			if err != nil {
				return err
			}
			n.scopes.replacePGCatalog(c)
			return n.scopes.advanceGroup(c, group.String(), true)
		}

		for _, n := range nodes {
			query := client.Encoder{}
			query.ID(id)
			query.B = append(query.B, make([]byte, 32)...)
			wire, hint, err := n.node.getObjectMap(client.Message{Body: query.B}, principal{User: admin})
			patch, decode := client.DecodeMapPatch(wire)
			if err != nil || decode != nil || patch.Entries[0].Locations[0].Node != b.node.scopes.node || len(hint) != 50 || client.ID(hint[:16]) != s.scopes.node {
				t.Fatal("missing published pair", err, decode, hint)
			}
		}
		var redirect *objectRedirect
		if err := s.checkObjectOwner(volume.ID(id), volume.ObjectID{1}); !errors.As(err, &redirect) || redirect.status() != 302 {
			t.Fatal("NEW did not redirect to OLD", err)
		}
		// Lose the page release notification after OLD has durably advanced.
		// NEW must resolve ownership from OLD even without restarting either node.
		r := b.node.scopes
		src, err := b.node.Bucket(volume.ID(id))
		if err != nil {
			t.Fatal(err)
		}
		before, _ := b.node.routingPatch(volume.ID(id), volume.ObjectID{1})
		goal, _ := b.node.currentSystem.Load().next.lookup(id, client.ObjectID{1})
		plan, ok := r.diffPlacementTarget(placementTarget{description: src.Describe(), shape: placementShape{bucket: id, copies: 1}, locations: goal.Locations}, before)
		if !ok {
			t.Fatal("missing move")
		}
		if err = r.reserve(plan); err != nil {
			t.Fatal(err)
		}
		if _, err = r.call(ctx, plan.Target, peerRangeReserve, mustRangeWire(plan)); err != nil {
			t.Fatal(err)
		}
		k := volume.Key{Bucket: volume.ID(id), Object: volume.ObjectID{1}}
		if err = r.sendRecord(ctx, plan, r.sourceVolumes(plan)[0], k, volume.Info{}); err != nil {
			t.Fatal(err)
		}
		msg := rangeMessage(peerRangeSnapshot, plan.id())
		if _, err = r.call(ctx, plan.Target, peerRangeSnapshot, msg.B); err != nil {
			t.Fatal(err)
		}
		r.mu.Lock()
		err = r.recordCut(r.txns[plan.id()], plan.id(), &keyCut{Through: k.Object})
		r.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		dest, err := s.Bucket(volume.ID(id))
		if err != nil {
			t.Fatal(err)
		}
		if got, _, e := dest.Get(ctx, principal{User: admin}, k.Object); e != nil || string(got) != "data" {
			t.Fatal("lost release", string(got), e)
		}
		if _, e := dest.Append(ctx, principal{User: admin}, k.Object, []byte("!"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); e != nil {
			t.Fatal("new write", e)
		}
		deleteDone := make(chan error, 1)
		deletion := volume.Options{RequestID: volume.ID(client.NewRequestID())}
		go func() { deleteDone <- src.Delete(ctx, principal{User: admin}, discard, deletion) }()
		for {
			r.mu.Lock()
			_, queued := r.txns[plan.id()].priority[discard]
			r.mu.Unlock()
			if queued {
				break
			}
			select {
			case err := <-deleteDone:
				t.Fatal("premature delete result", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(time.Millisecond):
			}
		}
		h, err := r.sourceVolumes(plan)[0].Open(false)
		if err != nil {
			t.Fatal(err)
		}
		_, err = h.RecordInfo(volume.Key{Bucket: volume.ID(id), Object: discard})
		h.Close()
		if !errors.Is(err, volume.ErrNotFound) {
			t.Fatal("OLD retained payload", err)
		}
		if err := advance(b.node); err != nil && err != errControlConflict {
			t.Fatal("execute remote", err)
		}
		if err = <-deleteDone; !errors.As(err, &redirect) || redirect.patch.Entries[0].Locations[0].Node != s.scopes.node {
			t.Fatal("DELETE redirect", err)
		}
		if err = dest.Delete(ctx, principal{User: admin}, discard, deletion); err != nil {
			t.Fatal("complete DELETE", err)
		}
		if err := advance(coord); err != nil {
			t.Fatal("complete remote", err)
		}
		bucket, err := s.Bucket(volume.ID(id))
		if err != nil {
			t.Fatal(err)
		}
		got, _, err := bucket.Get(ctx, principal{User: admin}, volume.ObjectID{1})
		if err != nil || string(got) != "data!" {
			t.Fatal("remote move", string(got), err)
		}
		return
	}
	for {
		ready := true
		var owner *Server
		for _, n := range nodes {
			row, ok := n.node.placement.Load().lookup(id, client.ObjectID{})
			if !ok || len(row.Locations) != 3 {
				ready = false
				break
			}
			if raise {
				b, e := n.node.Bucket(volume.ID(id))
				if e != nil {
					t.Fatal(e)
				}
				d := b.Describe()
				if d.DesiredPolicy != nil || d.Policy.Redundancy.Replicas != 3 || len(n.node.currentSystem.Load().next.bucketEntries(id)) != 0 {
					ready = false
					break
				}
			}
			if row.Locations[0].Node == n.node.scopes.node {
				owner = n.node
			}
		}
		if ready && owner != nil {
			status := owner.bucketReplicationStatus(id)
			if status == nil || status.RequiredCopies != 3 || status.MinimumCopies != 3 || status.MissingCopies != 0 {
				t.Fatal("replica status", status)
			}
			if !raise {
				if err = write(owner); err != nil {
					t.Fatal("replicated write", err)
				}
			}
			for _, n := range nodes {
				bucket, err := n.node.Bucket(volume.ID(id))
				if err != nil {
					t.Fatal(err)
				}
				got, _, err := bucket.Get(ctx, principal{User: admin}, volume.ObjectID{1})
				if err != nil || string(got) != "data" {
					t.Fatal("replica", string(got), err)
				}
			}
			if raise {
				for _, pg := range s.placementGroups.Load().object.Groups {
					if pg.ID == group.String() {
						set(pg.Revision, false)
					}
				}
				for {
					retired := 0
					for _, n := range nodes {
						row, _ := n.node.placement.Load().lookup(id, client.ObjectID{})
						if len(row.Locations) != 1 || len(n.node.currentSystem.Load().next.bucketEntries(id)) != 0 {
							continue
						}
						b, err := n.node.Bucket(volume.ID(id))
						if err != nil {
							t.Fatal(err)
						}
						if b.Describe().DesiredPolicy != nil {
							continue
						}
						if row.Locations[0].Node == n.node.scopes.node {
							got, _, err := b.Get(ctx, principal{User: admin}, volume.ObjectID{1})
							if err != nil || string(got) != "data" {
								t.Fatal("lost survivor", err)
							}
						} else {
							for _, v := range b.volumesFor(b.storageDescription()) {
								h, e := v.Open(false)
								if e != nil {
									t.Fatal(e)
								}
								_, e = h.RecordInfo(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{1}})
								h.Close()
								if !errors.Is(e, volume.ErrNotFound) {
									t.Fatal("retained retired copy", e)
								}
							}
						}
						retired++
					}
					if retired == len(nodes) {
						break
					}
					select {
					case <-ctx.Done():
						t.Fatal("replica reduction stalled")
					case <-time.After(15 * time.Millisecond):
					}
				}
			}
			return
		}
		select {
		case <-ctx.Done():
			for _, n := range nodes {
				v := n.node.currentSystem.Load()
				t.Log(n.node.scopes.node, v.manifest.Sequence, n.node.placement.Load().bucketEntries(id), v.next.bucketEntries(id))
			}
			t.Fatal("unplaced after third node joined")
		case <-time.After(25 * time.Millisecond):
		}
	}
}
func TestPlacementAdmissionCountsDistinctSelectedNodes(t *testing.T) {
	first, second := client.ID{1}, client.ID{2}
	membership := client.Membership{Members: []client.Member{{ID: first}, {ID: second}}}
	group := client.ID{9}.String()
	storage := storagePolicy(DefaultBucketPolicy())
	storage.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
	for _, tc := range []struct {
		name  string
		nodes []PlacementNode
		ok    bool
	}{
		{"one-node-many-volumes", []PlacementNode{{NodeID: first.String(), Mode: VolumesWhitelist, Volumes: []string{client.ID{3}.String(), client.ID{4}.String()}}}, false},
		{"two-nodes", []PlacementNode{{NodeID: first.String(), Mode: VolumesAll}, {NodeID: second.String(), Mode: VolumesAll}}, true},
		{"empty-whitelist", []PlacementNode{{NodeID: first.String(), Mode: VolumesAll}, {NodeID: second.String(), Mode: VolumesWhitelist}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			image, err := compilePlacementGroups(placementGroupsObject{Schema: 2, Groups: []PlacementGroup{{ID: group, Name: "test", Revision: 1, Effective: PlacementMask{Version: 1, Storage: &storage, NodeSelection: "list", Nodes: tc.nodes}}}})
			if err != nil {
				t.Fatal(err)
			}
			p := storage.project(DefaultBucketPolicy())
			p.PlacementGroup, p.PlacementMaskVersion = group, 1
			row := client.RangeEntry{Locations: []client.Location{{Node: first, Volume: client.ID{3}, Class: uint8(volume.HDD)}, {Node: second, Volume: client.ID{4}, Class: uint8(volume.HDD), Role: 1}}}
			if validCopies(p, membership, image, row) != tc.ok {
				t.Fatal("mask not respected")
			}
			row.Locations[1].Node = first
			if validCopies(p, membership, image, row) {
				t.Fatal("two disks on one node counted as replicas")
			}
		})
	}
}

func TestFinishDeleteRechecksPendingOwner(t *testing.T) {
	// DELETE has already run. The final owner check can encounter a
	// pending cut and must honor cancellation without replaying DELETE.
	s := &Server{controller: &clusterController{}}
	bucket, key := volume.ID{1}, volume.ObjectID{2}
	r := &rangeManager{server: s, node: client.ID{3}}
	s.scopes = r
	txn := &rangeTxn{
		plan:    rangePlan{Before: client.MapPatch{Bucket: client.ID(bucket)}, Source: client.ID{4}, Target: r.node},
		pending: &keyCut{Through: key, done: make(chan struct{})},
	}
	r.txns = map[[32]byte]*rangeTxn{{}: txn}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.finishDelete(ctx, bucket, key); !errors.Is(err, context.Canceled) {
		t.Fatalf("final owner check returned %v, want cancellation", err)
	}
}
