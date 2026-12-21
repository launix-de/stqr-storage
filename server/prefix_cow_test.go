// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func prefixCloneMessage(src, dst volume.ID) client.Message {
	e := client.Encoder{}
	e.ID(client.ID(src))
	e.ID(client.ID(dst))
	return userMessage(client.BucketClone, e)
}
func prefixReadGrant(t *testing.T, s *Server, b *Bucket, p principal, rights BucketPermissions) {
	t.Helper()
	e := client.Encoder{}
	e.ID(client.ID(b.ID()))
	id, err := parseID(p.User.ID)
	if err != nil {
		t.Fatal(err)
	}
	e.ID(client.ID(id))
	opcode := client.BucketGrant
	if rights == 0 {
		opcode = client.BucketRevoke
	} else {
		e.U32(uint32(rights))
	}
	raw, status := s.dispatchAs(userMessage(opcode, e), nil, userPrincipal(t, s))
	if status != 200 {
		t.Fatalf("grant status%d %x", status, raw)
	}
}
func TestPrefixCOWReadableSourceQuotaAndReplay(t *testing.T) {
	s := storageTestServer(t)
	addTestVolume(t, s, "prefix-cow", "hdd", 32<<20)
	alice := prefixTestUser(t, s, "alice", 10)
	bob := prefixTestUser(t, s, "bob", -1)
	source, _ := createProtocolBucket(t, s, "published")
	prefixReadGrant(t, s, source, alice, BucketRead)
	prefixReadGrant(t, s, source, bob, BucketRead)
	admin := userPrincipal(t, s)
	ctx := context.Background()
	oid := volume.ObjectID{31}
	if _, err := source.Put(ctx, admin, oid, []byte("before"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	target := prefixCreate(t, s, alice, "alice-copy")
	copy := prefixCloneMessage(source.ID(), target.ID())
	raw, status := s.dispatchAs(copy, nil, alice)
	if status != 200 {
		t.Fatalf("copy %d %x", status, raw)
	}
	if len(target.Describe().ClonePeers) != 1 {
		t.Fatal("not a COW connection")
	}
	if used, err := s.userQuotaUsage(alice.User.ID); err != nil || used != 6 {
		t.Fatal("inherited logical charge", used, err)
	}
	if _, err := source.Put(ctx, admin, oid, []byte("after-longer"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if raw, status = s.dispatchAs(copy, nil, alice); status != 200 {
		t.Fatalf("retry %d %x", status, raw)
	}
	data, _, err := target.Get(ctx, alice, oid)
	if err != nil || string(data) != "before" {
		t.Fatal("snapshot changed on retry", string(data), err)
	}
	if _, _, err = target.Get(ctx, bob, oid); !errors.Is(err, ErrBucketForbidden) {
		t.Fatal("source grant leaked to destination", err)
	}
	if _, err = source.Put(ctx, alice, oid, []byte("forbidden"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); !errors.Is(err, ErrBucketForbidden) {
		t.Fatal("clone granted source write", err)
	}
	if _, err = target.Put(ctx, alice, volume.ObjectID{32}, []byte("1234"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	another := prefixCreate(t, s, alice, "alice-over-quota")
	if raw, status = s.dispatchAs(prefixCloneMessage(source.ID(), another.ID()), nil, alice); status != 507 {
		t.Fatalf("quota clone %d %x", status, raw)
	}
	if len(another.Describe().ClonePeers) != 0 || len(source.Describe().ClonePeers) != 1 {
		t.Fatal("rejected clone published edges")
	}
	if used, err := s.userQuotaUsage(alice.User.ID); err != nil || used != 10 {
		t.Fatal("failed copy changed usage", used, err)
	}
}

func TestPrefixCOWAuthorizationBoundaries(t *testing.T) {
	s := storageTestServer(t)
	addTestVolume(t, s, "prefix-cow-auth", "hdd", 32<<20)
	alice := prefixTestUser(t, s, "alice", -1)
	bob := prefixTestUser(t, s, "bob", -1)
	zero := prefixTestUser(t, s, "zero", 0)
	source, _ := createProtocolBucket(t, s, "source")
	own := prefixCreate(t, s, alice, "alice-own")
	foreign := prefixCreate(t, s, bob, "bob-own")
	// WRITE implies READ; an append-only grant is a source without READ.
	prefixReadGrant(t, s, source, alice, BucketAppend)
	if _, status := s.dispatchAs(prefixCloneMessage(source.ID(), own.ID()), nil, alice); status != 403 {
		t.Fatal("append-only source", status)
	}
	prefixReadGrant(t, s, source, alice, BucketRead)
	prefixReadGrant(t, s, foreign, alice, BucketAllPermissions)
	if _, status := s.dispatchAs(prefixCloneMessage(source.ID(), foreign.ID()), nil, alice); status != 403 {
		t.Fatal("foreign destination", status)
	}
	adminNamed, _ := createProtocolBucket(t, s, "alice-admin-owned")
	prefixReadGrant(t, s, adminNamed, alice, BucketAllPermissions)
	if _, status := s.dispatchAs(prefixCloneMessage(source.ID(), adminNamed.ID()), nil, alice); status != 403 {
		t.Fatal("name alone proves no ownership", status)
	}
	stale := alice
	stale.User.PasswordHash = "stale"
	if _, status := s.dispatchAs(prefixCloneMessage(source.ID(), own.ID()), nil, stale); status != 403 {
		t.Fatal("stale verifier", status)
	}
	bound := alice
	bound.connection = &connectionAuthorization{bucket: source, accountID: alice.User.ID, accountRevision: frontendAccountRevision(alice.User), permissions: BucketRead}
	if _, status := s.dispatchAs(prefixCloneMessage(source.ID(), own.ID()), nil, bound); status != 403 {
		t.Fatal("bucket-bound control", status)
	}
	if _, status := s.dispatchAs(prefixCloneMessage(source.ID(), own.ID()), nil, zero); status != 403 {
		t.Fatal("zero permission", status)
	}
	if _, status := s.dispatchAs(prefixCloneMessage(systemBucket, own.ID()), nil, alice); status != 400 {
		t.Fatal("system source", status)
	}
	e := client.Encoder{}
	e.ID(client.ID(own.ID()))
	if _, status := s.dispatchAs(userMessage(client.BucketClear, e), nil, alice); status != 403 {
		t.Fatal("clone escalated to clear", status)
	}
	// A revoked destination WRITE grant also prevents a clone into one's own ID.
	prefixReadGrant(t, s, own, alice, BucketRead)
	if _, status := s.dispatchAs(prefixCloneMessage(source.ID(), own.ID()), nil, alice); status != 403 {
		t.Fatal("destination grant revoked", status)
	}

	renamed := prefixCreate(t, s, alice, "alice-renamed")
	e = client.Encoder{}
	e.ID(client.ID(renamed.ID()))
	e.Text("outside-prefix")
	if _, status := s.dispatchAs(userMessage(client.BucketRename, e), nil, userPrincipal(t, s)); status != 200 {
		t.Fatal("rename fixture", status)
	}
	if _, status := s.dispatchAs(prefixCloneMessage(source.ID(), renamed.ID()), nil, alice); status != 403 {
		t.Fatal("current prefix required", status)
	}
	prefixReadGrant(t, s, own, alice, BucketAllPermissions)
	if _, err := own.Put(context.Background(), alice, volume.ObjectID{1}, []byte("keep"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if _, status := s.dispatchAs(prefixCloneMessage(source.ID(), own.ID()), nil, alice); status != 409 {
		t.Fatal("nonempty destination overwritten", status)
	}
	if len(source.Describe().ClonePeers) != 0 {
		t.Fatal("unauthorized edge published")
	}
}

func TestPrefixCOWSDKAndForwardedCluster(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	addTestVolume(t, a.node, "prefix-cow-a", "hdd", 32<<20)
	addTestVolume(t, b.node, "prefix-cow-b", "hdd", 32<<20)
	user := prefixTestUser(t, a.node, "cloner", 16)
	source, _ := createProtocolBucket(t, a.node, "base-readable")
	prefixReadGrant(t, a.node, source, user, BucketRead)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	oid := client.ObjectID{93}
	a.node.mu.RLock()
	admin := a.node.cfg.Auth.BootstrapAdmin
	a.node.mu.RUnlock()
	writer, err := client.Dial(ctx, a.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(source.ID()), "cow-test")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = writer.Put(ctx, oid, []byte("cluster"), client.PutOptions{}); err != nil {
		writer.Close()
		t.Fatal(err)
	}
	writer.Close()
	// Enter through the non-coordinator, exercising trusted-peer delegation and
	// rechecking the ordinary account's source ACL at the receiving coordinator.
	entry := a
	if a.node.control.ledger.node == a.node.cowMembers()[0] {
		entry = b
	}
	before := a.node.currentSystem.Load().manifest.Sequence
	destination, err := client.CreatePrefixBucketCopy(ctx, entry.node.cfg.Node.Advertise, user.User.Name, "prefix-password", "cloner-copy", client.BucketID(source.ID()))
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range []*daemonTestNode{a, b} {
		if view := node.node.currentSystem.Load(); view.manifest.Sequence != before+1 {
			t.Fatal("create and clone used multiple catalog rounds", before, view.manifest.Sequence)
		}
		reader, err := client.Dial(ctx, node.node.cfg.Node.Advertise, user.User.Name, "prefix-password", client.ID(destination), "cow-test")
		if err != nil {
			t.Fatal(err)
		}
		data, _, readErr := reader.Get(ctx, oid)
		reader.Close()
		if readErr != nil || string(data) != "cluster" {
			t.Fatal(node.node.cfg.Node.Advertise, string(data), readErr)
		}
	}
	// An already owned prefix with other bytes spends the same account domain.
	if _, err = client.CreatePrefixBucketCopy(ctx, entry.node.cfg.Node.Advertise, user.User.Name, "prefix-password", "cloner-second", client.BucketID(source.ID())); err != nil {
		t.Fatal(err)
	}
	failed, err := client.CreatePrefixBucketCopy(ctx, entry.node.cfg.Node.Advertise, user.User.Name, "prefix-password", "cloner-third", client.BucketID(source.ID()))
	if err == nil {
		t.Fatal("distributed COW exceeded shared quota")
	}
	for _, node := range []*daemonTestNode{a, b} {
		if _, err := node.node.Bucket(volume.ID(failed)); !errors.Is(err, ErrBucketNotFound) {
			t.Fatal("rejected clone left a bucket", err)
		}
	}
	prefixReadGrant(t, a.node, source, user, 0)
	dest, err := client.CreatePrefixBucket(ctx, entry.node.cfg.Node.Advertise, user.User.Name, "prefix-password", "cloner-revoked")
	if err != nil {
		t.Fatal(err)
	}
	err = client.ClonePrefixBucket(ctx, entry.node.cfg.Node.Advertise, user.User.Name, "prefix-password", client.BucketID(source.ID()), dest, client.NewRequestID())
	var status *client.StatusError
	if !errors.As(err, &status) || status.Status != 403 {
		t.Fatal("forwarded revoked source", err)
	}
}

func TestPrefixCOWSDKStandalone(t *testing.T) {
	s := storageTestServer(t)
	addTestVolume(t, s, "prefix-cow-sdk", "hdd", 16<<20)
	p := prefixTestUser(t, s, "sdk", -1)
	source, _ := createProtocolBucket(t, s, "base")
	prefixReadGrant(t, s, source, p, BucketRead)

	// The ordinary control WebSocket capability survives erased password hashes;
	// READ on a locked source still suffices and does not unlock it.
	e := client.Encoder{}
	e.ID(client.ID(source.ID()))
	e.Bool(true)
	if _, status := s.dispatchAs(userMessage(client.BucketLock, e), nil, userPrincipal(t, s)); status != 200 {
		t.Fatal(status)
	}
	capTarget := prefixCreate(t, s, p, "sdk-capability")
	capPrincipal := p
	capPrincipal.User.PasswordHash = ""
	capPrincipal.connection = &connectionAuthorization{accountID: p.User.ID, accountRevision: frontendAccountRevision(p.User)}
	if raw, status := s.dispatchAs(prefixCloneMessage(source.ID(), capTarget.ID()), nil, capPrincipal); status != 200 {
		t.Fatalf("capability clone%d %x", status, raw)
	}
	http := httptest.NewServer(s.Handler())
	defer http.Close()
	id, err := client.CreatePrefixBucketCopy(context.Background(), http.URL, p.User.Name, "prefix-password", "sdk-copy", client.BucketID(source.ID()))
	if err != nil {
		t.Fatal(err)
	}
	if err := client.CreatePrefixBucketCopyWithID(context.Background(), http.URL, p.User.Name, "prefix-password", "sdk-copy", client.BucketID(source.ID()), id); err != nil {
		t.Fatal("atomic clone replay", err)
	}
	target, err := s.Bucket(volume.ID(id))
	if err != nil || len(target.Describe().ClonePeers) != 1 {
		t.Fatal("empty-source COW", err)
	}
}

func TestCOWCreateInheritsOwnerAndPublishesOneGeneration(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	addTestVolume(t, a.node, "first", "hdd", 16<<20)
	addTestVolume(t, b.node, "second", "hdd", 16<<20)
	source, _ := createProtocolBucket(t, a.node, "template")
	origin := a.node
	row, ok := a.node.placement.Load().lookup(client.ID(source.ID()), client.ObjectID{17})
	if !ok || len(row.Locations) != 1 {
		t.Fatal("expected one primary")
	}
	if row.Locations[0].Node == b.node.scopes.node {
		a, b = b, a
		var err error
		source, err = a.node.Bucket(source.ID())
		if err != nil {
			t.Fatal(err)
		}
	}
	actor, key := userPrincipal(t, origin), volume.ObjectID{17}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := source.Put(ctx, actor, key, []byte("before"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	if rows := a.node.placement.Load().bucketEntries(client.ID(source.ID())); len(rows) != 1 || len(rows[0].Locations) != 1 {
		t.Fatal("expected one primary")
	}
	dst := client.NewRequestID()
	var e client.Encoder
	e.ID(client.ID(source.ID()))
	e.ID(dst)
	e.Text("snapshot")
	before := a.node.currentSystem.Load().manifest.Sequence
	if _, status, reply := adminBucketMessage(t, origin, client.BucketClone, e.B); status != 200 {
		t.Fatal(status, reply)
	}
	if _, err := source.Put(ctx, actor, key, []byte("after"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	for _, node := range []*Server{a.node, b.node} {
		view := node.currentSystem.Load()
		if view.manifest.Sequence != before+1 {
			t.Fatal(view.manifest.Sequence, before)
		}
		if !alignedPrimaries(view.placement.bucketEntries(client.ID(source.ID())), view.placement.bucketEntries(dst)) {
			t.Fatal("different owners")
		}
		child, err := node.Bucket(volume.ID(dst))
		if err != nil {
			t.Fatal(err)
		}
		if d := child.Describe(); d.Revision != 1 || d.COWGeneration != before+1 || len(d.ClonePeers) != 1 {
			t.Fatal("partial publication", d.Revision, d.COWGeneration)
		}
	}
	child, _ := a.node.Bucket(volume.ID(dst))
	if data, _, err := child.Get(ctx, actor, key); err != nil || string(data) != "before" {
		t.Fatal("snapshot", string(data), err)
	}
}
