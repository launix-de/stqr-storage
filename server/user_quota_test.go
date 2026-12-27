// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestUserQuotaInheritedCloneIsLogicalAndPreimageDoesNotChargeAgain(t *testing.T) {
	s := storageTestServer(t)
	addTestVolume(t, s, "quota-cow", "hdd", 32<<20)
	p := prefixTestUser(t, s, "cow", 10)
	src, _ := createProtocolBucket(t, s, "admin-base")
	target := prefixCreate(t, s, p, "cow-child")
	id := volume.ObjectID{1}
	ctx := context.Background()
	admin := userPrincipal(t, s)
	if _, err := src.Put(ctx, admin, id, []byte("123456"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	clone := func(dst *Bucket) error {
		e := client.Encoder{}
		e.ID(client.ID(src.ID()))
		e.ID(client.ID(dst.ID()))
		_, err := s.executeBucketCopy(ctx, client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}, admin)
		return err
	}
	if err := clone(target); err != nil {
		t.Fatal(err)
	}
	if n, err := s.userQuotaUsage(p.User.ID); err != nil || n != 6 {
		t.Fatal("inherited bytes not counted", n, err)
	}
	if _, err := src.Put(ctx, admin, id, []byte("source changed"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if n, err := s.userQuotaUsage(p.User.ID); err != nil || n != 6 {
		t.Fatal("preimage charged twice", n, err)
	}
	if _, err := target.Put(ctx, p, volume.ObjectID{2}, []byte("1234"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	other := prefixCreate(t, s, p, "cow-second")
	if err := clone(other); !errors.Is(err, volume.ErrFull) {
		t.Fatal("clone exceeded aggregate quota", err)
	}
	if len(other.Describe().ClonePeers) != 0 {
		t.Fatal("failed clone published edges")
	}
	if n, err := s.userQuotaUsage(p.User.ID); err != nil || n != 10 {
		t.Fatal(n, err)
	}
}

func TestUserQuotaDistributedCreditsAcrossOwnedBuckets(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	av := addTestVolume(t, a.node, "quota-user-a", "hdd", 16<<20)
	bv := addTestVolume(t, b.node, "quota-user-b", "hdd", 16<<20)
	p := prefixTestUser(t, a.node, "distributed", 1<<20)
	first := prefixCreate(t, a.node, p, "distributed-a")
	second := prefixCreate(t, a.node, p, "distributed-b")
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	nodes := map[client.ID]*daemonTestNode{a.node.control.ledger.node: a, b.node.control.ledger.node: b}
	pin := func(bucket *Bucket, target *daemonTestNode, volumeID string) {
		t.Helper()
		patch, _ := a.node.routingPatch(bucket.ID(), volume.ObjectID{})
		if patch.Entries[0].Locations[0].Node == target.node.control.ledger.node {
			return
		}
		vid, err := parseID(volumeID)
		if err != nil {
			t.Fatal(err)
		}
		plan, err := planRangeMove(patch, patch.Entries[0], target.node.control.ledger.node, vid, uint8(volume.HDD), 0)
		if err != nil {
			t.Fatal(err)
		}
		source := nodes[plan.Source]
		splitNext(t, plan, source, target)
		if err = source.node.scopes.move(ctx, plan); err != nil {
			t.Fatal("pin", err)
		}
	}
	pin(first, a, av.VolumeID)
	pin(second, b, bv.VolumeID)
	left, err := a.node.Bucket(first.ID())
	if err != nil {
		t.Fatal(err)
	}
	right, err := b.node.Bucket(second.ID())
	if err != nil {
		t.Fatal(err)
	}
	put := func(bucket *Bucket, key byte, n int) error {
		return retryQuotaCall(func() error {
			_, err := bucket.Put(ctx, p, volume.ObjectID{key}, bytes.Repeat([]byte{key}, n), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())})
			return err
		})
	}
	// Force the first write to borrow from a node with a cold prefix.
	// No local write or capacity probe on that node can warm it for us.
	allow, err := a.node.quotaAllowance(userQuotaDomain(p.User.ID))
	if err != nil {
		t.Fatal(err)
	}
	if allow > 512<<10 {
		left, right = right, left
	}
	donorBuckets, _, err := right.server.parallelUserQuotaMembers(p.User.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range donorBuckets {
		b.usage.mu.Lock()
		b.usage.invalidate()
		b.usage.mu.Unlock()
	}
	if err = put(left, 1, 600<<10); err != nil {
		t.Fatal("left", err)
	}
	if err = put(right, 2, 400<<10); err != nil {
		for _, node := range []*Server{a.node, b.node} {
			usage, x := node.userQuotaUsage(p.User.ID)
			credits, y := node.quotaAllowance(userQuotaDomain(p.User.ID))
			t.Log("usage,allow", usage, x, credits, y)
		}
		t.Fatal("right credit transfer", err)
	}
	if err = put(right, 3, 40<<10); !errors.Is(err, volume.ErrFull) {
		t.Fatal("cross-node aggregate overflow", err)
	}
	var totalAllowance, totalUsage uint64
	for _, node := range []*Server{a.node, b.node} {
		node.opMu.Lock()
		allow, e := node.quotaAllowance(userQuotaDomain(p.User.ID))
		if e != nil {
			node.opMu.Unlock()
			t.Fatal(e)
		}
		used, e := node.userQuotaUsage(p.User.ID)
		node.opMu.Unlock()
		if e != nil {
			t.Fatal(e)
		}
		totalAllowance += allow
		totalUsage += used
	}
	if totalAllowance != 1<<20 || totalUsage != 1000<<10 {
		t.Fatal("quota credits or logical usage not conserved", totalAllowance, totalUsage)
	}
}

func TestUserQuotaDashboardBrowser(t *testing.T) {
	if os.Getenv("STQR_TEST_BROWSER_MODULE") == "" {
		t.Skip("set STQR_TEST_BROWSER_MODULE for Playwright")
	}
	s := testServer(t)
	addTestVolume(t, s, "quota-ui", "hdd", 16<<20)
	group := volume.ID(client.NewRequestID())
	storage := storagePolicy(DefaultBucketPolicy())
	centralPGRequest(t, s, group, 0, PlacementMask{NodeSelection: "all", Storage: &storage})
	p := prefixTestUser(t, s, "quota-ui-user", 0)
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	cfg, _ := json.Marshal(map[string]string{"url": host.URL, "username": s.cfg.Auth.BootstrapAdmin.Username, "password": s.cfg.Auth.BootstrapAdmin.Password, "user": p.User.ID, "group": group.String(), "screenshot": os.Getenv("STQR_USER_QUOTA_SCREENSHOT")})
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "dashboard_user_quota_browser.mjs")
	cmd.Stdin = bytes.NewReader(cfg)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("quota browser: %v\n%s", err, out)
	}
	t.Log(string(out))
	current, err := s.findAccountID(p.User.ID)
	if err != nil || current.PrefixQuota != -1 || current.PrefixGroup != group.String() {
		t.Fatal(current.PrefixQuota, current.PrefixGroup, err)
	}
}

// A finite account budget must not turn independent volumes into a node-wide
// storage mutex. Reservations cover A's admitted bytes while its payload stalls.
func TestUserQuotaParallelIndependentVolumes(t *testing.T) {
	otherPayload := bytes.Repeat([]byte{2}, 2*volume.PageSize)
	limit := int64(20 + len(otherPayload) + 8) // A + B + existing seed bytes
	var owner principal
	build := func() (*Server, *Bucket, *Bucket, *volume.Volume, *volume.Volume, principal) {
		s := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false).node
		owner = prefixTestUser(t, s, "parallel-budget", limit)
		s, a, b, va, vb := parallelAdmissionOn(t, s, false, "logical", 1<<20, true)
		s.opMu.Lock()
		da, db := a.Describe(), b.Describe()
		da.PrefixOwnerID, db.PrefixOwnerID = owner.User.ID, owner.User.ID
		err := s.buckets.saveBatch([]BucketDescription{da, db})
		s.publishQuotaPoliciesLocked()
		if err == nil {
			_, err = a.logicalUsage()
		}
		if err == nil {
			_, err = b.logicalUsage()
		}
		p := quotaPrincipal(t, s)
		if err == nil {
			err = s.prepareParallelMutation(a, p, volume.ObjectID{2})
		}
		s.opMu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		return s, a, b, va, vb, p
	}
	// Probe after creator-bound identities and usage are installed. The small
	// B volume's entire physical page domain must also be independent of A.
	s, a, b, _, _, p, firstID, otherID := parallelIndependentFixture(t, build, quotaSpreadID(2), quotaSpreadID(130))
	s.opMu.RLock()
	ready := s.parallelMutationReady(a, p, firstID) && s.parallelMutationReady(b, p, otherID)
	s.opMu.RUnlock()
	if !ready {
		t.Fatal("finite account did not enable parallel admission")
	}
	gate := &parallelPayloadGate{Reader: bytes.NewReader(bytes.Repeat([]byte{1}, 20)), entered: make(chan struct{}), release: make(chan struct{})}
	var release sync.Once
	defer release.Do(func() { close(gate.release) })
	first := make(chan error, 1)
	go func() {
		_, e := a.mutateUnmetered(context.Background(), p, firstID, 0x0102, 0, 20, gate, nil, quotaStripeOptions(a.ID(), firstID))
		first <- e
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("A did not reach payload")
	}
	second := make(chan error, 1)
	go func() {
		_, e := b.Put(context.Background(), p, otherID, otherPayload, quotaStripeOptions(b.ID(), otherID))
		second <- e
	}()
	awaitParallel(t, second)
	// The admitted A + committed B + seed bytes exactly exhaust the finite
	// account budget. A distinct request on B's safe stripe may not spend A.
	overID := parallelObjectAtStripe(b.ID(), quotaSpreadID(131), stripelock.Object(b.ID(), otherID))
	overOptions := quotaStripeOptions(b.ID(), overID)
	overOptions.RequestID[0] = 0x72 // distinct receipt, same independent stripe
	_, err := b.Put(context.Background(), p, overID, []byte{3}, overOptions)
	if !errors.Is(err, volume.ErrFull) {
		t.Fatalf("in-flight account growth was spendable: %v", err)
	}
	admin := make(chan struct{})
	ownerID := newVolumeID(owner.User.ID)
	go func() {
		// Quota/identity edits fence this actor in the shared pool. The node
		// planner mutex intentionally no longer serializes payload requests.
		guard := stripelock.Lock(stripelock.Identity(ownerID[:]))
		guard.Close()
		close(admin)
	}()
	select {
	case <-admin:
		t.Fatal("admin freeze passed active writer")
	case <-time.After(20 * time.Millisecond):
	}
	release.Do(func() { close(gate.release) })
	awaitParallel(t, first)
	select {
	case <-admin:
	case <-time.After(3 * time.Second):
		t.Fatal("admin freeze did not resume")
	}
	if used, e := s.userQuotaUsage(owner.User.ID); e != nil || used != uint64(limit) {
		t.Fatal("settled aggregate", used, e)
	}
	s.parallelQuota.mu.Lock()
	reserved := s.parallelQuota.userReserved[userQuotaDomain(owner.User.ID)]
	s.parallelQuota.mu.Unlock()
	if reserved != 0 {
		t.Fatal("reservation leaked", reserved)
	}
}

func TestUserQuotaDomainCannotBeCreatedAsBucket(t *testing.T) {
	s := testServer(t)
	user := prefixTestUser(t, s, "domain-owner", -1)
	m := prefixCreateRequest("admin-attempt")
	id := userQuotaDomain(user.User.ID)
	copy(m.Body[2:18], id[:])
	_, status := s.dispatchAs(m, nil, userPrincipal(t, s))
	if status != 409 {
		t.Fatal("quota namespace not reserved", status)
	}
	if _, err := s.Bucket(volume.ID(id)); !errors.Is(err, ErrBucketNotFound) {
		t.Fatal("catalog changed", err)
	}
}

func TestUserQuotaReplicationChargesLogicalBytesOnce(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	for _, n := range []*daemonTestNode{a, b} {
		addReplicaDataVolume(t, n.node, "user-quota-replicated", "hdd", 16<<20)
	}
	reviewWaitDest(t, a.node, 2)
	policy := storagePolicy(DefaultBucketPolicy())
	policy.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
	var revision uint64
	for _, g := range a.node.placementGroups.Load().object.Groups {
		if g.ID == defaultPlacementGroup.String() {
			revision = g.Revision
		}
	}
	centralPGRequest(t, a.node, defaultPlacementGroup, revision, PlacementMask{NodeSelection: "all", Storage: &policy})
	p := prefixTestUser(t, a.node, "replicated-budget", 10)
	bucket := prefixCreate(t, a.node, p, "replicated-budget-data")
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	c, err := client.Dial(ctx, a.node.cfg.Node.Advertise, p.User.Name, "prefix-password", client.ID(bucket.ID()), "quota-test")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i, data := range []string{"123456", "7890"} {
		err = retryQuotaCall(func() error {
			_, e := c.Put(ctx, client.ObjectID{byte(i + 1)}, []byte(data), client.PutOptions{Accepted: true})
			return e
		})
		if err != nil {
			t.Fatal("replicated write", i, err)
		}
	}
	_, err = c.Put(ctx, client.ObjectID{3}, []byte("x"), client.PutOptions{Accepted: true})
	var full *client.StatusError
	if !errors.As(err, &full) || full.Status != 507 {
		t.Fatal("replicated aggregate overflow", err)
	}
	var total uint64
	for _, n := range []*daemonTestNode{a, b} {
		n.node.opMu.Lock()
		used, e := n.node.userQuotaUsage(p.User.ID)
		n.node.opMu.Unlock()
		if e != nil {
			t.Fatal(e)
		}
		total += used
	}
	if total != 10 {
		t.Fatal("replica count changed logical charge", total)
	}
	patch, _ := a.node.routingPatch(bucket.ID(), volume.ObjectID{1})
	if len(patch.Entries[0].Locations) != 2 {
		t.Fatal("test did not create actual replicas", patch)
	}
}

func TestUserQuotaAccountDeletionCannotOrphanLivePrefix(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(map[bool]string{false: "exclusive", true: "shared"}[shared], func(t *testing.T) {
			s := testServer(t)
			addTestVolume(t, s, "delete-budget", "hdd", 16<<20)
			p := prefixTestUser(t, s, "departing-budget", 10)
			bucket := prefixCreate(t, s, p, "departing-budget-data")
			if shared {
				other := prefixTestUser(t, s, "remaining-budget", 0)
				grantUserDeleteBucket(t, s, bucket, client.ID(newVolumeID(other.User.ID)), BucketRead)
			}
			no, yes := false, true
			if _, status := s.dispatchAs(userDeleteRequest(client.ID(newVolumeID(p.User.ID)), &no), nil, userPrincipal(t, s)); status != 409 {
				t.Fatal("live namespace outlived owner", status)
			}
			_, status := s.dispatchAs(userDeleteRequest(client.ID(newVolumeID(p.User.ID)), &yes), nil, userPrincipal(t, s))
			if shared {
				if status != 409 || bucket.Describe().State != BucketActive {
					t.Fatal("shared data was deleted", status)
				}
				return
			}
			if status != 200 {
				t.Fatal("exclusive cleanup blocked", status)
			}
			if _, e := s.findAccountID(p.User.ID); e == nil {
				t.Fatal("account remains")
			}
			if bucket.Describe().State != BucketDeleting {
				t.Fatal("deletion intent missing")
			}
			if len(s.ensureQuotaPolicies().prefixBuckets[p.User.ID]) != 0 {
				t.Fatal("inaccessible deleting namespace retained user quota")
			}
		})
	}
}

func TestUserQuotaActivationRejectsLegacyMemberEvenWhenUnlimited(t *testing.T) {
	first, _ := startAutomaticDaemonPair(t, false)
	p := prefixTestUser(t, first.node, "mixed-budget", -1)
	// Freeze authenticated observations in an isolated receiver facade, avoiding
	// heartbeat races while exercising the real prefix-create authorization.
	probe := &Server{ctx: context.Background(), controller: first.node.controller, running: first.node.running}
	probe.currentSystem.Store(first.node.currentSystem.Load())
	probe.accounts.Store(first.node.accounts.Load())
	current := probe.protocolVersion()
	var remote client.ID
	for _, m := range probe.currentSystem.Load().manifest.Membership.Members {
		if m.ID.String() != probe.running.Node.ID {
			remote = m.ID
		}
	}
	if remote == (client.ID{}) {
		t.Fatal("two members required")
	}
	old := current
	old.Operations = make(map[string]operationSemantics, len(current.Operations))
	for k, v := range current.Operations {
		old.Operations[k] = v
	}
	old.Operations[fmt.Sprintf("%04x", client.UserQuotaSet)] = operationSemantics{Emit: 1, Min: 1, Max: 1}
	probe.versions.peers = map[string]protocolProfile{remote.String(): old}
	if err := probe.requireQuotaRevision(context.Background(), 2); statusOf(err) != 426 {
		t.Fatal("old member accepted group assignment", err)
	}
	if err := probe.requireUserQuotaActivation(context.Background()); err != nil {
		t.Fatal("legacy quota activation", err)
	}
	delete(old.Operations, fmt.Sprintf("%04x", client.UserQuotaSet))
	probe.versions.peers = map[string]protocolProfile{remote.String(): old}
	before := probe.currentSystem.Load()
	_, err := probe.requireBucketAdminOperation(prefixCreateRequest("mixed-budget-child"), p)
	if statusOf(err) != 426 {
		t.Fatal("unlimited ownership admitted to old member", err)
	}
	if err = probe.requireUserQuotaCompatibility(context.Background()); statusOf(err) != 426 {
		t.Fatal("later ALL dropped owner semantics", err)
	}
	if probe.currentSystem.Load() != before {
		t.Fatal("failed gate mutated system view")
	}
	probe.versions.peers[remote.String()] = current
	if _, err = probe.requireBucketAdminOperation(prefixCreateRequest("mixed-budget-child"), p); err != nil {
		t.Fatal("all-compatible gate denied", err)
	}
}

func TestUserQuotaColdUnlimitedWriteKeepsParallelAdmissionWithoutCensus(t *testing.T) {
	var owner principal
	build := func() (*Server, *Bucket, *Bucket, *volume.Volume, *volume.Volume, principal) {
		s, a, b, va, vb := parallelAdmissionFixture(t, false, "logical", 0, true)
		owner = prefixTestUser(t, s, "cold-unlimited", -1)
		s.opMu.Lock()
		da, db := a.Describe(), b.Describe()
		da.PrefixOwnerID, db.PrefixOwnerID = owner.User.ID, owner.User.ID
		err := s.buckets.saveBatch([]BucketDescription{da, db})
		s.publishQuotaPoliciesLocked()
		for _, bucket := range []*Bucket{a, b} {
			bucket.usage.mu.Lock()
			bucket.usage.valid = false
			bucket.usage.mu.Unlock()
		}
		s.opMu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		return s, a, b, va, vb, quotaPrincipal(t, s)
	}
	s, a, b, va, vb, p, firstID, otherID := parallelIndependentFixture(t, build, quotaSpreadID(2), quotaSpreadID(130))
	otherPayload := bytes.Repeat([]byte{2}, 2*volume.PageSize)
	beforeA, beforeB := va.IOStats(), vb.IOStats()
	gate := &parallelPayloadGate{Reader: bytes.NewReader([]byte("unlimited")), entered: make(chan struct{}), release: make(chan struct{})}
	var release sync.Once
	defer release.Do(func() { close(gate.release) })
	first := make(chan error, 1)
	go func() {
		_, e := a.mutateUnmetered(context.Background(), p, firstID, 0x0102, 0, 9, gate, nil, quotaStripeOptions(a.ID(), firstID))
		first <- e
	}()
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("cold unlimited write blocked")
	}
	second := make(chan error, 1)
	go func() {
		_, e := b.Put(context.Background(), p, otherID, otherPayload, quotaStripeOptions(b.ID(), otherID))
		second <- e
	}()
	awaitParallel(t, second)
	release.Do(func() { close(gate.release) })
	awaitParallel(t, first)
	for _, bucket := range []*Bucket{a, b} {
		bucket.usage.mu.Lock()
		valid := bucket.usage.valid
		bucket.usage.mu.Unlock()
		if valid {
			t.Fatal("unknown scalar fabricated")
		}
	}
	if afterA, afterB := va.IOStats(), vb.IOStats(); afterA.SyncOps != beforeA.SyncOps || afterB.SyncOps != beforeB.SyncOps {
		t.Fatal("Accepted write introduced Sync")
	}
	if _, e := s.userQuotaUsage(owner.User.ID); statusOf(e) != 503 {
		t.Fatal("unknown unlimited usage reported as known", e)
	}
}

func TestUserQuotaUnlimitedDaemonRestartThenAcceptedWrite(t *testing.T) {
	n := startDaemonTestNode(t, filepath.Join(t.TempDir(), "unlimited.yaml"), nil, false)
	addReplicaDataVolume(t, n.node, "unlimited-restart", "hdd", 16<<20)
	actor := prefixTestUser(t, n.node, "restart-unlimited", -1)
	bucket := prefixCreate(t, n.node, actor, "restart-unlimited-data")
	id := bucket.ID()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := client.Dial(ctx, n.node.cfg.Node.Advertise, actor.User.Name, "prefix-password", client.ID(id), "quota-test")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Put(ctx, client.ObjectID{1}, []byte("before restart"), client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if err = c.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	c.Close()
	n = restartDaemonTestNode(t, n)
	bucket, err = n.node.Bucket(id)
	if err != nil {
		t.Fatal(err)
	}
	bucket.usage.mu.Lock()
	valid := bucket.usage.valid
	bucket.usage.mu.Unlock()
	if valid {
		t.Fatal("unlimited restart unexpectedly reconstructed unused logical totals")
	}
	c, err = client.Dial(ctx, n.node.cfg.Node.Advertise, actor.User.Name, "prefix-password", client.ID(id), "quota-test")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	before := usageTestIO(n.node)
	if _, err = c.Put(ctx, client.ObjectID{2}, []byte("after restart"), client.PutOptions{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	after := usageTestIO(n.node)
	if after.SyncOps != before.SyncOps {
		t.Fatal("Accepted restart write introduced Sync", before.SyncOps, after.SyncOps)
	}
	bucket.usage.mu.Lock()
	valid = bucket.usage.valid
	bucket.usage.mu.Unlock()
	if valid {
		t.Fatal("ordinary write rebuilt unknown scalar")
	}
	got, _, err := c.Get(ctx, client.ObjectID{1})
	if err != nil || string(got) != "before restart" {
		t.Fatal(string(got), err)
	}
}

func TestUserQuotaPhysicalOnlyTicketCannotBypassFiniteBudget(t *testing.T) {
	s := testServer(t)
	p := prefixTestUser(t, s, "finite-ticket", 1)
	b := prefixCreate(t, s, p, "finite-ticket-data")
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID(legacyReferenceRootID())}
	_, err := s.reserveMutationQuota(b, b.Describe(), volume.ID{1}, key, 0x0102, 0, 100, volume.Info{}, false, parallelOpts(), mutationPhysicalOnlyQuota)
	var retry *exclusiveMutationRetry
	if !errors.As(err, &retry) {
		t.Fatal("finite owner bypassed logical budget", err)
	}
	if len(s.parallelQuota.slots) != 0 || len(s.parallelQuota.userReserved) != 0 {
		t.Fatal("rejected bypass reserved credits")
	}
}

func TestUserQuotaBusyBootstrapDoesNotHoldGlobalReservations(t *testing.T) {
	s, a, _, _, _ := parallelAdmissionFixture(t, false, "logical", 1<<20)
	// A bootstrap can hold a member usage lock across an unreachable COW owner.
	// The account observation must fail without retaining the global q mutex.
	a.usage.mu.Lock()
	defer a.usage.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		q := &s.parallelQuota
		q.mu.Lock()
		_, e := s.parallelUserQuotaUsedLocked([]*Bucket{a})
		q.mu.Unlock()
		done <- e
	}()
	select {
	case e := <-done:
		var retry *exclusiveMutationRetry
		if !errors.As(e, &retry) {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("cold account held global reservation mutex")
	}
	qDone := make(chan struct{})
	go func() { s.parallelQuota.mu.Lock(); s.parallelQuota.mu.Unlock(); close(qDone) }()
	select {
	case <-qDone:
	case <-time.After(time.Second):
		t.Fatal("unrelated reservation blocked")
	}
}

func TestUserQuotaUnknownUsageRejectsPublisherBeforeBytes(t *testing.T) {
	for _, limit := range []int64{10, -1} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			s := startDaemonTestNode(t, t.TempDir()+"/quota.yaml", nil, false).node
			addTestVolume(t, s, "bootstrap-publisher", "hdd", 16<<20)
			actor := prefixTestUser(t, s, "bootstrap-publisher", limit)
			b := prefixCreate(t, s, actor, "bootstrap-publisher-data")
			if _, err := b.Put(context.Background(), actor, volume.ObjectID{1}, []byte("x"), parallelOpts()); err != nil {
				t.Fatal(err)
			}
			b.usage.mu.Lock()
			b.usage.activeAdmissions++
			b.usage.valid = false
			b.usage.mu.Unlock()
			opt := parallelOpts()
			_, err := b.Put(context.Background(), actor, volume.ObjectID{2}, []byte("y"), opt)
			if limit >= 0 {
				if statusOf(err) != 503 {
					t.Fatal("finite quota admitted unknown usage", err)
				}
				if _, _, e := b.Get(context.Background(), actor, volume.ObjectID{2}); !errors.Is(e, volume.ErrNotFound) {
					t.Fatal("rejected publisher wrote bytes", e)
				}
			} else if err != nil {
				t.Fatal("unlimited publisher stalled", err)
			}
			b.usage.mu.Lock()
			b.usage.activeAdmissions--
			active := b.usage.activeAdmissions
			b.usage.mu.Unlock()
			if active != 0 {
				t.Fatal("leaked admission", active)
			}
			if _, err = b.logicalUsage(); err != nil {
				t.Fatal(err)
			}
			if limit >= 0 {
				if _, err = b.Put(context.Background(), actor, volume.ObjectID{2}, []byte("y"), opt); err != nil {
					t.Fatal(err)
				}
			}
			b.usage.mu.Lock()
			active = b.usage.activeAdmissions
			used := b.usage.bytes
			b.usage.mu.Unlock()
			if active != 0 || used != 2 {
				t.Fatal("post-ACK accounting", active, used)
			}
		})
	}
}

func TestUserQuotaOwnerRemovalResumesCOWDeletionAfterRestart(t *testing.T) {
	f := newBackupDeletionFixture(t)
	actor := prefixTestUser(t, f.s, "removed-cow-owner", 1<<20)
	middle := f.buckets["backup-2.12"]
	d := middle.Describe()
	d.PrefixOwnerID = actor.User.ID
	d.Grants = []BucketGrant{{UserID: actor.User.ID, Permissions: BucketAllPermissions}}
	if _, err := f.s.buckets.Save(d, d.Revision); err != nil {
		t.Fatal(err)
	}
	if _, err := middle.logicalUsage(); err != nil {
		t.Fatal(err)
	}
	f.sync()
	yes := true
	if _, status := f.s.dispatchAs(userDeleteRequest(client.ID(newVolumeID(actor.User.ID)), &yes), nil, userPrincipal(t, f.s)); status != 200 {
		t.Fatal("delete owner", status)
	}
	if _, err := f.s.findAccountID(actor.User.ID); err == nil {
		t.Fatal("owner account remains")
	}
	delete(f.images, "backup-2.12")
	id := middle.ID()
	deadline := time.Now().Add(10 * time.Second)
	for {
		partial := f.interruptClonePage(id)
		if partial {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no partial deletion observed")
		}
		time.Sleep(time.Millisecond)
	}
	f.restart(id)
	if _, err := f.s.findAccountID(actor.User.ID); err == nil {
		t.Fatal("owner resurrected")
	}
	if len(f.s.ensureQuotaPolicies().prefixBuckets[actor.User.ID]) != 0 {
		t.Fatal("deleted account retained active quota members")
	}
	f.check("owner removed during COW deletion restart")
	f.put("data2", "after-owner-removal", []byte("survivor remains writable"))
	f.check("COW survivor write without removed owner")
	// Account deletion already submitted this intent. Reissuing BucketDelete
	// races the resumed purge and cannot prove that recovery finished it.
	f.s.bucketMu.RLock()
	resumed := f.s.bucketsByID[id]
	f.s.bucketMu.RUnlock()
	deadline = time.Now().Add(30 * time.Second)
	for !resumed.Describe().DeletionComplete {
		if time.Now().After(deadline) {
			t.Fatal("owner deletion did not resume")
		}
		f.check("while owner deletion resumes")
		time.Sleep(20 * time.Millisecond)
	}
	f.checkDeletedBackup()
	f.sync()
	f.restart()
	f.check("owner removal COW deletion completed")
}

func TestUserQuotaUnrelatedMetadataPreservesColdAllocationWithoutCheckpoint(t *testing.T) {
	n := startDaemonTestNode(t, filepath.Join(t.TempDir(), "cold-metadata.yaml"), nil, false)
	s := n.node
	addReplicaDataVolume(t, s, "cold-metadata", "hdd", 16<<20)
	actor := prefixTestUser(t, s, "cold-metadata", 100)
	owned := prefixCreate(t, s, actor, "cold-metadata-data")
	unowned, _ := createProtocolBucket(t, s, "unrelated-admin-bucket")
	if _, err := owned.Put(context.Background(), actor, volume.ObjectID{1}, []byte("charged"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	view := s.currentSystem.Load()
	domain := userQuotaDomain(actor.User.ID)
	original := findQuota(view, domain)
	if original == nil {
		t.Fatal("missing committed account allocation")
	}
	descriptions := append([]BucketDescription(nil), view.descriptions...)
	for i := range descriptions {
		if descriptions[i].ID == unowned.ID().String() {
			descriptions[i].Name = "unrelated-renamed"
		}
	}
	accountImage := s.accounts.Load().image
	bundle, err := s.exportSystemBundle(view.root)
	if err != nil {
		t.Fatal(err)
	}
	owned.usage.mu.Lock()
	owned.usage.valid = false
	owned.usage.mu.Unlock()
	before := usageTestIO(s)
	if s.userQuotaImageNeedsCheckpoint(view, accountImage, descriptions) {
		t.Fatal("cold RAM scalar expanded unrelated metadata into a checkpoint")
	}
	claim := controlClaim{Required: membershipIDs(view.manifest.Membership)}
	got, err := s.controller.plannedQuotaAllocations(context.Background(), claim, bundle)
	if err != nil {
		t.Fatal("unchanged cold allocation requested checkpoint RPC", err)
	}
	var preserved *quotaAllocation
	for i := range got {
		if got[i].Bucket == domain {
			preserved = &got[i]
		}
	}
	if !reflect.DeepEqual(preserved, original) {
		t.Fatalf("changed cold-domain credits/epoch/watermarks: got%+v want%+v", preserved, original)
	}
	if after := usageTestIO(s); after != before {
		t.Fatal("unrelated metadata read storage", before, after)
	}
	t.Run("busy-scalar", func(t *testing.T) {
		owned.usage.mu.Lock()
		defer owned.usage.mu.Unlock()
		if s.userQuotaImageNeedsCheckpoint(view, accountImage, descriptions) {
			t.Fatal("busy RAM scalar expanded unrelated metadata into a checkpoint")
		}
		same, err := s.controller.plannedQuotaAllocations(context.Background(), claim, bundle)
		if err != nil || !reflect.DeepEqual(same, got) {
			t.Fatal("busy scalar changed stable allocation", same, err)
		}
	})
	if _, err = s.userQuotaUsage(actor.User.ID); statusOf(err) != 503 {
		t.Fatal("unknown scalar fabricated from unused credits", err)
	}
	// Required transitions remain guarded even when the scalar is unavailable.
	for _, kind := range []string{"limit", "new-domain", "member", "parent-edge"} {
		t.Run(kind, func(t *testing.T) {
			accounts := cloneAccountsImage(accountImage)
			next := append([]BucketDescription(nil), descriptions...)
			switch kind {
			case "limit":
				for i := range accounts.Users {
					if accounts.Users[i].ID == actor.User.ID {
						accounts.Users[i].PrefixQuota++
					}
				}
			case "new-domain":
				accounts.Users = append(accounts.Users, account{ID: client.NewRequestID().String(), Name: "new-budget", Role: "USER", PrefixQuota: 1})
			case "member":
				next = append(next, BucketDescription{ID: client.NewRequestID().String(), PrefixOwnerID: actor.User.ID, State: BucketActive, Policy: DefaultBucketPolicy()})
			case "parent-edge":
				for i := range next {
					if next[i].ID == owned.ID().String() {
						next[i].ClonePeers = []BucketClonePeer{{Bucket: unowned.ID().String(), Link: client.NewRequestID().String(), Direction: "parent"}}
					}
				}
			}
			if !s.userQuotaImageNeedsCheckpoint(view, accounts, next) {
				t.Fatal("changed quota authority skipped checkpoint")
			}
		})
	}
}

func TestUserQuotaMemberComparisonFollowsReadAncestors(t *testing.T) {
	owner := client.NewRequestID().String()
	root, parent, child, extra := volume.ID{1}, volume.ID{2}, volume.ID{3}, volume.ID{4}
	gp, pc, ce := client.NewRequestID().String(), client.NewRequestID().String(), client.NewRequestID().String()
	base := []BucketDescription{
		{ID: root.String(), State: BucketActive, Policy: DefaultBucketPolicy(), ClonePeers: []BucketClonePeer{{Bucket: parent.String(), Link: gp, Direction: "child"}}},
		{ID: parent.String(), State: BucketActive, Policy: DefaultBucketPolicy(), ClonePeers: []BucketClonePeer{{Bucket: root.String(), Link: gp, Direction: "parent"}, {Bucket: child.String(), Link: pc, Direction: "child"}}},
		{ID: child.String(), PrefixOwnerID: owner, State: BucketActive, Policy: DefaultBucketPolicy(), ClonePeers: []BucketClonePeer{{Bucket: parent.String(), Link: pc, Direction: "parent"}}},
		{ID: extra.String(), State: BucketActive, Policy: DefaultBucketPolicy()},
	}
	clone := func() []BucketDescription {
		out := make([]BucketDescription, len(base))
		for i, d := range base {
			out[i] = cloneBucketDescription(d)
		}
		return out
	}
	if !userDomainMembersEqual(base, clone(), owner) {
		t.Fatal("identical graph changed account view")
	}
	ancestor := clone()
	token := client.NewRequestID().String()
	ancestor[0].ClonePeers[0].Link = token
	ancestor[1].ClonePeers[0].Link = token
	if userDomainMembersEqual(base, ancestor, owner) {
		t.Fatal("upstream parent sharing token ignored")
	}
	// The owned member's direct edge is byte-identical here: only its ancestor
	// changed. Conversely a new descendant receives preimages but is not read.
	descendant := clone()
	descendant[2].ClonePeers = append(descendant[2].ClonePeers, BucketClonePeer{Bucket: extra.String(), Link: ce, Direction: "child"})
	descendant[3].ClonePeers = []BucketClonePeer{{Bucket: child.String(), Link: ce, Direction: "parent"}}
	if !userDomainMembersEqual(base, descendant, owner) {
		t.Fatal("child-only topology edit forced logical quota census")
	}
	malformed := clone()
	malformed[1].ClonePeers[0].Link = client.NewRequestID().String()
	if userDomainMembersEqual(base, malformed, owner) {
		t.Fatal("unproved malformed graph accepted")
	}
}

func TestUnrelatedControlRoundAllowsQuotaWrites(t *testing.T) {
	n := startDaemonTestNode(t, filepath.Join(t.TempDir(), "writer.yaml"), nil, false)
	s := n.node
	addReplicaDataVolume(t, s, "writer", "hdd", 16<<20)
	actor := prefixTestUser(t, s, "writer", 100)
	owned := prefixCreate(t, s, actor, "writer-data")
	createProtocolBucket(t, s, "unrelated-source")
	ctx := context.Background()
	stop := errors.New("end test round")
	c := s.controller
	c.mu.Lock()
	defer c.mu.Unlock()
	_, _, err := c.change(ctx, nil, func() (*adminDraft, error) {
		if _, err := owned.Put(ctx, actor, volume.ObjectID{1}, []byte("charged"), parallelOpts()); err != nil {
			return nil, err
		}
		return nil, stop
	})
	if !errors.Is(err, stop) {
		t.Fatalf("write during unrelated round: %v", err)
	}
}
