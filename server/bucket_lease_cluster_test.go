// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func leaseAdminMessage(t *testing.T, s *Server, opcode uint16, body []byte, username, password string) (int, client.Message) {
	t.Helper()
	m := client.Message{Kind: client.Request, Opcode: opcode, ID: client.NewRequestID(), Body: body}
	return bucketHTTPReply(t, s, m, username, password)
}

func leaseAdminStatus(t *testing.T, s *Server, id volume.ID, username, password string) bucketLeaseAdminStatus {
	t.Helper()
	e := client.Encoder{}
	e.ID(client.ID(id))
	status, reply := leaseAdminMessage(t, s, client.BucketLeaseStatus, e.B, username, password)
	if status != 200 {
		t.Fatalf("lease status: %d %v", status, reply)
	}
	d := client.Decoder{B: bucketReplyResult(t, reply, 200)}
	var result bucketLeaseAdminStatus
	if err := json.Unmarshal([]byte(d.Text()), &result); err != nil {
		t.Fatal(err)
	}
	if err := d.Done(); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestAdminLeaseStatus(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	b, _ := createProtocolBucket(t, source.node, "lease-status")
	admin := source.node.cfg.Auth.BootstrapAdmin
	if got := leaseAdminStatus(t, source.node, b.ID(), admin.Username, admin.Password); got.Active {
		t.Fatal("inactive bucket reported an active lease")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c, err := client.Dial(ctx, source.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(b.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.BeginObjectLease(ctx, false); err != nil {
		t.Fatal(err)
	}
	for _, node := range []*Server{source.node, target.node} {
		got := leaseAdminStatus(t, node, b.ID(), admin.Username, admin.Password)
		local, err := node.Bucket(b.ID())
		if err != nil {
			t.Fatal(err)
		}
		l := node.leaseRecord(local)
		if got.Bucket != b.ID().String() || !got.Active || got.Epoch != l.Epoch || got.Sequence != l.Sequence || got.Owner != l.Owner.String() || got.Username != admin.Username || !got.Resumable {
			t.Fatalf("incomplete lease status: %+v", got)
		}
		e := client.Encoder{}
		e.ID(client.ID(b.ID()))
		_, reply := leaseAdminMessage(t, node, client.BucketLeaseStatus, e.B, admin.Username, admin.Password)
		if bytes.Contains(reply.Body, []byte(l.Token.String())) {
			t.Fatal("private lease token disclosed")
		}
	}
	create, _ := createUserMessage("lease-viewer", "private-password")
	if _, status := source.node.dispatchAs(create, nil, userPrincipal(t, source.node)); status != 201 {
		t.Fatal("create non-admin", status)
	}
	e := client.Encoder{}
	e.ID(client.ID(b.ID()))
	request := client.Message{Kind: client.Request, Opcode: client.BucketLeaseStatus, ID: client.NewRequestID(), Body: e.B}
	if status, _ := bucketHTTPReply(t, source.node, request, "lease-viewer", "private-password"); status != 403 {
		t.Fatal("non-admin read lease status", status)
	}
}

func TestAdminLeaseRevoke(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	b, _ := createProtocolBucket(t, source.node, "lease-revoke")
	admin := source.node.cfg.Auth.BootstrapAdmin
	ids, _, err := source.node.leaseMembers()
	if err != nil || len(ids) != 2 {
		t.Fatal("test requires two members", ids, err)
	}
	owner, other := source.node, target.node
	if ids[0] == source.node.control.ledger.node {
		owner, other = target.node, source.node
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := client.Dial(ctx, owner.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(b.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.BeginObjectLease(ctx, false); err != nil {
		t.Fatal(err)
	}
	st := leaseAdminStatus(t, owner, b.ID(), admin.Username, admin.Password)
	request := func(seq uint64) []byte {
		e := client.Encoder{}
		e.ID(client.ID(b.ID()))
		e.U64(st.Epoch)
		e.U64(seq)
		return e.B
	}
	create, _ := createUserMessage("lease-revoke-viewer", "private-password")
	if _, status := source.node.dispatchAs(create, nil, userPrincipal(t, source.node)); status != 201 {
		t.Fatal("create non-admin", status)
	}
	if status, _ := leaseAdminMessage(t, owner, client.BucketLeaseRevoke, request(st.Sequence), "lease-revoke-viewer", "private-password"); status != 403 {
		t.Fatal("non-admin revoked lease", status)
	}
	if status, _ := leaseAdminMessage(t, owner, client.BucketLeaseRevoke, request(st.Sequence+1), admin.Username, admin.Password); status != 409 {
		t.Fatal("wrong sequence revoked lease", status)
	}
	if status, _ := leaseAdminMessage(t, other, client.BucketLeaseRevoke, request(st.Sequence), admin.Username, admin.Password); status != 409 {
		t.Fatal("non-owner node revoked lease", status)
	}
	for i := 0; i < 2; i++ {
		if status, reply := leaseAdminMessage(t, owner, client.BucketLeaseRevoke, request(st.Sequence), admin.Username, admin.Password); status != 200 {
			t.Fatalf("revocation/retry %d: %d %v", i, status, reply)
		}
	}
	for _, node := range []*Server{source.node, target.node} {
		local, err := node.Bucket(b.ID())
		if err != nil {
			t.Fatal(err)
		}
		if local.underMaintenance() || leaseAdminStatus(t, node, b.ID(), admin.Username, admin.Password).Active {
			t.Fatal("lease remains active after acknowledged revocation")
		}
		if err := node.loadBucketLeases(); err != nil || local.underMaintenance() {
			t.Fatal("restart loading resurrected the revoked lease", err)
		}
	}
	short, stop := context.WithTimeout(ctx, time.Second)
	_, err = c.Put(short, client.ObjectID{1}, []byte("old owner"), client.PutOptions{})
	stop()
	if err == nil {
		t.Fatal("revoked owner wrote after release")
	}
	c.Close()
	fresh, err := client.Dial(ctx, owner.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(b.ID()), "fs")
	if err != nil {
		t.Fatal("new owner cannot connect", err)
	}
	defer fresh.Close()
	if err := fresh.BeginObjectLease(ctx, false); err != nil {
		t.Fatal("new owner cannot acquire", err)
	}
	if status, _ := leaseAdminMessage(t, owner, client.BucketLeaseRevoke, request(st.Sequence), admin.Username, admin.Password); status != 409 {
		t.Fatal("old revocation cleared replacement lease", status)
	}
}

func TestClusterBlockMaintenanceRoutesAndFences(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "blocks", "hdd", 16<<20)
	addTestVolume(t, target.node, "blocks", "hdd", 16<<20)
	bucket, _ := createProtocolBucket(t, source.node, "cluster-blocks")
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	admin := source.node.cfg.Auth.BootstrapAdmin
	dial := func(url string) *client.Client {
		t.Helper()
		c, e := client.Dial(ctx, url, admin.Username, admin.Password, client.ID(bucket.ID()), "fs")
		if e != nil {
			t.Fatal(e)
		}
		return c
	}
	c := dial(source.node.cfg.Node.Advertise)
	for _, id := range []client.ObjectID{{1}, {0x81}} {
		if _, e := c.Put(ctx, id, []byte("old"), client.PutOptions{}); e != nil {
			t.Fatal(e)
		}
	}
	c.Close()
	before, _ := source.node.routingPatch(bucket.ID(), volume.ObjectID{0x81})
	_, moving, e := client.SplitRange(before.Entries[0])
	if e != nil {
		t.Fatal(e)
	}
	var targetVolume volume.ID
	for _, v := range target.node.volumes {
		if !v.config.System {
			targetVolume = v.store.Identity().VolumeID
		}
	}
	plan, e := planRangeMove(before, moving, target.node.control.ledger.node, targetVolume, uint8(volume.HDD), volume.Raw, 1<<20)
	if e != nil {
		t.Fatal(e)
	}
	if e = source.node.scopes.move(ctx, plan); e != nil {
		t.Fatal(e)
	}
	waitSockets := func() {
		t.Helper()
		for _, s := range []*Server{source.node, target.node} {
			deadline := time.Now().Add(5 * time.Second)
			for {
				n := 0
				s.wsMu.Lock()
				for ws := range s.sockets {
					if ws.authorization != nil && ws.authorization.bucket != nil {
						n++
					}
				}
				s.wsMu.Unlock()
				if n == 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("bucket sockets retained")
				}
				time.Sleep(time.Millisecond)
			}
		}
	}
	waitSockets()
	c = dial(target.node.cfg.Node.Advertise)
	defer c.Close()
	if e = c.BeginBlockMaintenance(ctx, false); e != nil {
		t.Fatal("cluster begin", e)
	}
	for _, s := range []*Server{source.node, target.node} {
		short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
		other, e := client.Dial(short, s.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(bucket.ID()), "fs")
		stop()
		if e == nil {
			other.Close()
			t.Fatal("another client entered cluster lease")
		}
	}
	payload := bytes.Repeat([]byte{0x5a}, 512)
	for _, id := range []client.ObjectID{{1}, {0x81}} {
		if _, e = c.PutRange(ctx, id, 512, payload, client.PutOptions{Accepted: true, RequestID: client.NewRequestID()}); e != nil {
			t.Fatal("ranged write", id, e)
		}
		got, _, e := c.GetRange(ctx, id, 512, 512)
		if e != nil || !bytes.Equal(got, payload) {
			t.Fatal("ranged read", id, e)
		}
	}
	if e = c.Sync(ctx); e != nil {
		t.Fatal("multi-owner flush", e)
	}
	page, _, e := c.ScanObjects(ctx, nil, 100)
	if e != nil || len(page) != 2 {
		t.Fatal("cluster inventory", len(page), e)
	}
	c.Close()
	waitSockets()
	c = dial(source.node.cfg.Node.Advertise)
	defer c.Close()
	if e = c.BeginBlockMaintenance(ctx, true); e != nil {
		t.Fatal("readonly begin", e)
	}
	if _, e = c.PutRange(ctx, client.ObjectID{0x81}, 0, payload, client.PutOptions{RequestID: client.NewRequestID()}); e == nil {
		t.Fatal("readonly remote write succeeded")
	}
	c.Close()
	waitSockets()
	for _, s := range []*Server{source.node, target.node} {
		b, _ := s.Bucket(bucket.ID())
		if b.underMaintenance() {
			t.Fatal("lease retained after close")
		}
		record := s.leaseRecord(b)
		if record == nil || !record.Released {
			t.Fatal("durable release missing")
		}
		if e = s.loadBucketLeases(); e != nil {
			t.Fatal(e)
		}
		if b.underMaintenance() {
			t.Fatal("restart loading resurrected released lease")
		}
	}
	clone, _ := createProtocolBucket(t, source.node, "cluster-copy")
	account, err := target.node.findAccount(admin.Username)
	if err != nil {
		t.Fatal(err)
	}
	actor := principal{User: account}
	enc := client.Encoder{}
	enc.ID(client.ID(bucket.ID()))
	enc.ID(client.ID(clone.ID()))
	copyMessage := client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: enc.B}
	if _, e := target.node.executeBucketCopy(ctx, copyMessage, actor); e != nil {
		t.Fatalf("cluster clone status %d: %v", statusOf(e), e)
	}
	cloneClient, e := client.Dial(ctx, source.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(clone.ID()), "fs")
	if e != nil {
		t.Fatal(e)
	}
	got, _, e := cloneClient.GetRange(ctx, client.ObjectID{0x81}, 512, 512)
	if e != nil || !bytes.Equal(got, payload) {
		t.Fatal("cloned remote bytes", e)
	}
	cloneClient.Close()
	waitSockets()
	enc = client.Encoder{}
	enc.ID(client.ID(clone.ID()))
	clearMessage := client.Message{Kind: client.Request, Opcode: client.BucketClear, ID: client.NewRequestID(), Body: enc.B}
	if _, e := target.node.executeBucketCopy(ctx, clearMessage, actor); e != nil {
		t.Fatal("cluster clear", e)
	}
	cloneClient, e = client.Dial(ctx, source.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(clone.ID()), "fs")
	if e != nil {
		t.Fatal(e)
	}
	if _, e = cloneClient.Put(ctx, client.ObjectID{7}, []byte("later"), client.PutOptions{RequestID: client.NewRequestID()}); e != nil {
		t.Fatal(e)
	}
	cloneClient.Close()
	waitSockets()
	if _, e := source.node.executeBucketCopy(ctx, clearMessage, userPrincipal(t, source.node)); e != nil {
		t.Fatal("clear replay from other node", e)
	}
	cloneClient, e = client.Dial(ctx, source.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(clone.ID()), "fs")
	if e != nil {
		t.Fatal(e)
	}
	defer cloneClient.Close()
	if got, _, e := cloneClient.Get(ctx, client.ObjectID{7}); e != nil || string(got) != "later" {
		t.Fatal("replayed clear removed later writes", e)
	}

}

func TestClusterMaintenanceRetainsFenceAndResumesOwner(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	addTestVolume(t, source.node, "lease-data", "hdd", 8<<20)
	addTestVolume(t, target.node, "lease-data", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, source.node, "lease-recovery")
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	a := source.node.cfg.Auth.BootstrapAdmin
	c, e := client.Dial(ctx, source.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(b.ID()), "fs")
	if e != nil {
		t.Fatal(e)
	}
	if _, e = c.Put(ctx, client.ObjectID{0x81}, []byte("persistent"), client.PutOptions{RequestID: client.NewRequestID()}); e != nil {
		t.Fatal(e)
	}
	c.Close()
	before, _ := source.node.routingPatch(b.ID(), volume.ObjectID{0x81})
	_, moving, e := client.SplitRange(before.Entries[0])
	if e != nil {
		t.Fatal(e)
	}
	var volumeID volume.ID
	for _, v := range target.node.volumes {
		if !v.config.System {
			volumeID = v.store.Identity().VolumeID
		}
	}
	plan, e := planRangeMove(before, moving, target.node.control.ledger.node, volumeID, uint8(volume.HDD), volume.Raw, 1<<20)
	if e != nil {
		t.Fatal(e)
	}
	if e = source.node.scopes.move(ctx, plan); e != nil {
		t.Fatal(e)
	}
	c, e = client.Dial(ctx, source.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(b.ID()), "fs")
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if e = c.BeginBlockMaintenance(ctx, false); e != nil {
		t.Fatal(e)
	}
	if data, _, e := c.Get(ctx, client.ObjectID{0x81}); e != nil || string(data) != "persistent" {
		t.Fatal("remote lease read", e)
	}
	old := source.node.leaseRecord(b)
	if old == nil {
		t.Fatal("lease absent")
	}
	// A participant reboot must restore its durable fence, not silently unlock.
	target = restartDaemonTestNode(t, target)
	remote, _ := target.node.Bucket(b.ID())
	if !remote.underMaintenance() {
		t.Fatal("participant restart forgot active lease")
	}
	if data, _, e := c.Get(ctx, client.ObjectID{0x81}); e != nil || string(data) != "persistent" {
		t.Fatal("auxiliary socket did not reauthenticate after passive restart", e)
	}
	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	other, e := client.Dial(short, target.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(b.ID()), "fs")
	stop()
	if e == nil {
		other.Close()
		t.Fatal("participant restart admitted another client")
	}
	// Abruptly lose the original socket, without sending MAINTENANCE_END.
	source.node.wsMu.Lock()
	for ws := range source.node.sockets {
		if ws.authorization != nil && ws.authorization.leaseOwner.Load() {
			claim := ws.authorization.lease.Load()
			if claim != nil && claim.Token == old.Token {
				ws.close()
			}
		}
	}
	source.node.wsMu.Unlock()
	// New SDKs retain the fence and reattach the same authenticated holder.
	if data, _, e := c.Get(ctx, client.ObjectID{0x81}); e != nil || string(data) != "persistent" {
		t.Fatal("lost owner socket did not resume", e)
	}
	if !b.underMaintenance() || !remote.underMaintenance() {
		t.Fatal("resume lost exclusion")
	}

	c.Close()
	// Released high-water marks reject delayed participant prepares.
	ids, _, _ := source.node.leaseMembers()
	raw, _ := json.Marshal(leaseRequest{Action: 1, Lease: *old})
	for _, s := range []*Server{source.node, target.node} {
		if _, e = s.receiveBucketLease(ctx, raw, ids[0]); e == nil {
			t.Fatal("delayed reserve resurrected released lease")
		}
	}
	fresh, e := client.Dial(ctx, target.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(b.ID()), "fs")
	if e != nil {
		t.Fatal(e)
	}
	defer fresh.Close()
	if e = fresh.BeginBlockMaintenance(ctx, false); e != nil {
		t.Fatal("reacquire", e)
	}
	current := target.node.leaseRecord(remote)
	if current.Token == old.Token {
		t.Fatal("grant reused bearer token")
	}
	raw, _ = json.Marshal(leaseRequest{Action: 3, Lease: *old})
	for _, s := range []*Server{source.node, target.node} {
		if _, e = s.receiveBucketLease(ctx, raw, ids[0]); e != nil {
			t.Fatal(e)
		}
		bucket, _ := s.Bucket(b.ID())
		if !bucket.underMaintenance() {
			t.Fatal("delayed release cleared newer lease")
		}
	}
}

func TestDaemonBucketCopyReceiptSurvivesRestart(t *testing.T) {
	node := startDaemonTestNode(t, filepath.Join(t.TempDir(), "single.yaml"), nil, false)
	addTestVolume(t, node.node, "copy-data", "hdd", 8<<20)
	src, _ := createProtocolBucket(t, node.node, "source")
	dst, _ := createProtocolBucket(t, node.node, "destination")
	a := node.node.cfg.Auth.BootstrapAdmin
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	put := func(bucket volume.ID, data string) {
		t.Helper()
		c, e := client.Dial(ctx, node.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(bucket), "fs")
		if e != nil {
			t.Fatal(e)
		}
		defer c.Close()
		if _, e = c.Put(ctx, client.ObjectID{1}, []byte(data), client.PutOptions{RequestID: client.NewRequestID()}); e != nil {
			t.Fatal(e)
		}
	}
	put(src.ID(), "before")
	enc := client.Encoder{}
	enc.ID(client.ID(src.ID()))
	enc.ID(client.ID(dst.ID()))
	clone := client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: enc.B}
	if _, e := node.node.executeBucketCopy(ctx, clone, userPrincipal(t, node.node)); e != nil {
		t.Fatal("clone", e)
	}
	enc = client.Encoder{}
	enc.ID(client.ID(dst.ID()))
	clear := client.Message{Kind: client.Request, Opcode: client.BucketClear, ID: client.NewRequestID(), Body: enc.B}
	if _, e := node.node.executeBucketCopy(ctx, clear, userPrincipal(t, node.node)); e != nil {
		t.Fatal("clear", e)
	}
	put(dst.ID(), "after")
	node = restartDaemonTestNode(t, node)
	if _, e := node.node.executeBucketCopy(ctx, clear, userPrincipal(t, node.node)); e != nil {
		t.Fatal("replay", e)
	}
	c, e := client.Dial(ctx, node.node.cfg.Node.Advertise, a.Username, a.Password, client.ID(dst.ID()), "fs")
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if data, _, e := c.Get(ctx, client.ObjectID{1}); e != nil || string(data) != "after" {
		t.Fatal("clear replay after restart removed new bytes", e)
	}
}

// Installer preflight must work before its first image bucket is created.
func TestClusterMaintenanceCapabilityProbeBeforeBucketCreation(t *testing.T) {
	source, target := startAutomaticDaemonPair(t, false)
	// This public probe fans out to both members, including the joined node
	// whose bootstrap credentials are intentionally absent from its config.
	_, status, reply := adminBucketMessage(t, source.node, client.BucketMaintenanceStatus, nil)
	if status != 200 {
		t.Fatalf("maintenance capability before bucket creation: %d %v", status, reply)
	}
	s := source.node
	l := bucketLease{Epoch: s.currentSystem.Load().manifest.Membership.Epoch, Token: client.NewRequestID()}
	wire, err := json.Marshal(leaseRequest{Action: 4, Lease: l})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.receiveBucketLease(context.Background(), wire, client.ID{0xff}); err == nil {
		t.Fatal("capability probe accepted a nonmember")
	}
	l.Epoch++
	wire, _ = json.Marshal(leaseRequest{Action: 4, Lease: l})
	if _, err = s.receiveBucketLease(context.Background(), wire, target.node.control.ledger.node); err == nil {
		t.Fatal("capability probe accepted a stale membership binding")
	}
}
