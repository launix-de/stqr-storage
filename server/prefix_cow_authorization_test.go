// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

func TestPrefixCOWForwardedPasswordRevocation(t *testing.T) {
	a, b := startAutomaticDaemonPair(t, false)
	addTestVolume(t, a.node, "prefix-revision-a", "hdd", 32<<20)
	addTestVolume(t, b.node, "prefix-revision-b", "hdd", 32<<20)
	user := prefixTestUser(t, a.node, "revocable", 16)
	source, _ := createProtocolBucket(t, a.node, "published-revision")
	prefixReadGrant(t, a.node, source, user, BucketRead)
	destination := prefixCreate(t, a.node, user, "revocable-copy")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a.node.mu.RLock()
	admin := a.node.cfg.Auth.BootstrapAdmin
	a.node.mu.RUnlock()
	writer, err := client.Dial(ctx, a.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(source.ID()), "cow-revision-test")
	if err != nil {
		t.Fatal(err)
	}
	oid := client.ObjectID{17}
	_, err = writer.Put(ctx, oid, []byte("snapshot"), client.PutOptions{})
	writer.Close()
	if err != nil {
		t.Fatal(err)
	}
	message := prefixCloneMessage(source.ID(), destination.ID())
	// This is the envelope admitted by the ingress before the password changes.
	e := client.Encoder{}
	e.ID(client.ID(newVolumeID(user.User.ID)))
	e.Text(user.User.Name)
	e.ID(message.ID)
	e.U16(message.Opcode)
	e.Blob(message.Body)
	revision := frontendAccountRevision(user.User)
	e.B = append(e.B, revision[:]...)
	envelope := e.B
	change := client.Encoder{}
	change.ID(client.ID(newVolumeID(user.User.ID)))
	public, err := client.NewPublicCredential("replacement-password")
	if err != nil {
		t.Fatal(err)
	}
	change.Text(public)
	if raw, status := a.node.dispatchAs(userMessage(client.UserSetPassword, change), nil, userPrincipal(t, a.node)); status != 200 {
		t.Fatalf("password change: %d %x", status, raw)
	}
	ingress, coordinator := a.node, b.node
	if a.node.control.ledger.node == a.node.cowMembers()[0] {
		ingress, coordinator = b.node, a.node
	}
	for _, body := range [][]byte{envelope, envelope[:len(envelope)-len(revision)]} {
		_, err := (peerControlParticipants{runtime: ingress.control}).call(ctx, coordinator.control.ledger.node, peerBucketCopy, body)
		if statusOf(err) != 403 {
			t.Fatalf("coordinator accepted stale or missing account revision: %v", err)
		}
	}
	var charged uint64
	for _, node := range []*Server{a.node, b.node} {
		dst, err := node.Bucket(destination.ID())
		if err != nil {
			t.Fatal(err)
		}
		if len(dst.Describe().ClonePeers) != 0 {
			t.Fatal("revoked clone published a COW edge")
		}
		if used, err := node.userQuotaUsage(user.User.ID); err != nil || used != 0 {
			t.Fatalf("revoked clone changed quota: %d %v", used, err)
		}
	}
	// The failed transfer does not consume the request ID or poison the target.
	// New credentials can retry the same operation through the non-coordinator.
	if err := client.ClonePrefixBucket(ctx, ingress.cfg.Node.Advertise, user.User.Name, "replacement-password", client.BucketID(source.ID()), client.BucketID(destination.ID()), message.ID); err != nil {
		t.Fatal("fresh authorization could not clone", err)
	}
	for _, node := range []*Server{a.node, b.node} {
		reader, err := client.Dial(ctx, node.cfg.Node.Advertise, user.User.Name, "replacement-password", client.ID(destination.ID()), "cow-revision-test")
		if err != nil {
			t.Fatal(err)
		}
		data, _, err := reader.Get(ctx, oid)
		reader.Close()
		if err != nil || string(data) != "snapshot" {
			t.Fatalf("fresh snapshot: %q %v", data, err)
		}
		used, err := node.userQuotaUsage(user.User.ID)
		if err != nil {
			t.Fatal(err)
		}
		charged += used
	}
	if charged != 8 {
		t.Fatalf("fresh clone aggregate quota: %d", charged)
	}
}

func TestPrefixCOWPublicationRejectsChangedAuthority(t *testing.T) {
	for _, mutation := range []string{"password", "quota", "source-read", "destination-write", "reused-username"} {
		t.Run(mutation, func(t *testing.T) {
			s := testServer(t)
			addTestVolume(t, s, "publication-authority", "hdd", 32<<20)
			user := prefixTestUser(t, s, "publisher", 16)
			source, _ := createProtocolBucket(t, s, "publication-source")
			prefixReadGrant(t, s, source, user, BucketRead)
			destination := prefixCreate(t, s, user, "publisher-copy")
			message := prefixCloneMessage(source.ID(), destination.ID())
			admitted := user
			admitted.connection = &connectionAuthorization{accountID: user.User.ID, accountRevision: frontendAccountRevision(user.User)}
			s.opMu.Lock()
			_, _, err := s.bucketReceipt(admitted, message)
			s.opMu.Unlock()
			if err != nil {
				t.Fatal("initial authority", err)
			}
			e := client.Encoder{}
			e.ID(client.ID(newVolumeID(user.User.ID)))
			var opcode uint16
			switch mutation {
			case "password":
				opcode = client.UserSetPassword
				public, err := client.NewPublicCredential("new-password")
				if err != nil {
					t.Fatal(err)
				}
				e.Text(public)
			case "quota":
				opcode = client.UserQuotaSet
				e.U64(17)
			case "source-read":
				prefixReadGrant(t, s, source, user, 0)
			case "destination-write":
				prefixReadGrant(t, s, destination, user, BucketRead)
			case "reused-username":
				opcode = client.UserUpdate
				e.Text("former-publisher")
				e.U8(0)
				e.Bool(false)
			}
			if opcode != 0 {
				if raw, status := s.dispatchAs(userMessage(opcode, e), nil, userPrincipal(t, s)); status != 200 {
					t.Fatalf("mutation: %d %x", status, raw)
				}
			}
			if mutation == "reused-username" {
				recreated := prefixTestUser(t, s, "publisher", 16)
				prefixReadGrant(t, s, source, recreated, BucketRead)
				prefixReadGrant(t, s, destination, recreated, BucketAllPermissions)
				if _, status := s.dispatchAs(message, nil, recreated); status != 403 {
					t.Fatalf("same name and ACL adopted old ownership: %d", status)
				}
			}
			if _, status := s.dispatchAs(message, nil, user); status != 403 {
				t.Fatalf("stale HTTP principal accepted after %s: %d", mutation, status)
			}
			s.opMu.Lock()
			preview, err := s.newAdminPreview()
			s.opMu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			defer (&adminDraft{server: preview}).close()
			if _, _, err := preview.bucketReceipt(admitted, message); !errors.Is(err, ErrBucketForbidden) {
				t.Fatalf("publication accepted changed %s authority: %v", mutation, err)
			}
			if len(source.Describe().ClonePeers) != 0 || len(destination.Describe().ClonePeers) != 0 {
				t.Fatal("rejected draft changed live topology")
			}
		})
	}
}
