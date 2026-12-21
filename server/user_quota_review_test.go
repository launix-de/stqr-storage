// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestReviewUserQuotaZeroIsEmptyBudget(t *testing.T) {
	s := storageTestServer(t)
	addTestVolume(t, s, "zero-quota", "hdd", 16<<20)
	owner := prefixTestUser(t, s, "zero-budget", 10)
	b := prefixCreate(t, s, owner, "zero-budget-data")
	ctx := context.Background()
	object := volume.ObjectID{1}
	options := func() volume.Options {
		return volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}
	}
	if _, err := b.Put(ctx, owner, object, []byte("data"), options()); err != nil {
		t.Fatal(err)
	}
	set := func(n int64) int {
		e := client.Encoder{}
		e.ID(client.ID(newVolumeID(owner.User.ID)))
		e.U64(uint64(n))
		_, status := s.dispatchAs(userMessage(client.UserQuotaSet, e), nil, userPrincipal(t, s))
		return status
	}
	if status := set(0); status != 409 {
		t.Fatal("zero silently lowered budget below existing usage", status)
	}
	current, err := s.findAccountID(owner.User.ID)
	if err != nil || current.PrefixQuota != 10 {
		t.Fatal("rejected update altered quota", current.PrefixQuota, err)
	}
	if err := b.Delete(ctx, owner, object, options()); err != nil {
		t.Fatal(err)
	}
	if status := set(0); status != 200 {
		t.Fatal("empty zero-byte budget rejected", status)
	}
	if _, status := s.dispatchAs(prefixCreateRequest("zero-budget-new"), nil, owner); status != 403 {
		t.Fatal("zero budget allowed creation", status)
	}
	if _, err := b.Put(ctx, owner, object, []byte("x"), options()); !errors.Is(err, volume.ErrFull) {
		t.Fatal("zero budget allowed growth", err)
	}
	if _, err := b.Put(ctx, owner, object, nil, options()); err != nil {
		t.Fatal("zero-length replacement is not growth", err)
	}
	if b.Describe().PrefixOwnerID != owner.User.ID {
		t.Fatal("quota edit changed immutable owner")
	}
	if status := set(-1); status != 200 {
		t.Fatal(status)
	}
	if _, err := b.Put(ctx, owner, object, []byte("larger than prior ten-byte cap"), options()); err != nil {
		t.Fatal("unlimited budget retained old cap", err)
	}
}

func TestReviewUserQuotaChargesCreatorAcrossWriterAndRename(t *testing.T) {
	s := storageTestServer(t)
	addTestVolume(t, s, "creator-quota", "hdd", 16<<20)
	alice := prefixTestUser(t, s, "quota-alice", 4)
	bob := prefixTestUser(t, s, "quota-bob", 100)
	b := prefixCreate(t, s, alice, "quota-alice-data")
	e := client.Encoder{}
	e.ID(client.ID(b.ID()))
	e.ID(client.ID(newVolumeID(bob.User.ID)))
	e.U32(uint32(BucketAllPermissions))
	if _, status := s.dispatchAs(userMessage(client.BucketGrant, e), nil, userPrincipal(t, s)); status != 200 {
		t.Fatal("grant", status)
	}
	// Renaming the account changes its future prefix, not the quota owner key.
	e = client.Encoder{}
	e.ID(client.ID(newVolumeID(alice.User.ID)))
	e.Text("renamed-alice")
	e.U8(0)
	e.Bool(false)
	if _, status := s.dispatchAs(userMessage(client.UserUpdate, e), nil, userPrincipal(t, s)); status != 200 {
		t.Fatal("rename account", status)
	}
	ctx := context.Background()
	options := func() volume.Options {
		return volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}
	}
	object := volume.ObjectID{2}
	if _, err := b.Put(ctx, bob, object, []byte("12345"), options()); !errors.Is(err, volume.ErrFull) {
		_, retryErr := b.Put(ctx, bob, object, []byte("1234"), options())
		t.Fatal("creator admission failed before quota decision", err, "subsequent valid write", retryErr)
	}
	if _, err := b.Put(ctx, bob, object, []byte("1234"), options()); err != nil {
		t.Fatal(err)
	}
	if used, err := s.userQuotaUsage(alice.User.ID); err != nil || used != 4 {
		t.Fatal("creator charge", used, err)
	}
	if used, err := s.userQuotaUsage(bob.User.ID); err != nil || used != 0 {
		t.Fatal("actor charged instead of creator", used, err)
	}
	if b.Describe().PrefixOwnerID != alice.User.ID {
		t.Fatal("rename or grant changed owner")
	}
	if _, err := b.Put(ctx, userPrincipal(t, s), object, []byte("admin overrun"), options()); !errors.Is(err, volume.ErrFull) {
		t.Fatal("admin write bypassed creator cap", err)
	}
}
