// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
	"testing"
)

func TestBackupReaderScope(t *testing.T) {
	s := storageTestServer(t)
	addTestVolume(t, s, "archive", "hdd", 32<<20)
	reader := prefixTestUser(t, s, "reader", -1)
	other := prefixTestUser(t, s, "other", -1)
	b, _ := createProtocolBucket(t, s, "work")
	prefixReadGrant(t, s, b, reader, BucketRead)
	prefixReadGrant(t, s, b, other, BucketRead)
	e := client.Encoder{}
	e.U8(1)
	e.Text(b.ID().String())
	op := userMessage(client.BucketInventory, e)
	if _, code := s.dispatchAs(op, nil, reader); code != 403 {
		t.Fatalf("unlisted reader exported envelopes: %d", code)
	}
	s.mu.Lock()
	s.cfg.BackupReaders = []string{reader.User.Name}
	s.mu.Unlock()
	if _, code := s.dispatchAs(op, nil, reader); code != 200 {
		t.Fatal(code)
	}
	if _, code := s.dispatchAs(op, nil, other); code != 403 {
		t.Fatal(code)
	}
	id := volume.ID(client.NewRequestID())
	clone := prefixCloneMessage(b.ID(), id)
	clone.ID = client.ID(id)
	name := client.Encoder{}
	name.Text("reader-snapshot")
	clone.Body = append(clone.Body, name.B...)
	if _, code := s.dispatchAs(clone, nil, reader); code != 200 {
		t.Fatal(code)
	}
	del := func(actor principal, target volume.ID, options ...byte) int {
		e := client.Encoder{}
		e.ID(client.ID(target))
		e.B = append(e.B, options...)
		_, code := s.dispatchAs(userMessage(client.BucketDelete, e), nil, actor)
		return code
	}
	if del(reader, b.ID()) != 403 || del(other, id) != 403 || del(reader, id, 1) != 403 {
		t.Fatal("unexpected delete permission")
	}
	prefixReadGrant(t, s, b, reader, 0)
	if _, code := s.dispatchAs(op, nil, reader); code != 200 && code != 403 {
		t.Fatal(code)
	}
	rows, err := s.visibleInventory(t.Context(), op, reader)
	if err == nil {
		d := client.Decoder{B: rows}
		if string(d.Blob()) != "[]" || d.Done() != nil {
			t.Fatal("revoked grants exported")
		}
	}
	if code := del(reader, id); code != 202 {
		t.Fatal(code)
	}
}
