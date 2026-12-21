// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/launix-de/stqr-storage/volume"
)

func TestRecoverOperationsRequiresCanonicalSystemObjectIdentity(t *testing.T) {
	s := testServer(t)
	fake := Operation{ID: "00112233445566778899aabbccddeeff", Kind: "not-an-admin-operation", State: "requested", Digest: strings.Repeat("a", 64)}
	// Valid Operation-shaped JSON stored under another system name is not an
	// operation. Hashing the names means a textual prefix cannot be recovered.
	if err := s.writeBlob("ordinary-object", fake); err != nil {
		t.Fatal(err)
	}
	if err := s.writeBlob("admin-op/another-name", fake); err != nil {
		t.Fatal(err)
	}
	other := systemKey("admin-op/" + fake.ID)
	other.Bucket = volume.ID{0x99}
	data, err := json.Marshal(fake)
	if err != nil {
		t.Fatal(err)
	}
	h, err := s.system.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Put(other, data, volume.Options{})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	real := Operation{ID: "ffeeddccbbaa99887766554433221100", Kind: "node-short", State: "requested", Digest: strings.Repeat("b", 64)}
	if err = s.saveOperation(real); err != nil {
		t.Fatal(err)
	}
	if err = s.recoverOperations(); err != nil {
		t.Fatal("ordinary JSON interpreted as an operation", err)
	}
	var got Operation
	if err = s.readBlob("admin-op/"+real.ID, &got); err != nil {
		t.Fatal(err)
	}
	if got.State != "failed" || got.Status != 503 {
		t.Fatal("real interrupted operation was not reconciled", got)
	}
	if err = s.readBlob("ordinary-object", &got); err != nil || got != fake {
		t.Fatal("ordinary object changed", got, err)
	}
}

func TestRecoverOperationsIndexedRestart(t *testing.T) {
	d := startDaemonTestNode(t, t.TempDir()+"/pending.yaml", nil, false)
	for _, n := range []int{0, 512} {
		for i := 0; i < n; i++ {
			if err := d.node.writeBlob(fmt.Sprintf("history/%d", i), Operation{State: "finished", ID: fmt.Sprint(i)}); err != nil {
				t.Fatal(err)
			}
		}
		d = restartDaemonTestNode(t, d)
		s := d.node
		before := testStorageReadOps(s.system.IOStats())
		if err := s.recoverOperations(); err != nil {
			t.Fatal(err)
		}
		reads := testStorageReadOps(s.system.IOStats()) - before
		t.Logf("%d historical records, %d reads", n, reads)
		if reads > 32 {
			t.Fatal("unrelated inventory", reads)
		}
	}
	op := Operation{ID: "ffeeddccbbaa99887766554433221100", Kind: "node-short", State: "requested", Digest: strings.Repeat("b", 64)}
	if err := d.node.saveOperation(op); err != nil {
		t.Fatal(err)
	}
	d = restartDaemonTestNode(t, d)
	var got Operation
	if err := d.node.readBlob("admin-op/"+op.ID, &got); err != nil || got.Status != 503 || got.State != "failed" {
		t.Fatal(got, err)
	}
	if ids, err := d.node.pendingOperations(); err != nil || len(ids) != 0 {
		t.Fatal(ids, err)
	}
}
