// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"testing"
)

func TestEmptyClusterJoinAfterOptionalCloseWriteback(t *testing.T) {
	for _, occupied := range []bool{false, true} {
		name := "empty"
		if occupied {
			name = "occupied"
		}
		t.Run(name, func(t *testing.T) {
			old, next, node, id := ID{1}, ID{2}, ID{3}, ID{4}
			disk := &writebackTestIO{crashIO: newCrash(2 << 20)}
			v, err := Format(disk, FormatOptions{Class: HDD, ClusterID: old, NodeID: node, VolumeID: id})
			if err != nil {
				t.Fatal(err)
			}
			h, err := v.Open(true)
			if err != nil {
				t.Fatal(err)
			}
			if err = h.SetLocalMetadata([]byte("old empty-cluster ownership")); err != nil {
				t.Fatal(err)
			}
			if occupied {
				if _, err = h.Put(testKey(1), []byte("keep"), Options{Accepted: true}); err != nil {
					t.Fatal(err)
				}
			}
			h.Close()
			beforeClose := disk.syncs
			fact, err := v.CloseWithWritebackToken(ID{9})
			if err != nil || !fact.Complete || disk.syncs != beforeClose {
				t.Fatal("optional close", fact, err, disk.syncs, beforeClose)
			}
			reopened, err := Open(disk, OpenOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if reopened.deferred == nil {
				t.Fatal("fixture did not restore optional writeback")
			}
			beforeJoin := disk.syncs
			err = reopened.JoinEmptyCluster(old, next, node, id)
			if occupied {
				if !errors.Is(err, ErrBusy) || disk.syncs != beforeJoin {
					t.Fatal("occupied join must reject before checkpoint", err, disk.syncs, beforeJoin)
				}
				if err = reopened.VerifyIdentity(old, node, id); err != nil {
					t.Fatal(err)
				}
				mustGet(t, reopened, testKey(1), []byte("keep"))
				return
			}
			if err != nil {
				t.Fatal("restored empty volume cannot join", err)
			}
			if err = reopened.VerifyIdentity(next, node, id); err != nil {
				t.Fatal(err)
			}
			if err = reopened.JoinEmptyCluster(old, next, node, id); err != nil {
				t.Fatal("idempotent join", err)
			}
			h, err = reopened.Open(false)
			if err != nil {
				t.Fatal(err)
			}
			metadata, err := h.LocalMetadata()
			h.Close()
			if err != nil || len(metadata) != 0 {
				t.Fatal("old provenance retained", metadata, err)
			}
			if err = reopened.Close(); err != nil {
				t.Fatal(err)
			}
			again, err := Open(disk, OpenOptions{})
			if err != nil {
				t.Fatal("joined volume reopen", err)
			}
			defer again.Close()
			if err = again.VerifyIdentity(next, node, id); err != nil {
				t.Fatal("identity not persisted", err)
			}
		})
	}
}
