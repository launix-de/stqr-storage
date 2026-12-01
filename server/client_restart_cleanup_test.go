// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

func TestResumableLeaseReleaseIntentRecovery(t *testing.T) {
	for _, phase := range []string{"owner-already-released", "owner-never-reserved"} {
		t.Run(phase, func(t *testing.T) {
			source, target := startAutomaticDaemonPair(t, false)
			addTestVolume(t, source.node, "cleanup-intent", "hdd", 8<<20)
			b, _ := createProtocolBucket(t, source.node, "cleanup-intent")
			ids, epoch, err := source.node.leaseMembers(b)
			if err != nil {
				t.Fatal(err)
			}
			coordinator, owner := source, target
			if coordinator.node.control.ledger.node != ids[0] {
				coordinator, owner = target, source
			}
			admin := source.node.cfg.Auth.BootstrapAdmin
			user, err := source.node.findAccount(admin.Username)
			if err != nil {
				t.Fatal(err)
			}
			pending := bucketLease{Bucket: b.ID(), Epoch: epoch, Sequence: 1, Token: client.NewRequestID(), Request: client.NewRequestID(), Owner: owner.node.control.ledger.node, Boot: owner.node.boot, User: user.ID, Username: user.Name, ObjectIO: true, AllowHandoff: true, Resumable: true, Authority: objectLeaseAuthority(user)}
			if b.Describe().Policy.PlacementGroup != "" {
				group, _ := bucketID(b.Describe().Policy.PlacementGroup)
				_, mask, err := source.node.pgMembers(b.Describe())
				if err != nil {
					t.Fatal(err)
				}
				pending.Group, pending.Mask, pending.Members = client.ID(group), mask, ids
			}
			pending.Confirmed = phase == "owner-already-released"
			pending.Releasing = pending.Confirmed
			pending.Acquiring = !pending.Confirmed
			// Reconstruct exactly the durable crash boundary. The owner has either
			// already forgotten its active recovery entry or never had one at all.
			gate := coordinator.node.bucketLeaseGate(pending)
			gate <- struct{}{}
			local, _ := coordinator.node.Bucket(b.ID())
			initial := pending
			initial.Releasing = false
			coordinator.node.opMu.Lock()
			err = coordinator.node.storeLease(local, initial)
			coordinator.node.opMu.Unlock()
			if err != nil {
				<-gate
				t.Fatal(err)
			}
			if phase == "owner-already-released" {
				// An unavailable fanout target must leave an explicit END
				// obligation durably recorded before any successful releases.
				ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
				err = coordinator.node.releaseLeaseParticipants(ctx, []client.ID{ids[0], client.NewRequestID()}, initial)
				cancel()
				if err == nil || !coordinator.node.leaseRecord(local).Releasing {
					<-gate
					t.Fatal("failed fanout lost durable release obligation", err)
				}
			}
			remote, _ := owner.node.Bucket(b.ID())
			if phase == "owner-already-released" {
				released := pending
				released.Released = true
				owner.node.opMu.Lock()
				err = owner.node.storeLease(remote, released)
				owner.node.opMu.Unlock()
				if err != nil {
					<-gate
					t.Fatal(err)
				}
			} else if owner.node.leaseRecord(remote) != nil {
				<-gate
				t.Fatal("owner unexpectedly reserved")
			}
			// Holding the gate prevents the old process from repairing the fixture.
			coordinator = restartDaemonTestNode(t, coordinator)
			<-gate
			owner = restartDaemonTestNode(t, owner)
			local, _ = coordinator.node.Bucket(b.ID())
			deadline := time.Now().Add(8 * time.Second)
			for time.Now().Before(deadline) {
				if current := coordinator.node.leaseRecord(local); current != nil && current.Released {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			current := coordinator.node.leaseRecord(local)
			if current == nil || !current.Released || current.Acquiring {
				t.Fatal("coordinator stranded cleanup", current)
			}
			remote, _ = owner.node.Bucket(b.ID())
			other := owner.node.leaseRecord(remote)
			if other == nil || !other.Released {
				t.Fatal("owner did not converge", other)
			}
			if phase == "owner-already-released" {
				if current.Aborted || !current.Releasing {
					t.Fatal("explicit END downgraded", current)
				}
				retry := pending
				retry.Releasing = false
				wire, _ := json.Marshal(leaseRequest{Action: 0, Lease: retry})
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				_, err = coordinator.node.receiveBucketLease(ctx, wire, pending.Owner)
				cancel()
				if statusOf(err) != 409 {
					t.Fatal("ended acquisition revived", err)
				}
			} else if !current.Aborted || current.Confirmed {
				t.Fatal("unfinished acquisition not aborted", current)
			}
			t.Log("RELEASE_INTENT_RECOVERY_VERIFIED", phase)
		})
	}
}
