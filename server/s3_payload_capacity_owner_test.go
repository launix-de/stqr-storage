// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestS3PayloadCapacityOwnerChangeBeforeBody(t *testing.T) {
	for _, change := range []string{"remote-node", "local-volume", "remote-during-assistance", "unchanged-full"} {
		t.Run(change, func(t *testing.T) {
			s := startDaemonTestNode(t, filepath.Join(t.TempDir(), "node.yaml"), nil, false).node
			source := addReplicaDataVolume(t, s, "source", "hdd", 8<<20)
			b, _ := createProtocolBucket(t, s, "owner-capacity")
			id := client.S3MetadataID("not-yet-received")
			patch, ok := s.routingPatch(b.ID(), volume.ObjectID(id))
			if !ok {
				t.Fatal("missing committed range")
			}
			entry := patch.Entries[0]
			entry.Locations = []client.Location{{Node: s.control.ledger.node, Volume: client.ID(source.Identity().VolumeID), Class: uint8(volume.HDD)}}
			patch.Entries = []client.RangeEntry{entry}
			publish := func() {
				patches := append([]client.MapPatch(nil), s.currentSystem.Load().patches...)
				replaced := false
				for i := range patches {
					if patches[i].Bucket == patch.Bucket {
						patches[i] = patch
						replaced = true
					}
				}
				if !replaced {
					t.Fatal("fixture bucket patch absent")
				}
				image, err := buildPlacement(patches)
				if err != nil {
					t.Fatal(err)
				}
				s.placement.Store(image)
			}
			publish()
			if err := s.s3NativeOwner(b, id, source); err != nil {
				t.Fatal("initial owner", err)
			}
			// This is the exact factory continuation: BeginBody failed without any
			// HTTP body bytes being read, after the earlier owner check succeeded.
			length := source.Size() * 4
			reservation, full := source.BeginBody(volume.Key{Bucket: b.ID(), Object: volume.ObjectID(id)}, length, s3NativePrefixRoom, volume.Options{Accepted: true}, nil)
			if reservation != nil {
				reservation.Abort()
				t.Fatal("oversized body unexpectedly admitted")
			}
			if !errors.Is(full, volume.ErrFull) || errors.Is(full, volume.ErrRecovery) {
				t.Fatal("not a definite native capacity failure", full)
			}
			changeOwner := func() {
				switch change {
				case "remote-node", "remote-during-assistance":
					remote := client.NewRequestID()
					patch.Entries[0].Locations[0].Node = remote
					patch.Addresses = append(patch.Addresses, client.NodeAddress{Node: remote, Addresses: []string{"http://127.0.0.1:1"}})
				case "local-volume":
					destination := addReplicaDataVolume(t, s, "destination", "hdd", 8<<20)
					patch.Entries[0].Locations[0].Volume = client.ID(destination.Identity().VolumeID)
				}
				if change != "unchanged-full" {
					patch.Entries[0].OwnerEpoch++
					publish()
				}
			}
			if change != "remote-during-assistance" {
				changeOwner()
			}
			if err := s.ensureVolumeAuthority(); err != nil {
				t.Fatal("quiesce fixture authority", err)
			}
			before := source.IOStats()
			var err error
			if change == "remote-during-assistance" {
				err = s3CapacityOwnerDuringAssist(t, s, b, id, length, source, full, changeOwner)
			} else {
				err = s.s3PayloadAdmissionError(context.Background(), b, id, length, source, full)
			}
			var retry *s3BeforeBodyRetry
			if change == "unchanged-full" {
				if statusOf(err) != 507 || errors.As(err, &retry) {
					t.Fatal("genuine stable capacity failure lost507", err)
				}
			} else {
				if statusOf(err) != 503 || !errors.As(err, &retry) {
					t.Fatal("obsolete owner capacity must retry before body", err)
				}
				after := source.IOStats()
				if after.ReadBytes != before.ReadBytes || after.WriteBytes != before.WriteBytes {
					t.Fatal("obsolete-owner rejection performed native I/O", before, after)
				}
			}
			if source.IOStats().SyncOps != before.SyncOps {
				t.Fatal("capacity classification started Sync")
			}
			s.scopes.mu.Lock()
			pending := len(s.scopes.pressures)
			s.scopes.mu.Unlock()
			if pending != 0 {
				t.Fatal("capacity pressure queued for obsolete or impossible reservation", pending)
			}
		})
	}
}

// Hold only the capacity planner's own mutex to place the committed-map change
// after the first owner check and before its definite-capacity decision.
func s3CapacityOwnerDuringAssist(t *testing.T, s *Server, b *Bucket, id client.ObjectID, length uint64, source *volume.Volume, full error, changeOwner func()) error {
	t.Helper()
	s.scopes.mu.Lock()
	locked := true
	defer func() {
		if locked {
			s.scopes.mu.Unlock()
		}
	}()
	done := make(chan error, 1)
	go func() { done <- s.s3PayloadAdmissionError(context.Background(), b, id, length, source, full) }()
	stack := make([]byte, 1<<20)
	deadline := time.Now().Add(3 * time.Second)
	for {
		n := runtime.Stack(stack, true)
		if n == len(stack) {
			stack = make([]byte, len(stack)*2)
			continue
		}
		found := false
		for _, frame := range strings.Split(string(stack[:n]), "\n\n") {
			if strings.Contains(frame, "s3PayloadAdmissionError") && strings.Contains(frame, "stealSpace") && strings.Contains(frame, "[sync.Mutex.Lock]") {
				found = true
				break
			}
		}
		if found {
			break
		}
		select {
		case err := <-done:
			t.Fatal("classification bypassed controlled capacity assistance", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("capacity assistance did not reach actual planner wait\n%s", stack[:n])
		}
		runtime.Gosched()
	}
	changeOwner()
	s.scopes.mu.Unlock()
	locked = false
	select {
	case err := <-done:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("capacity classification did not resume")
		return nil
	}
}
