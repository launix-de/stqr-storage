// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

func TestReviewUserQuotaRejectsNewLegacyMember(t *testing.T) {
	source := startDaemonTestNode(t, filepath.Join(t.TempDir(), "source.yaml"), nil, false)
	owner := prefixTestUser(t, source.node, "join-budget", -1)
	owned := prefixCreate(t, source.node, owner, "join-budget-owned")
	// Hold only automatic coordinator scheduling while the real peer connection
	// authenticates. The explicit administrative change below uses this same lock.
	source.node.controller.mu.Lock()
	defer source.node.controller.mu.Unlock()
	source.node.mu.RLock()
	cfg := copyConfig(source.node.cfg)
	source.node.mu.RUnlock()
	sourceID, sourceURL := cfg.Node.ID, cfg.Node.Advertise
	cfg.Node.ID = newID()
	cfg.Node.Name = "quota-legacy-candidate"
	cfg.Node.DataDir = "."
	seed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	cfg.Volumes = nil
	// A private unserved seed satisfies configuration validation without any
	// HELLO before the candidate's supported profile override is installed.
	cfg.Peers = []PeerConfig{{NodeID: sourceID, URL: "http://" + seed.Addr().String()}}
	cfg.ControlVersion = 0
	cfg.RangeVersion = 0
	cfg.QuotaVersion = 0
	cfg.PeerDirectoryVersion = 0
	cfg.BucketCatalogVersion = 0
	cfg.PlacementGroupsVersion = 0
	cfg.JoinPending = true
	cfg.Auth.BootstrapAdmin = BootstrapAdmin{}
	target := startDaemonTestNode(t, filepath.Join(t.TempDir(), "target.yaml"), &cfg, false)
	profile := target.node.protocolVersion()
	profile.ProtocolVersion = 4
	profile.Operations = make(map[string]operationSemantics)
	for op, semantics := range currentOperationSemantics() {
		profile.Operations[op] = semantics
	}
	delete(profile.Operations, fmt.Sprintf("%04x", client.UserQuotaGet))
	delete(profile.Operations, fmt.Sprintf("%04x", client.UserQuotaSet))
	for op := peerTransferOpen; op <= peerTransferClose; op++ {
		delete(profile.Operations, fmt.Sprintf("%04x", op))
	}
	target.node.compatibility.Store(&profile)
	target.node.mu.RLock()
	candidateID, candidateURL := target.node.cfg.Node.ID, target.node.cfg.Node.Advertise
	target.node.mu.RUnlock()
	target.node.mu.Lock()
	target.node.startPeerContactsLocked([]PeerConfig{{NodeID: sourceID, URL: sourceURL}})
	target.node.mu.Unlock()
	candidate, _ := parseID(candidateID)

	waitPeer := func(supported bool) *peerConnection {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for {
			source.node.peerStatsMu.RLock()
			var found *peerConnection
			for _, observation := range source.node.peerStats {
				p := observation.connection
				if observation.online && p != nil && p.Node == client.ID(candidate) && (p.Profile.semantics(client.UserQuotaSet).Max >= 1) == supported {
					found = p
					break
				}
			}
			source.node.peerStatsMu.RUnlock()
			if found != nil {
				return found
			}
			if time.Now().After(deadline) {
				t.Fatal("candidate transport did not become operational", supported)
			}
			time.Sleep(time.Millisecond)
		}
	}
	connection := waitPeer(false)
	before := source.node.currentSystem.Load()
	next := before.manifest.Membership
	next.Epoch++
	next.Members = append(append([]client.Member(nil), next.Members...), client.Member{ID: client.ID(candidate), Addresses: []string{candidateURL}})
	sort.Slice(next.Members, func(i, j int) bool { return bytes.Compare(next.Members[i].ID[:], next.Members[j].ID[:]) < 0 })
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_, status, err := source.node.controller.change(ctx, &next, nil)
	after := source.node.currentSystem.Load()
	if statusOf(err) != 426 || after != before {
		t.Fatalf("unsupported member reached creator-owned catalog: status=%d err=%v members=%d->%d", status, err, len(before.manifest.Membership.Members), len(after.manifest.Membership.Members))
	}
	// Reconnect this same real candidate with the supported profile. Rejection
	// must leave no promise/catalog mutation which poisons a later valid join.
	target.node.compatibility.Store(nil)
	connection.close()
	waitPeer(true)
	_, status, err = source.node.controller.change(ctx, &next, nil)
	if err != nil || status != 200 {
		t.Fatal("valid join after rejection", status, err)
	}
	joined, err := target.node.Bucket(owned.ID())
	if err != nil || joined.Describe().PrefixOwnerID != owner.User.ID {
		t.Fatal("joined catalog lost creator owner", err)
	}
	if len(source.node.currentSystem.Load().manifest.Membership.Members) != 2 {
		t.Fatal("supported candidate was not admitted")
	}

}
