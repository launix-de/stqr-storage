// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func quotaCOWForeignEntry() client.RangeEntry {
	return client.RangeEntry{PolicyVersion: 1, OwnerEpoch: 1, Locations: []client.Location{{Node: client.ID{2}, Volume: client.ID{3}, Class: uint8(volume.HDD)}}}
}

func TestQuotaCOWForeignPrimaryCoverageRejectsUnknown(t *testing.T) {
	local := client.ID{1}
	foreign := quotaCOWForeignEntry()
	left, right, err := client.SplitRange(foreign)
	if err != nil {
		t.Fatal(err)
	}
	copyEntry := func(edit func(*client.RangeEntry)) []client.RangeEntry {
		e := foreign
		e.Locations = append([]client.Location(nil), foreign.Locations...)
		edit(&e)
		return []client.RangeEntry{e}
	}
	cases := []struct {
		name    string
		entries []client.RangeEntry
		want    bool
	}{
		{"complete", []client.RangeEntry{foreign}, true},
		{"complete-split", []client.RangeEntry{left, right}, true},
		{"local-replica", copyEntry(func(e *client.RangeEntry) {
			e.Locations = append(e.Locations, client.Location{Node: local, Volume: client.ID{4}, Role: 1})
		}), true},
		{"empty", nil, false},
		{"partial", []client.RangeEntry{left}, false},
		{"missing-start", []client.RangeEntry{right}, false},
		{"hole", []client.RangeEntry{copyEntry(func(e *client.RangeEntry) { e.PrefixBits = 2 })[0], right}, false},
		{"overlap", []client.RangeEntry{left, left, right}, false},
		{"entry-after-end", []client.RangeEntry{foreign, foreign}, false},
		{"misaligned", copyEntry(func(e *client.RangeEntry) { e.PrefixBits = 1; e.Start[31] = 1 }), false},
		{"invalid-prefix", copyEntry(func(e *client.RangeEntry) { e.PrefixBits = 257 }), false},
		{"missing-owner", copyEntry(func(e *client.RangeEntry) { e.Locations = nil }), false},
		{"zero-owner", copyEntry(func(e *client.RangeEntry) { e.Locations[0].Node = client.ID{} }), false},
		{"local-primary", copyEntry(func(e *client.RangeEntry) { e.Locations[0].Node = local }), false},
		{"missing-primary", copyEntry(func(e *client.RangeEntry) { e.Locations[0].Role = 1 }), false},
		{"noncanonical-primary", copyEntry(func(e *client.RangeEntry) {
			e.Locations = append([]client.Location{{Node: client.ID{5}, Role: 1}}, e.Locations...)
		}), false},
		{"multiple-primaries", copyEntry(func(e *client.RangeEntry) { e.Locations = append(e.Locations, client.Location{Node: client.ID{5}}) }), false},
		{"zero-replica-node", copyEntry(func(e *client.RangeEntry) { e.Locations = append(e.Locations, client.Location{Role: 1}) }), false},
		{"invalid-role", copyEntry(func(e *client.RangeEntry) {
			e.Locations = append(e.Locations, client.Location{Node: client.ID{5}, Role: 5})
		}), false},
		{"invalid-class", copyEntry(func(e *client.RangeEntry) { e.Locations[0].Class = 4 }), false},
		{"zero-policy", copyEntry(func(e *client.RangeEntry) { e.PolicyVersion = 0 }), false},
		{"zero-epoch", copyEntry(func(e *client.RangeEntry) { e.OwnerEpoch = 0 }), false},
	}
	for state := uint8(1); state <= 5; state++ {
		e := foreign
		e.State = state
		cases = append(cases, struct {
			name    string
			entries []client.RangeEntry
			want    bool
		}{name: []string{"hold", "moving", "forwarding", "lost", "recovering"}[state-1], entries: []client.RangeEntry{e}})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := stableForeignPrimaryCoverage(tc.entries, local); got != tc.want {
				t.Fatalf("proof=%v want%v: %+v", got, tc.want, tc.entries)
			}
		})
	}
	if stableForeignPrimaryCoverage([]client.RangeEntry{foreign}, client.ID{}) {
		t.Fatal("unknown local identity certified zero")
	}
}

// Deliberately attach no native stores. A foreign-primary COW proof requires no
// storage at all; a local-primary inherited namespace must stay unknown rather
// than mistaking empty native state for empty inherited contents.
func TestQuotaCOWPinnedLogicalProofPreservesInheritanceAndOwnerChecks(t *testing.T) {
	for _, mode := range []string{"foreign", "local", "missing-local-replica", "incomplete-control"} {
		t.Run(mode, func(t *testing.T) {
			local := client.ID{1}
			s := &Server{controller: &clusterController{}, control: &controlRuntime{ledger: &controlLedger{node: local}}}
			b := newTestBucket(t, "cow-donor")
			b.server = s
			b.description.ClonePeers = []BucketClonePeer{{Bucket: (volume.ID{6}).String()}}
			b.usage.reservedGrowth = 200
			e := quotaCOWForeignEntry()
			if mode == "local" {
				e.Locations[0].Node = local
				e.Locations[0].Volume = client.ID{}
			}
			if mode == "missing-local-replica" {
				e.Locations = append(e.Locations, client.Location{Node: local, Volume: client.ID{9}, Role: 1})
			}
			patch := client.MapPatch{Membership: 1, Generation: 1, Revision: 1, Bucket: client.ID(b.ID()), ToEnd: true, Entries: []client.RangeEntry{e}, Addresses: []client.NodeAddress{{Node: local, Addresses: []string{"http://127.0.0.1:7419"}}, {Node: client.ID{2}, Addresses: []string{"http://127.0.0.1:7420"}}}}
			image, err := buildPlacement([]client.MapPatch{patch})
			if err != nil {
				t.Fatal(err)
			}
			s.placement.Store(image)
			if mode == "incomplete-control" {
				s.control.ledger = nil
			}
			used, exact, err := b.pinnedLogicalUsageReady()
			switch mode {
			case "foreign":
				if err != nil || !exact || used != 0 {
					t.Fatal(used, exact, err)
				}
			case "local", "incomplete-control":
				if err != nil || exact {
					t.Fatalf("unknown/inherited local state became exact: %d %v %v", used, exact, err)
				}
			case "missing-local-replica":
				if err == nil || statusOf(err) != 503 {
					t.Fatal("missing local owner ignored", used, exact, err)
				}
			}
			if b.usage.reservedGrowth != 200 {
				t.Fatal("proof erased pending growth")
			}
			if b.usage.valid || b.usage.backgroundScheduled || b.usage.bootstrapActive {
				t.Fatal("raw proof published scalar or scheduled census")
			}
		})
	}
}
