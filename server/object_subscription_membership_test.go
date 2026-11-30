// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestObjectSubscriptionUsesOnlyGuardedMembershipNegatives(t *testing.T) {
	for _, mode := range []string{"known-negative", "unknown", "admission-busy"} {
		t.Run(mode, func(t *testing.T) {
			s, b, _, other := membershipFixture(t)
			key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{1}}
			if other.MayContainObject(key) || other.MayContainPending(key) {
				t.Fatal("fixture lacks exact negative")
			}
			if mode == "unknown" {
				// A newly opened eligible store has no complete hint. Its absence must be
				// checked normally, never inferred from the warmed sibling's filter.
				other = replaceTestVolumeIO(t, s, "membership-b", func(dev volume.VolumeIO) volume.VolumeIO { return dev })
				if !other.MayContainObject(key) || !other.MayContainPending(key) {
					t.Fatal("new volume unexpectedly claims absence")
				}
			}
			host := httptest.NewServer(s.Handler())
			defer host.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			admin := s.cfg.Auth.BootstrapAdmin
			c, err := client.Dial(ctx, host.URL, admin.Username, admin.Password, client.ID(b.ID()), "fs")
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if mode == "admission-busy" {
				s.opMu.Lock()
				defer s.opMu.Unlock()
			}
			before := other.IOStats()
			sub, err := c.Subscribe(ctx, client.ObjectID(key.Object), client.SubscribeOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close(ctx)
			after := other.IOStats()
			data, info, cursor, err := sub.Snapshot()
			if err != nil || string(data) != "seed" || info.Length != 4 || cursor == 0 {
				t.Fatal(string(data), info, cursor, err)
			}
			reads := after.ReadOps + after.ViewReadOps - before.ReadOps - before.ViewReadOps
			if mode == "known-negative" && reads != 0 {
				t.Fatalf("known-negative eligible volume still read %d times", reads)
			}
			if mode != "known-negative" && reads == 0 {
				t.Fatal("unknown/unprotected absence skipped native validation")
			}
			if after.SyncOps != before.SyncOps {
				t.Fatal("Subscribe introduced Sync")
			}
		})
	}
}
