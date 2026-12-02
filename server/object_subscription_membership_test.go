// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestObjectSubscriptionUsesOnlyGuardedMembershipNegatives(t *testing.T) {
	for _, mode := range []string{"known-negative", "unknown", "unguarded"} {
		t.Run(mode, func(t *testing.T) {
			s, b, _, other := membershipFixture(t)
			key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{1}}
			if other.MayContainObject(key) || other.MayContainPending(key) {
				t.Fatal("fixture lacks exact negative")
			}
			if mode == "unknown" {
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
			before := other.IOStats()
			hold := holdNativeMetadata(t, s, other)
			defer hold.Close()
			if mode == "unguarded" {
				// A negative hint without its live admission certificate is not authority,
				// even when its native index pages are hot and would produce zero disk IO.
				proof := b.membershipProof(b.storageDescription(), key, volume.ID{})
				_, _, _, err := b.selectVolumeProofTry(b.storageDescription(), key, volume.ID{}, false, proof)
				var wait *metadataAdmissionWait
				if !errors.As(err, &wait) || wait.volume != other {
					t.Fatalf("unguarded absence bypassed native admission: %T %v", err, err)
				}
				hold.Close()
			}
			type reply struct {
				sub *client.Subscription
				err error
			}
			result := make(chan reply, 1)
			finished := make(chan error, 1)
			go func() {
				sub, err := c.Subscribe(ctx, client.ObjectID(key.Object), client.SubscribeOptions{})
				result <- reply{sub, err}
				finished <- err
			}()
			if mode == "unknown" {
				waitForBlockedMetadataRequest(t, finished)
				hold.Close()
			}
			var sub *client.Subscription
			select {
			case got := <-result:
				if got.err != nil {
					t.Fatal(got.err)
				}
				sub = got.sub
			case <-ctx.Done():
				t.Fatal("subscription did not complete", ctx.Err())
			}
			defer sub.Close(ctx)
			hold.Close()
			after := other.IOStats()
			data, info, cursor, err := sub.Snapshot()
			if err != nil || string(data) != "seed" || info.Length != 4 || cursor == 0 {
				t.Fatal(string(data), info, cursor, err)
			}
			reads := after.ReadOps + after.ViewReadOps - before.ReadOps - before.ViewReadOps
			if mode == "known-negative" && reads != 0 {
				t.Fatalf("guarded negative read paused eligible volume %d times", reads)
			}
			if after.SyncOps != before.SyncOps {
				t.Fatal("Subscribe introduced Sync")
			}
		})
	}
}
