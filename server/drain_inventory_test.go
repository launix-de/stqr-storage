// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"fmt"
	"testing"

	"github.com/launix-de/stqr-storage/internal/stripelock"
)

func TestRemoveVolumeJournalSharesInventoryStripe(t *testing.T) {
	s := testServer(t)
	data := addTestVolume(t, s, "drain-source", "hdd", 8<<20)
	addTestVolume(t, s, "drain-target", "hdd", 8<<20)
	// Force the admin record onto the same process-wide stripe as the
	// inventory. Saving the running state must not recursively lock it.
	stripe := s.inventoryStripe()
	for i := 1; i <= 65536; i++ {
		id := fmt.Sprintf("%032x", i)
		key := systemKey("admin-op/" + id)
		if stripelock.Object(key.Bucket, key.Object) != stripe {
			continue
		}
		op, err := s.RemoveVolume(id, data.VolumeID)
		if err != nil || op.State != "running" || op.ID != id {
			t.Fatalf("remove returned %+v, %v", op, err)
		}
		return
	}
	t.Fatal("no colliding operation ID found")
}
