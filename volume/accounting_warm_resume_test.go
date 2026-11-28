// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestAccountingRecoveryResumesWithoutRecountingCompletedRecords(t *testing.T) {
	original, disk, want := startupAccountingFixture(t, 600)
	entries := 0
	if err := original.walkIndex(func(indexEntry) error { entries++; return nil }); err != nil {
		t.Fatal(err)
	}
	v, err := Open(disk, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	include := func(Key, bool) bool {
		calls++
		if calls == 300 {
			cancel()
		}
		return true
	}
	if ready, err := v.ConfigureAccounting(AccountingOptions{Include: include}); err != nil || ready {
		t.Fatal(ready, err)
	}
	before := v.IOStats()
	if err = v.WarmAccounting(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("controlled bootstrap did not cancel", err)
	}
	if v.AccountingReady() || v.accounting != nil || v.owned != nil || v.accountProgress == nil || !v.accountProgress.hasCursor || calls != 300 {
		t.Fatal("partial bootstrap was published or lost its cursor", calls)
	}
	if err = v.WarmAccounting(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls != entries {
		t.Fatal("resumed bootstrap recounted completed records", calls, entries)
	}
	got := accountingUsage(t, v)
	if !reflect.DeepEqual(got.All, want) || !reflect.DeepEqual(got.Owned, want) || !v.AccountingReady() || v.accountProgress != nil {
		t.Fatal("resumed counters differ from complete exact census")
	}
	if after := v.IOStats(); after.WriteOps != before.WriteOps || after.SyncOps != before.SyncOps {
		t.Fatal("bootstrap performed a write/fence", before, after)
	}
}
