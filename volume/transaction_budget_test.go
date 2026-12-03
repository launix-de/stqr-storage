// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"testing"

	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

func TestPrivateTransactionImagesReserveBeforeAllocationAndReleaseOnAbort(t *testing.T) {
	v, err := New(t.TempDir()+"/volume", 16<<20, SSD)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	pool := memorybudget.New(16 << 20)
	if err = v.SetMemoryBudget(pool); err != nil {
		t.Fatal(err)
	}
	before, _ := pool.Usage()
	v.mu.Lock()
	tx := v.transaction()
	if err = tx.patch(dataStart, []byte("private")); err != nil {
		v.mu.Unlock()
		t.Fatal(err)
	}
	held, _ := pool.Usage()
	if held < before+PageSize {
		v.mu.Unlock()
		t.Fatal("private image is not charged", before, held)
	}
	tx.close()
	v.mu.Unlock()
	after, _ := pool.Usage()
	if after != before {
		t.Fatal("aborted transaction leaked credit", before, after)
	}
	pool.SetLimit(before + PageSize - 1)
	v.mu.Lock()
	generation := v.sb.Generation
	tx = v.transaction()
	node, e := v.node(v.sb.ObjectRoot)
	if e != nil {
		v.mu.Unlock()
		t.Fatal(e)
	}
	tx.putNode(v.sb.ObjectRoot, node)
	if len(tx.pages) != 0 {
		v.mu.Unlock()
		t.Fatal("metadata image allocated before budget admission")
	}
	err = tx.commit(true)
	tx.close()
	if v.sb.Generation != generation {
		v.mu.Unlock()
		t.Fatal("rejected image published")
	}
	v.mu.Unlock()
	if !errors.Is(err, ErrWritebackPressure) {
		t.Fatal("pressure misclassified", err)
	}
}
