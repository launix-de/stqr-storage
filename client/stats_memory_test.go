// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"encoding/binary"
	"errors"
	"reflect"
	"runtime"
	"sync"
	"testing"

	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

type statsMemoryBudget struct {
	pool        *memorybudget.Pool
	mu          sync.Mutex
	peak        uint64
	calls, deny int
}

func newStatsMemoryBudget(limit uint64) *statsMemoryBudget {
	return &statsMemoryBudget{pool: memorybudget.New(limit)}
}
func (b *statsMemoryBudget) reserve(n uint64) (func(), error) {
	b.calls++
	if b.deny != 0 && b.calls == b.deny {
		return nil, ErrWouldBlock
	}
	credit, ok := b.pool.TryReserve(nil, n)
	if !ok {
		return nil, ErrWouldBlock
	}
	used, _ := b.pool.Usage()
	b.mu.Lock()
	b.peak = max(b.peak, used)
	b.mu.Unlock()
	return credit.Release, nil
}
func TestStatsMemoryCompletedImageOutlivesAssemblerAndGC(t *testing.T) {
	budget := newStatsMemoryBudget(32 << 10)
	a := NewOwnedStatsAssembler(1, budget.reserve)
	want := statsFixture(1)
	var image *OwnedStatsSnapshot
	for _, part := range snapshotParts(want, 100) {
		next, err := a.AddOwned(part)
		if err != nil {
			a.Close()
			t.Fatal(err)
		}
		if next != nil {
			image = next
		}
	}
	if image == nil || !reflect.DeepEqual(image.Snapshot, want) {
		t.Fatal("decoded ownership changed stats")
	}
	a.Close()
	a.Close()
	used, _ := budget.pool.Usage()
	if used == 0 {
		t.Fatal("assembler close refunded completed image")
	}
	volumes := image.Snapshot.Volumes
	runtime.GC()
	if after, _ := budget.pool.Usage(); after != used {
		t.Fatal("GC refunded borrowed decoded strings")
	}
	if volumes[0].Path != want.Volumes[0].Path {
		t.Fatal("decoded path changed")
	}
	var workers sync.WaitGroup
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() { defer workers.Done(); image.Close() }()
	}
	workers.Wait()
	if used, _ := budget.pool.Usage(); used != 0 {
		t.Fatal("completed image cleanup leaked", used)
	}
	runtime.KeepAlive(volumes)
}
func TestStatsMemoryPreflightRejectsAmplificationBeforeReservation(t *testing.T) {
	raw := EncodeStats(statsFixture(1))
	// The first vector starts after the fixed492-byte header. Claim65536 rows
	// without providing their minimum wire bytes: reject before make/decode.
	bad := append([]byte(nil), raw[:492]...)
	bad = binary.AppendUvarint(bad, 65536)
	budget := newStatsMemoryBudget(16 << 10)
	if image, err := DecodeStatsOwned(bad, budget.reserve); !errors.Is(err, ErrProtocol) {
		if image != nil {
			image.Close()
		}
		t.Fatal(err)
	}
	if budget.calls != 0 {
		t.Fatal("malformed count reached allocator", budget.calls)
	}
	raw[0] = 0
	if image, err := DecodeStatsOwned(raw, budget.reserve); !errors.Is(err, ErrProtocol) {
		if image != nil {
			image.Close()
		}
		t.Fatal("invalid schema accepted", err)
	}
	if used, _ := budget.pool.Usage(); used != 0 {
		t.Fatal("semantic decode error leaked admitted vectors", used)
	}
}
func TestStatsMemoryJoinAndDecodePressureReleaseAssembly(t *testing.T) {
	for _, deny := range []int{4, 5} {
		t.Run(string(rune('0'+deny)), func(t *testing.T) {
			budget := newStatsMemoryBudget(32 << 10)
			budget.deny = deny
			a := NewOwnedStatsAssembler(1, budget.reserve)
			part := snapshotParts(statsFixture(1), 1<<20)[0]
			if image, err := a.AddOwned(part); !errors.Is(err, ErrWouldBlock) {
				if image != nil {
					image.Close()
				}
				a.Close()
				t.Fatal("pressure not returned", deny, err)
			}
			if a.used != 0 {
				a.Close()
				t.Fatal("failed join/decode retained raw chunks")
			}
			a.Close()
			if used, _ := budget.pool.Usage(); used != 0 {
				t.Fatal("pressure leaked ownership", used)
			}
		})
	}
}
func TestStatsMemoryMalformedSupersessionForgetAndClose(t *testing.T) {
	budget := newStatsMemoryBudget(32 << 10)
	a := NewOwnedStatsAssembler(2, budget.reserve)
	snapshot := statsFixture(1)
	parts := snapshotParts(snapshot, 100)
	if _, err := a.AddOwned(parts[0]); err != nil {
		t.Fatal(err)
	}
	before, _ := budget.pool.Usage()
	snapshot.Sequence++
	newParts := snapshotParts(snapshot, 100)
	if _, err := a.AddOwned(newParts[0]); err != nil {
		t.Fatal(err)
	}
	if used, _ := budget.pool.Usage(); used != before {
		t.Fatal("supersession retained old chunks", before, used)
	}
	conflict := newParts[0]
	conflict.Data = append([]byte(nil), conflict.Data...)
	conflict.Data[0] ^= 1
	if _, err := a.AddOwned(conflict); !errors.Is(err, ErrProtocol) {
		t.Fatal("conflicting duplicate accepted", err)
	}
	if a.used != 0 {
		t.Fatal("malformed sequence retained chunk payload")
	}
	a.Forget(snapshot.Node)
	a.Forget(snapshot.Node)
	a.Close()
	if used, _ := budget.pool.Usage(); used != 0 {
		t.Fatal("forget/close leaked", used)
	}
}
func TestStatsMemoryIndependentDecodedOwnerAndSequenceSuppression(t *testing.T) {
	assembly, result := newStatsMemoryBudget(32<<10), newStatsMemoryBudget(32<<10)
	a := NewOwnedStatsAssembler(1, assembly.reserve, result.reserve)
	parts := snapshotParts(statsFixture(1), 100)
	var image *OwnedStatsSnapshot
	for _, part := range parts {
		next, err := a.AddOwned(part)
		if err != nil {
			a.Close()
			t.Fatal(err)
		}
		if next != nil {
			image = next
		}
	}
	if image == nil {
		t.Fatal("no image")
	}
	calls := assembly.calls
	if duplicate, err := a.AddOwned(parts[0]); err != nil || duplicate != nil {
		t.Fatal("completed duplicate was decoded again", err)
	}
	older := parts[0]
	older.Sequence--
	if duplicate, err := a.AddOwned(older); err != nil || duplicate != nil {
		t.Fatal("sequence replay was not ignored", err)
	}
	if assembly.calls != calls {
		t.Fatal("replay allocated memory")
	}
	a.Close()
	if used, _ := assembly.pool.Usage(); used != 0 {
		t.Fatal("assembly scope leaked", used)
	}
	if used, _ := result.pool.Usage(); used == 0 {
		t.Fatal("disconnect released offline cache owner")
	}
	image.Close()
	if used, _ := result.pool.Usage(); used != 0 {
		t.Fatal("decoded cache owner leaked", used)
	}
}

func TestStatsMemoryNilOptionalResultHookKeepsPaidOwnership(t *testing.T) {
	budget := newStatsMemoryBudget(32 << 10)
	a := NewOwnedStatsAssembler(1, budget.reserve, nil)
	image, err := a.AddOwned(snapshotParts(statsFixture(1), 1<<20)[0])
	if err != nil || image == nil {
		a.Close()
		t.Fatal(err)
	}
	a.Close()
	if used, _ := budget.pool.Usage(); used == 0 {
		t.Fatal("nil optional result hook bypassed decoded ownership")
	}
	image.Close()
	if used, _ := budget.pool.Usage(); used != 0 {
		t.Fatal("optional hook cleanup leaked", used)
	}
}
