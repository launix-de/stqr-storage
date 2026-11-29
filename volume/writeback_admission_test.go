// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestOptionalWritebackPredictiveNearFullAdmission(t *testing.T) {
	for _, kind := range []string{"PUT", "CAS", "APPEND"} {
		t.Run(kind, func(t *testing.T) {
			accepted, rejected, witnessRejected := 0, 0, 0
			for slack := 256 << 10; slack >= 48<<10; slack -= 8 << 10 {
				d := &writebackTestIO{crashIO: newCrash(4 << 20)}
				v, e := Format(d, FormatOptions{Class: SSD})
				if e != nil {
					t.Fatal(e)
				}
				cfg := AccountingOptions{CachePath: t.TempDir() + "/counters"}
				if ready, e := v.ConfigureAccounting(cfg); e != nil || !ready {
					t.Fatal(ready, e)
				}
				old := []byte("before")
				if _, e = testPut(v, testKey(1), old, Options{}); e != nil {
					t.Fatal(e)
				}
				before := v.Header()
				stats := v.Stats()
				totals := accountingUsage(t, v)
				syncs := d.syncs
				payload := bytes.Repeat([]byte{0xa7}, (4<<20)-slack)
				switch kind {
				case "PUT":
					_, e = testPut(v, testKey(2), payload, Options{Accepted: true})
				case "CAS":
					_, e = testCAS(v, testKey(1), uint64(len(old)), make([]byte, len(payload)), payload, Options{Accepted: true})
				case "APPEND":
					_, e = testAppend(v, testKey(1), payload, Options{Accepted: true})
				}
				if d.syncs != syncs {
					t.Fatal("admission synced", slack)
				}
				if e != nil {
					if !errors.Is(e, ErrFull) {
						t.Fatal("capacity rejection must map507", slack, e)
					}
					rejected++
					if strings.Contains(e.Error(), "writeback reservation") {
						witnessRejected++
					}
					afterStats := v.Stats()
					afterStats.IO = stats.IO
					if v.Header() != before || afterStats != stats || !reflect.DeepEqual(accountingUsage(t, v), totals) {
						t.Fatalf("failed admission published metadata/quota slack=%d err=%v headerBefore=%+v headerAfter=%+v statsBefore=%+v statsAfter=%+v totalsBefore=%+v totalsAfter=%+v", slack, e, before, v.Header(), stats, v.Stats(), totals, accountingUsage(t, v))
					}
					mustGet(t, v, testKey(1), old)
					if kind == "PUT" {
						if _, _, err := testGet(v, testKey(2)); !errors.Is(err, ErrNotFound) {
							t.Fatal("rejected PUT ghost", err)
						}
					}
				} else {
					accepted++
				}
				fact, closeErr := v.CloseWithWritebackToken(ID{byte(slack >> 10)})
				if closeErr != nil || !fact.Complete {
					t.Fatal("admitted cut cannot Close", kind, slack, e, closeErr)
				}
				if d.syncs != syncs {
					t.Fatal("Close synced", slack)
				}
				r, err := Open(d, OpenOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if got, ok := r.RestoredWritebackFact(); !ok || got != fact {
					t.Fatal("admitted cut cannot reopen", kind, slack)
				}
				if e != nil {
					mustGet(t, r, testKey(1), old)
				} else if kind == "PUT" {
					mustGet(t, r, testKey(2), payload)
				} else {
					mustGet(t, r, testKey(1), append(bytes.Clone(old), payload...))
				}
			}
			if accepted == 0 || rejected == 0 || witnessRejected == 0 {
				t.Fatal("missing capacity controls", accepted, rejected, witnessRejected)
			}
			t.Logf("admitted=%d rejected507=%d predictiveWitness507=%d", accepted, rejected, witnessRejected)
		})
	}
}

func TestOptionalWritebackNearFullDeleteKeepsReservedWitness(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = testPut(v, testKey(1), []byte("confirmed old"), Options{}); e != nil {
		t.Fatal(e)
	}
	payload := bytes.Repeat([]byte{0xac}, (4<<20)-(192<<10))
	if _, e = testPut(v, testKey(2), payload, Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	syncs := d.syncs
	if e = testDelete(v, testKey(1), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	if e = testDelete(v, testKey(2), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	fact, e := v.CloseWithWritebackToken(ID{4})
	if e != nil || !fact.Complete || d.syncs != syncs {
		t.Fatal("DELETE lost witness", fact, e)
	}
	r, e := Open(d, OpenOptions{})
	if e != nil {
		t.Fatal(e)
	}
	for _, k := range []Key{testKey(1), testKey(2)} {
		if _, _, e = testGet(r, k); !errors.Is(e, ErrNotFound) {
			t.Fatal("deleted data returned", e)
		}
	}
}

type writebackGrowthStamp int

func (writebackGrowthStamp) OwnershipCheckpointKey() [32]byte { return [32]byte{7} }
func (n writebackGrowthStamp) AccountingRanges() []AccountingRange {
	out := []AccountingRange{{Bucket: testKey(1).Bucket}}
	for i := 0; i < int(n); i++ {
		r := AccountingRange{Bucket: ID{2}, PrefixBits: 16}
		r.Start[0] = byte(i >> 8)
		r.Start[1] = byte(i)
		out = append(out, r)
	}
	return out
}

func TestOptionalWritebackPredicateGrowthReservesBeforePublish(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	cfg := AccountingOptions{CachePath: t.TempDir() + "/counters", Stamp: writebackGrowthStamp(0)}
	if ready, e := v.ConfigureAccounting(cfg); e != nil || !ready {
		t.Fatal(ready, e)
	}
	if _, e = testPut(v, testKey(1), []byte("confirmed"), Options{}); e != nil {
		t.Fatal(e)
	}
	payload := bytes.Repeat([]byte{0x45}, (4<<20)-(192<<10))
	if _, e = testPut(v, testKey(2), payload, Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	cfg.Stamp = writebackGrowthStamp(50)
	if ready, e := v.ConfigureAccounting(cfg); e != nil || !ready {
		t.Fatal("small predicate growth", ready, e)
	}
	beforeHeader, beforeStats, beforeTotals := v.Header(), v.Stats(), accountingUsage(t, v)
	rows := len(v.rangeAccounting.rows)
	stamp := v.ownerStamp
	cfg.Stamp = writebackGrowthStamp(2000)
	if _, e = v.ConfigureAccounting(cfg); !errors.Is(e, ErrFull) {
		t.Fatal("large predicate must reject507beforepublication", e)
	}
	after := v.Stats()
	after.IO = beforeStats.IO
	if v.Header() != beforeHeader || after != beforeStats || !reflect.DeepEqual(accountingUsage(t, v), beforeTotals) || v.ownerStamp != stamp || len(v.rangeAccounting.rows) != rows || !v.AccountingReady() {
		t.Fatal("failed predicate changed quota/config/counters")
	}
	syncs := d.syncs
	fact, e := v.CloseWithWritebackToken(ID{9})
	if e != nil || !fact.Complete || d.syncs != syncs {
		t.Fatal("accepted tail lost witness after config", fact, e)
	}
	r, e := Open(d, OpenOptions{})
	if e != nil {
		t.Fatal(e)
	}
	cfg.Stamp = writebackGrowthStamp(50)
	beforeIO := r.IOStats()
	if ready, e := r.ConfigureAccounting(cfg); e != nil || !ready {
		t.Fatal("predicate counters require census", ready, e)
	}
	if r.IOStats() != beforeIO || !reflect.DeepEqual(accountingUsage(t, r), beforeTotals) {
		t.Fatal("predicate recovery scanned or invented counters")
	}
	mustGet(t, r, testKey(2), payload)
}

func TestOptionalWritebackColdAccountingCannotStealAdmittedWitness(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	payload := bytes.Repeat([]byte{0xab}, (4<<20)-(192<<10))
	if _, e = testPut(v, testKey(1), payload, Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	if ready, e := v.ConfigureAccounting(AccountingOptions{CachePath: t.TempDir() + "/c", Stamp: writebackGrowthStamp(2000)}); e != nil || ready {
		t.Fatal("cold bootstrap fixture", ready, e)
	}
	before := v.Header()
	syncs := d.syncs
	if e = v.WarmAccounting(context.Background()); !errors.Is(e, ErrFull) {
		t.Fatal("bootstrap must reserve before publishing", e)
	}
	if v.AccountingReady() || v.Header() != before || v.accounting != nil || v.owned != nil {
		t.Fatal("partial bootstrap became authoritative")
	}
	fact, e := v.CloseWithWritebackToken(ID{6})
	if e != nil || !fact.Complete || d.syncs != syncs {
		t.Fatal("bootstrap doomed admitted payload", fact, e)
	}
	r, e := Open(d, OpenOptions{})
	if e != nil {
		t.Fatal(e)
	}
	mustGet(t, r, testKey(1), payload)
}

func TestOptionalWritebackLiveUnknownPredicatePreservesKnownQuota(t *testing.T) {
	v, name, path, _ := accountingCacheFixture(t)
	if _, e := testPut(v, testKey(2030), []byte("accepted"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	before := accountingUsage(t, v)
	key, stamp := v.accountOwnerKey, v.ownerStamp
	if _, e := v.ConfigureAccounting(AccountingOptions{CachePath: path, Stamp: cacheOwnershipStamp(99), Include: cacheInclude}); !errors.Is(e, ErrRangeAccountingUnknown) {
		t.Fatal("unknown live predicate requires census", e)
	}
	if !v.AccountingReady() || v.accountOwnerKey != key || v.ownerStamp != stamp || !reflect.DeepEqual(accountingUsage(t, v), before) {
		t.Fatal("known quota/predicate was discarded")
	}
	if e := v.Close(); e != nil {
		t.Fatal(e)
	}
	v = reopenAccountingFile(t, name)
	defer v.Close()
	mustGet(t, v, testKey(2030), []byte("accepted"))
}

func TestOptionalWritebackUnknownObservationCannotBreakAdmittedCut(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	cfg := AccountingOptions{CachePath: t.TempDir() + "/c"}
	if ready, e := v.ConfigureAccounting(cfg); e != nil || !ready {
		t.Fatal(ready, e)
	}
	if v.rangeAccounting == nil {
		t.Fatal("empty bootstrap didnot initializeexactroottracking")
	}
	if _, e = testPut(v, testKey(1), []byte("accepted"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	token, e := v.ObserveAccountingRange(AccountingRange{Bucket: testKey(1).Bucket, PrefixBits: 16})
	if e != nil {
		t.Fatal(e)
	}
	if _, known, e := v.QueryAccountingRange(token.Range); e != nil || known {
		t.Fatal("unknownchildbecamezero", known, e)
	}
	before := accountingUsage(t, v)
	syncs := d.syncs
	if e = v.WarmAccounting(context.Background()); e != nil {
		t.Fatal(e)
	}
	if !reflect.DeepEqual(accountingUsage(t, v), before) || d.syncs != syncs {
		t.Fatal("explicitcoveragebootstrapchangedquotaorsynced")
	}
	if totals, known, e := v.QueryAccountingRange(token.Range); e != nil || !known || totals.Ordinary.Logical != 8 {
		t.Fatal("explicitWarmdidnotcollectregisteredchild", totals, known, e)
	}
	if e = v.ReleaseAccountingRange(token); e != nil {
		t.Fatal("bootstrapinvalidatedobservationlease", e)
	}
	if _, e = testPut(v, testKey(2), []byte("data I/O stays healthy"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	fact, e := v.CloseWithWritebackToken(ID{7})
	if e != nil || !fact.Complete {
		t.Fatal(fact, e)
	}
	reopened, e := Open(d, OpenOptions{})
	if e != nil {
		t.Fatal(e)
	}
	mustGet(t, reopened, testKey(1), []byte("accepted"))
	mustGet(t, reopened, testKey(2), []byte("data I/O stays healthy"))
}

func TestOptionalWritebackExactReservationFitsWhenDoublingExceedsGuaranteeBudget(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	if e = v.SetGuaranteedReserve(v.Header().FreeBytes - 12*PageSize); e != nil {
		t.Fatal(e)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if e = v.beginDeferred(); e != nil {
		t.Fatal(e)
	}
	previous := v.deferred.journal.n
	t0 := v.transaction()
	defer t0.close()
	before := v.ioStatsLocked()
	// This prospective tail needs eleven WAL pages. The ordinary doubling policy
	// asks for sixteen; guaranteed capacity leaves exactly twelve available.
	if e = v.deferred.reserveAcceptedWitness(t0, 900, 1, 0, v.guaranteed); e != nil {
		t.Fatal("exact arena fits but doubling falsely rejected", e)
	}
	if v.deferred.journal.n <= previous || v.deferred.journal.n > 12*PageSize {
		t.Fatal("reservation ignored exact budget", v.deferred.journal)
	}
	if after := v.ioStatsLocked(); after.WriteOps != before.WriteOps || after.SyncOps != before.SyncOps {
		t.Fatal("reservation wrote or synced")
	}
}

func TestOptionalWritebackLegacyQuotaCacheKeepsUnknownRangesAdvisory(t *testing.T) {
	for _, pending := range []bool{false, true} {
		t.Run(map[bool]string{false: "no-tail", true: "pending-tail"}[pending], func(t *testing.T) {
			d := &writebackTestIO{crashIO: newCrash(4 << 20)}
			v, e := Format(d, FormatOptions{Class: SSD})
			if e != nil {
				t.Fatal(e)
			}
			cfg := AccountingOptions{CachePath: t.TempDir() + "/c", Stamp: writebackGrowthStamp(4)}
			if ready, e := v.ConfigureAccounting(cfg); e != nil || !ready {
				t.Fatal(ready, e)
			}
			if _, e = testPut(v, testKey(1), []byte("confirmed"), Options{}); e != nil {
				t.Fatal(e)
			}
			if pending {
				if _, e = testPut(v, testKey(2), []byte("accepted"), Options{Accepted: true}); e != nil {
					t.Fatal(e)
				}
			}
			want := accountingUsage(t, v)
			// Model the existing AC01 writer: its exact All/Owned/predicate has no
			// representable ordinary/imported range split. All payload stays unchanged.
			v.rangeAccounting = nil
			token, e := v.ObserveAccountingRange(AccountingRange{Bucket: testKey(1).Bucket, PrefixBits: 16})
			if e != nil {
				t.Fatal("unknown registration rejected", e)
			}
			if e = v.ReleaseAccountingRange(token); e != nil {
				t.Fatal(e)
			}
			syncs := d.syncs
			fact, e := v.CloseWithWritebackToken(ID{1})
			if e != nil || !fact.Complete || d.syncs != syncs {
				t.Fatal("advisory range poisoned cut", fact, e)
			}
			v, e = Open(d, OpenOptions{})
			if e != nil {
				t.Fatal(e)
			}
			if string(v.writebackAccounting[:8]) != "STQRAC01" {
				t.Fatal("unrepresentable split was not AC01fallback")
			}
			ioBefore := v.IOStats()
			if ready, e := v.ConfigureAccounting(cfg); e != nil || !ready {
				t.Fatal("exact quota cache treated as cold", ready, e)
			}
			if !reflect.DeepEqual(accountingUsage(t, v), want) || v.IOStats() != ioBefore {
				t.Fatal("quota became zero or startup read a census")
			}
			root := AccountingRange{Bucket: testKey(1).Bucket}
			if totals, known, e := v.QueryAccountingRange(root); e != nil || known || totals != (AccountingRangeTotals{}) {
				t.Fatal("unknown split became exact/zero", totals, known, e)
			}
			if _, e = testPut(v, testKey(3), []byte("ordinary accepted I/O"), Options{Accepted: true}); e != nil {
				t.Fatal("unknown telemetry poisoned data", e)
			}
			want = accountingUsage(t, v)
			if e = v.Close(); e != nil || d.syncs != syncs {
				t.Fatal("unknown telemetry poisoned nextClose", e)
			}
			v, e = Open(d, OpenOptions{})
			if e != nil {
				t.Fatal(e)
			}
			if ready, e := v.ConfigureAccounting(cfg); e != nil || !ready {
				t.Fatal(ready, e)
			}
			child := AccountingRange{Bucket: testKey(1).Bucket, PrefixBits: 16}
			observation, e := v.ObserveAccountingRange(child)
			if e != nil {
				t.Fatal(e)
			}
			before := d.reads
			if e = v.WarmAccounting(context.Background()); e != nil {
				t.Fatal("explicit existing bootstrap", e)
			}
			t.Logf("explicit bootstrap backend read bytes delta=%d (restored pages may already be in RAM)", d.reads-before)
			if d.syncs != syncs || !reflect.DeepEqual(accountingUsage(t, v), want) {
				t.Fatal("bootstrap didnotreadmetadata or changedquota/synced")
			}
			if totals, known, e := v.QueryAccountingRange(child); e != nil || !known || totals.Ordinary.Logical == 0 {
				t.Fatal("explicit bootstrap left coverageunknown", totals, known, e)
			}
			if e = v.ReleaseAccountingRange(observation); e != nil {
				t.Fatal("bootstrap invalidated observation", e)
			}
			mustGet(t, v, testKey(1), []byte("confirmed"))
			mustGet(t, v, testKey(3), []byte("ordinary accepted I/O"))
			if pending {
				mustGet(t, v, testKey(2), []byte("accepted"))
			}
		})
	}
}

func TestOptionalWritebackUnknownTelemetryBootstrapFailurePreservesExactQuota(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	cfg := AccountingOptions{CachePath: t.TempDir() + "/c", Stamp: writebackGrowthStamp(0)}
	if ready, e := v.ConfigureAccounting(cfg); e != nil || !ready {
		t.Fatal(ready, e)
	}
	payload := bytes.Repeat([]byte{0x81}, (4<<20)-(192<<10))
	if _, e = testPut(v, testKey(1), payload, Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	// Legacy All/Owned remains exact while the split is genuinely unavailable.
	v.rangeAccounting = nil
	cfg.Stamp = writebackGrowthStamp(2000)
	if ready, e := v.ConfigureAccounting(cfg); e != nil || !ready {
		t.Fatal("unknown telemetry became quota authority", ready, e)
	}
	quota := accountingUsage(t, v)
	header := v.Header()
	syncs := d.syncs
	if e = v.WarmAccounting(context.Background()); !errors.Is(e, ErrFull) {
		t.Fatal("known optional cache must reserve beforepublication", e)
	}
	if !v.AccountingReady() || !reflect.DeepEqual(accountingUsage(t, v), quota) || v.Header() != header || d.syncs != syncs {
		t.Fatal("failed explicit bootstrap poisoned exactquota")
	}
	fact, e := v.CloseWithWritebackToken(ID{7})
	if e != nil || !fact.Complete || d.syncs != syncs {
		t.Fatal("telemetry failure doomed accepted data", fact, e)
	}
	r, e := Open(d, OpenOptions{})
	if e != nil {
		t.Fatal(e)
	}
	if ready, e := r.ConfigureAccounting(cfg); e != nil || !ready {
		t.Fatal("AC01 quota not restored", ready, e)
	}
	if !reflect.DeepEqual(accountingUsage(t, r), quota) {
		t.Fatal("AC01 quota changed")
	}
	mustGet(t, r, testKey(1), payload)
	if _, known, e := r.QueryAccountingRange(AccountingRange{Bucket: testKey(1).Bucket}); e != nil || known {
		t.Fatal("unsupported split invented knownzero", known, e)
	}
}

func TestOptionalWritebackRejectedNewBucketsCannotConsumeAdmittedWitness(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	cfg := AccountingOptions{CachePath: t.TempDir() + "/counters"}
	if ready, e := v.ConfigureAccounting(cfg); e != nil || !ready {
		t.Fatal(ready, e)
	}
	payload := bytes.Repeat([]byte{55}, (4<<20)-(192<<10))
	if _, e = testPut(v, testKey(1), payload, Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	rows, known := len(v.rangeAccounting.rows), v.rangeAccounting.knownRows
	quota := accountingUsage(t, v)
	header := v.Header()
	arena := v.deferred.journal
	cfg.Admission = func(StorageChange) (uint64, error) { return 0, ErrFull }
	if ready, e := v.ConfigureAccounting(cfg); e != nil || !ready {
		t.Fatal(ready, e)
	}
	for i := 0; i < 2000; i++ {
		key := testKey(2)
		key.Bucket = testID(uint64(10000 + i))
		if _, e = testPut(v, key, []byte("rejected"), Options{Accepted: true}); !errors.Is(e, ErrFull) {
			t.Fatal(i, e)
		}
	}
	if len(v.rangeAccounting.rows) != rows || v.rangeAccounting.knownRows != known || v.Header() != header || v.deferred.journal != arena || !reflect.DeepEqual(accountingUsage(t, v), quota) {
		t.Fatal("rejected writes published speculative roots/quota/reservations")
	}
	syncs := d.syncs
	fact, e := v.CloseWithWritebackToken(ID{9})
	if e != nil || !fact.Complete || d.syncs != syncs {
		t.Fatal("rejected roots consumed admitted writeback", fact, e)
	}
	r, e := Open(d, OpenOptions{})
	if e != nil {
		t.Fatal(e)
	}
	mustGet(t, r, testKey(1), payload)
}

func TestOptionalWritebackProjectedRootBudgetIncludesUnpublishedKnownRows(t *testing.T) {
	d := &writebackTestIO{crashIO: newCrash(4 << 20)}
	v, e := Format(d, FormatOptions{Class: SSD})
	if e != nil {
		t.Fatal(e)
	}
	cfg := AccountingOptions{CachePath: t.TempDir() + "/counters"}
	if ready, e := v.ConfigureAccounting(cfg); e != nil || !ready {
		t.Fatal(ready, e)
	}
	// Use the exact serialized cut as an independent budget oracle.
	key := testKey(1)
	if _, e = testPut(v, key, []byte("first new bucket"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	// Compare a later new bucket's projected witness with the exact aggregate
	// encoding after publication. The predictive amount must cover its new root.
	beforeRows := len(v.rangeAccounting.rows)
	beforeKnown := v.rangeAccounting.knownRows
	nextKey := testKey(2)
	nextKey.Bucket = ID{9}
	if _, e = testPut(v, nextKey, []byte("next new bucket"), Options{Accepted: true}); e != nil {
		t.Fatal(e)
	}
	if len(v.rangeAccounting.rows) != beforeRows+1 || v.rangeAccounting.knownRows != beforeKnown+1 {
		t.Fatal("committed root not published exactly once")
	}
	_, encoded, e := v.encodeAccountingCheckpointCacheLocked()
	if e != nil {
		t.Fatal(e)
	}
	// A withheld root contributes one serialized range entry independently of the
	// two exact quota-map entries already present in the projected bucket maps.
	root := AccountingRange{Bucket: nextKey.Bucket}
	row := *v.rangeAccounting.rows[root]
	v.rangeAccounting.setKnown(v.rangeAccounting.rows[root], false)
	delete(v.rangeAccounting.rows, root)
	budget := v.projectedWritebackAccountingBytes(v.accounting, v.owned, accountingRangeProjection{root: row})
	if budget < uint64(len(encoded)) {
		t.Fatal("unpublished root missing from predictive witness", budget, len(encoded))
	}
}
