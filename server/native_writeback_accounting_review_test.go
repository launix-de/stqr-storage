// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/volume"
)

// A legacy authenticated bucket-quota cache is sufficient to serve ordinary IO.
// Missing per-range proofs must stay unknown; startup must not silently census
// every object merely because explicit WarmAccounting can repair those proofs.
func TestOptionalWritebackQuotaOnlyCacheStartupAvoidsCensus(t *testing.T) {
	path, bucket, object, _, _ := warmupFixture(t)
	s, err := Open(Options{ConfigPath: path, manualRanges: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err = s.WaitStorageReady(ctx); err != nil {
		s.Close()
		t.Fatal(err)
	}
	// Keep one independent descriptor cold even after proving that ordinary
	// reads work before the missing range proof is bootstrapped.
	stores := s.quotaVolumes()
	if len(stores) != 1 {
		s.Close()
		t.Fatal("unexpected fixture volumes", len(stores))
	}
	h, err := stores[0].Open(true)
	if err != nil {
		s.Close()
		t.Fatal(err)
	}
	_, err = h.Put(volume.Key{Bucket: volume.ID(bucket), Object: volume.ObjectID{43}}, []byte("independent cold census record"), volume.Options{Accepted: true})
	h.Close()
	if err != nil {
		s.Close()
		t.Fatal(err)
	}
	totals := func(s *Server) (logical, physical, objects uint64) {
		for _, rows := range s.quotaUsage.Load().volumes {
			for _, r := range rows {
				if r.Bucket == volume.ID(bucket) {
					logical += r.Logical
					physical += r.Physical
					objects += r.Objects
				}
			}
		}
		return
	}
	wl, wp, wo := totals(s)
	if wl == 0 || wp == 0 || wo != 2 {
		s.Close()
		t.Fatal("fixture lacks exact nonempty quota", wl, wp, wo)
	}
	// Build a canonical legacy-sidecar fixture with an explicit test fence, not
	// reliance on ordinary Close or on an optional in-volume snapshot.
	canonicalWarmupFixture(t, s)

	dir := s.accountingDir
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	converted := 0
	for _, file := range files {
		p := filepath.Join(dir, file.Name())
		raw, e := os.ReadFile(p)
		if e != nil {
			t.Fatal(e)
		}
		if len(raw) < 136 || !bytes.Equal(raw[:8], []byte("STQRAC02")) {
			continue
		}
		n := binary.LittleEndian.Uint64(raw[88:96]) + binary.LittleEndian.Uint64(raw[96:104])
		end := uint64(104) + 56*n
		if end > uint64(len(raw)-32) {
			t.Fatal("malformed fixture cache")
		}
		next := bytes.Clone(raw[:end])
		copy(next, "STQRAC01")
		sum := sha256.Sum256(next)
		next = append(next, sum[:]...)
		if err = os.WriteFile(p, next, 0600); err != nil {
			t.Fatal(err)
		}
		converted++
	}
	if converted == 0 {
		t.Fatal("fixture did not produce a current aggregate cache")
	}
	var reads atomic.Uint64
	s, err = Open(Options{ConfigPath: path, manualRanges: true, wrapDataVolumeIO: func(v volume.VolumeIO) volume.VolumeIO { return &countCensusIO{VolumeIO: v, records: &reads} }})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.WaitStorageReady(ctx); err != nil {
		t.Fatal(err)
	}
	if reads.Load() != 0 {
		t.Fatal("quota-ready startup scanned canonical object records", reads.Load())
	}
	gl, gp, goj := totals(s)
	if gl != wl || gp != wp || goj != wo {
		t.Fatal("quota-only cache changed exact usage", gl, gp, goj, wl, wp, wo)
	}
	stores = s.quotaVolumes()
	if len(stores) != 1 {
		t.Fatal("unexpected fixture volumes", len(stores))
	}
	v := stores[0]
	if _, restored := v.RestoredWritebackFact(); restored {
		t.Fatal("legacy sidecar fixture unexpectedly restored an optional native cut")
	}
	root := volume.AccountingRange{Bucket: volume.ID(bucket)}
	if !v.AccountingReady() {
		t.Fatal("authenticated exact quota was advertised as cold")
	}
	if _, known, e := v.QueryAccountingRange(root); e != nil || known {
		t.Fatal("missing range coverage must be unknown", known, e)
	}
	h, err = v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	raw, _, err := h.Get(volume.Key{Bucket: volume.ID(bucket), Object: volume.ObjectID(object)})
	h.Close()
	if err != nil || string(raw) != "persistent warmup payload" {
		t.Fatal("ordinary read failed with quota-only proof", string(raw), err)
	}
	// The independent second object remains cold, so this positive control
	// observes actual canonical object-record reads rather than cache reuse of Get.
	before := reads.Load()
	ioBefore := v.IOStats()
	if err = v.WarmAccounting(ctx); err != nil {
		t.Fatal("explicit range bootstrap", err)
	}
	if reads.Load() <= before {
		t.Fatal("explicit WarmAccounting did not perform the required census")
	}
	ioAfter := v.IOStats()
	if ioAfter.WriteOps != ioBefore.WriteOps || ioAfter.SyncOps != ioBefore.SyncOps {
		t.Fatal("explicit accounting census wrote or synced the volume", ioBefore, ioAfter)
	}
	if _, known, e := v.QueryAccountingRange(root); e != nil || !known {
		t.Fatal("explicit bootstrap did not restore range proof", known, e)
	}
	gl, gp, goj = totals(s)
	if gl != wl || gp != wp || goj != wo {
		t.Fatal("explicit bootstrap changed exact quota", gl, gp, goj)
	}
}
