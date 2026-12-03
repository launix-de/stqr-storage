// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"testing"
)

func pendingCapacityStats(t *testing.T, v *Volume) Stats {
	t.Helper()
	before := v.IOStats()
	s := v.Stats()
	fast, _, err := v.TryCapacityStats()
	if err != nil {
		t.Fatal(err)
	}
	if s.AdmissionFreePhysical != fast.AdmissionFreePhysical || s.InFlightReservedPhysical != fast.InFlightReservedPhysical || s.AdmissionFreePhysical != v.AdmissionFreePhysical() {
		t.Fatal("inconsistent capacity projections", s, fast)
	}
	if s.AdmissionFreePhysical+s.GuaranteedRemainingPhysical+s.InFlightReservedPhysical+s.AllocatedPhysical+s.OperatingReservePhysical != s.CapacityPhysical {
		t.Fatal("pending bytes missing or counted twice", s)
	}
	if v.IOStats() != before {
		t.Fatal("capacity observation performed storage I/O")
	}
	return s
}

func TestNativePendingCommonCapacityAndAbort(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	before := pendingCapacityStats(t, v)
	first, err := v.BeginPayload(testKey(801), PayloadPut, 0, 8192, Options{Accepted: true}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Abort()
	body, err := v.BeginBody(testKey(802), 16384, 100, Options{Accepted: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Abort()
	if v.ImportReservedPhysical() != 0 {
		t.Fatal("ordinary private payload became an import reserve")
	}
	pending := first.region.n + body.region.n
	s := pendingCapacityStats(t, v)
	if s.AdmissionFreePhysical != before.AdmissionFreePhysical-pending || s.InFlightReservedPhysical != pending || s.AllocatedPhysical != before.AllocatedPhysical || s.LogicalBytes != 0 {
		t.Fatal("unpublished final addresses were advertised as free", pending, s, before)
	}
	// New guarantees/imports cannot claim bytes already promised to uploads.
	if err := v.SetGuaranteedReserve(before.AdmissionFreePhysical); !errors.Is(err, ErrFull) {
		t.Fatal("guarantee stole admitted payload capacity", err)
	}
	if err := v.SetInFlightReserve(before.AdmissionFreePhysical); !errors.Is(err, ErrFull) {
		t.Fatal("import stole admitted payload capacity", err)
	}
	first.Abort()
	body.Abort()
	s = pendingCapacityStats(t, v)
	if s.AdmissionFreePhysical != before.AdmissionFreePhysical || s.InFlightReservedPhysical != 0 {
		t.Fatal("abort leaked physical reservation", s)
	}
}

func TestNativePendingPublicationTransfersCapacityOnce(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	before := v.IOStats()
	key := testKey(803)
	data := bytes.Repeat([]byte("x"), 8192)
	r, err := v.BeginPayload(key, PayloadPut, 0, uint64(len(data)), Options{Accepted: true}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Abort()
	if err := r.WriteFrom(bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Publish(nil); err != nil {
		t.Fatal(err)
	}
	s := pendingCapacityStats(t, v)
	if s.InFlightReservedPhysical != 0 || s.LogicalBytes != uint64(len(data)) {
		t.Fatal("adoption retained private capacity", s)
	}
	mustGet(t, v, key, data)
	r.Abort()
	if got := pendingCapacityStats(t, v); got.AdmissionFreePhysical != s.AdmissionFreePhysical || got.AllocatedPhysical != s.AllocatedPhysical {
		t.Fatal("closing adopted lease freed live object", s, got)
	}
	if v.IOStats().SyncOps != before.SyncOps {
		t.Fatal("pending capacity triggered implicit Sync")
	}
}

func TestNativePendingProtectedAllowancesAreNotDoubleCounted(t *testing.T) {
	for _, kind := range []string{"guaranteed", "import"} {
		t.Run(kind, func(t *testing.T) {
			v, _ := memoryVolume(t, 4<<20)
			initial := v.AdmissionFreePhysical()
			opt := Options{Accepted: true}
			if kind == "guaranteed" {
				if err := v.SetGuaranteedReserve(initial); err != nil {
					t.Fatal(err)
				}
				opt.GuaranteedAllowance = 8192
			} else {
				if err := v.SetInFlightReserve(initial); err != nil {
					t.Fatal(err)
				}
				opt.InFlightAllowance = 8192
			}
			before := pendingCapacityStats(t, v)
			r, err := v.BeginPayload(testKey(804), PayloadPut, 0, 8192, opt, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Abort()
			s := pendingCapacityStats(t, v)
			if s.AdmissionFreePhysical != 0 || s.InFlightReservedPhysical != before.InFlightReservedPhysical || s.GuaranteedRemainingPhysical != before.GuaranteedRemainingPhysical {
				t.Fatal("protected native claim counted twice", before, s)
			}
			stranger := testKey(805)
			stranger.Bucket[2] = 9
			if other, err := v.BeginPayload(stranger, PayloadPut, 0, 8192, Options{Accepted: true}, nil, nil); !errors.Is(err, ErrFull) {
				if other != nil {
					other.Abort()
				}
				t.Fatal("unrelated writer spent protected bytes", err)
			}
			// Abort/control may lower the public reserve before closing its payload.
			// Its still-live lease must retain exactly those bytes until Close.
			if kind == "guaranteed" {
				if err := v.SetGuaranteedReserve(0); err != nil {
					t.Fatal(err)
				}
			} else if err := v.SetInFlightReserve(0); err != nil {
				t.Fatal(err)
			}
			s = pendingCapacityStats(t, v)
			if v.ImportReservedPhysical() != 0 {
				t.Fatal("retired import reserve remained in control accounting")
			}
			if s.AdmissionFreePhysical != initial-8192 || s.InFlightReservedPhysical != 8192 || s.GuaranteedRemainingPhysical != 0 {
				t.Fatal("reserve retirement lost live private claim", s)
			}
			if kind == "guaranteed" {
				if err := v.SetInFlightReserve(initial); !errors.Is(err, ErrFull) {
					t.Fatal("new import stole retiring guarantee claim", err)
				}
			} else if err := v.SetGuaranteedReserve(initial); !errors.Is(err, ErrFull) {
				t.Fatal("new guarantee stole retiring import claim", err)
			}
			r.Abort()
			s = pendingCapacityStats(t, v)
			if s.AdmissionFreePhysical != initial || s.InFlightReservedPhysical != 0 {
				t.Fatal("retired protected claim leaked after abort", s)
			}
		})
	}
}

func TestNativePendingMixedFundingProjection(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	initial := v.AdmissionFreePhysical()
	if err := v.SetGuaranteedReserve(initial - 8192); err != nil {
		t.Fatal(err)
	}
	if err := v.SetInFlightReserve(4096); err != nil {
		t.Fatal(err)
	}
	r, err := v.BeginPayload(testKey(806), PayloadPut, 0, 12288, Options{Accepted: true, GuaranteedAllowance: 4096, InFlightAllowance: 4096}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Abort()
	pending := v.nativeReserve.snapshot()
	if pending.common != 4096 || pending.inFlight != 4096 || pending.guaranteed != 4096 {
		t.Fatal("incorrect funding provenance", pending)
	}
	s := pendingCapacityStats(t, v)
	if s.AdmissionFreePhysical != 0 || s.InFlightReservedPhysical != 8192 || v.ImportReservedPhysical() != 4096 || s.GuaranteedRemainingPhysical != initial-8192 {
		t.Fatal("mixed funding counted twice", s)
	}
	r.Abort()
	s = pendingCapacityStats(t, v)
	if s.AdmissionFreePhysical != 4096 || s.InFlightReservedPhysical != 4096 {
		t.Fatal("mixed abort changed public protected reserves", s)
	}
}
