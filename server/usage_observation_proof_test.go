// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestUnboundUsageExcludesZeroOtherVolumesWithoutCensus(t *testing.T) {
	s, b, _, _, other := unboundLivenessFixture(t, 128)
	addReplicaDataVolume(t, s, "empty-c", "hdd", 4<<20)
	addReplicaDataVolume(t, s, "empty-d", "hdd", 4<<20)
	stores := s.quotaVolumes()
	if len(stores) != 4 {
		t.Fatal("fixture must have four data volumes", len(stores))
	}
	entries := s.placement.Load().bucketEntries(client.ID(b.ID()))
	if len(entries) != 1 || entries[0].PrefixBits != 0 || entries[0].Locations[0].Volume != (client.ID{}) {
		t.Fatal("fixture is not legacy unbound /0", entries)
	}
	b.usage.mu.Lock()
	b.usage.invalidate()
	b.usage.mu.Unlock()
	// Adding volumes starts legitimate asynchronous control-header work. Finish
	// that work and hold its actual scheduling boundary while measuring this
	// one RAM-only usage observation. Do not hide any storage I/O in the oracle.
	deadline := time.Now().Add(10 * time.Second)
	for {
		s.opMu.Lock()
		if s.authority.batch == nil && !s.authority.dirty.Load() && len(s.authority.staged) == 0 {
			break
		}
		s.opMu.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("volume authority did not quiesce before usage measurement")
		}
		runtime.Gosched()
	}
	func() {
		defer s.opMu.Unlock()
		before := make(map[*volume.Volume]volume.IOStats)
		for _, v := range stores {
			before[v] = v.IOStats()
		}
		raw, err := s.receiveBucketUsage(context.Background(), livenessUsageBody(s, b), s.control.ledger.node)
		if err != nil {
			t.Fatal("single populated candidate must be exact immediately", err)
		}
		d := client.Decoder{B: raw}
		if got := d.U64(); got != 4 || d.Done() != nil {
			t.Fatal("wrong maintained usage", got)
		}
		b.usage.mu.Lock()
		scheduled := b.usage.bootstrapActive || b.usage.backgroundScheduled
		b.usage.mu.Unlock()
		if scheduled {
			t.Fatal("zero-candidate proof scheduled a descriptor census")
		}
		for _, v := range stores {
			after := v.IOStats()
			prior := before[v]
			if testStorageReadOps(after) != testStorageReadOps(prior) || after.WriteOps != prior.WriteOps || after.SyncOps != prior.SyncOps {
				t.Fatal("usage observation touched storage", prior, after)
			}
		}
	}()
	// An ordinary zero-byte object still owns metadata. It cannot certify the
	// second disk as empty or allow summing potentially duplicate namespaces.
	h, err := other.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Put(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{17}}, nil, volume.Options{})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	b.usage.mu.Lock()
	b.usage.invalidate()
	b.usage.mu.Unlock()
	if _, err = b.observedLogicalUsageMode(false); statusOf(err) != 503 {
		t.Fatal("zero-byte record falsely proved empty candidate", err)
	}
}

func TestLogicalUsageObservationRejectsChangedCut(t *testing.T) {
	s, b, _, _, _ := unboundLivenessFixture(t, 128)
	s.opMu.Lock()
	defer s.opMu.Unlock()
	b.usage.mu.Lock()
	defer b.usage.mu.Unlock()
	capture := func() logicalUsageObservation {
		t.Helper()
		placement, revision := b.usageStamp()
		scope, err := b.currentLogicalUsageScope()
		if err != nil {
			t.Fatal(err)
		}
		return logicalUsageObservation{placement, revision, scope, b.usage.changeSerial, b.logicalCensusTopology()}
	}
	for _, change := range []string{"placement", "revision", "scope", "publication", "cohort"} {
		t.Run(change, func(t *testing.T) {
			b.usage.valid = false
			proof := capture()
			var restore func()
			switch change {
			case "placement":
				previous := s.placement.Load()
				replacement := *previous
				s.placement.Store(&replacement)
				restore = func() { s.placement.Store(previous) }
			case "revision":
				b.mu.Lock()
				previous := b.description.Revision
				b.description.Revision++
				b.mu.Unlock()
				restore = func() { b.mu.Lock(); b.description.Revision = previous; b.mu.Unlock() }
			case "scope":
				b.mu.Lock()
				previous := b.description.Policy.StorageStrategy
				b.description.Policy.StorageStrategy = "ssd"
				b.mu.Unlock()
				restore = func() { b.mu.Lock(); b.description.Policy.StorageStrategy = previous; b.mu.Unlock() }
			case "publication":
				b.usage.changeSerial++
				restore = func() {}
			case "cohort":
				s.mu.Lock()
				s.cfg.Generation++
				s.mu.Unlock()
				restore = func() { s.mu.Lock(); s.cfg.Generation--; s.mu.Unlock() }
			}
			defer restore()
			// This is the exact publication boundary after aggregate sampling. Each
			// edit deterministically occurs after capture and before installation.
			got, err := b.publishLogicalUsageObservationLocked(proof, 999)
			if statusOf(err) != 503 || got != 0 || b.usage.valid {
				t.Fatal("stale aggregate published", got, err, b.usage.valid)
			}
		})
	}
	proof := capture()
	if got, err := b.publishLogicalUsageObservationLocked(proof, 4); err != nil || got != 4 || !b.usage.valid {
		t.Fatal("unchanged cut rejected", got, err)
	}
}
