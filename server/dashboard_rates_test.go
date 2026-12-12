// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/decay"
)

func TestDashboardRatesCompletedFrames(t *testing.T) {
	start := time.Unix(100, 0)
	node, boot, disk, bucket, user := client.ID{1}, client.ID{2}, client.ID{3}, client.ID{4}, client.ID{5}
	var book statisticsBook
	sample := func(now time.Time, bytes uint64) {
		io := client.IOStats{PhysicalReadBytes: bytes, PhysicalWriteBytes: 2 * bytes, LogicalReadBytes: 3 * bytes, LogicalWriteBytes: 4 * bytes, Errors: bytes / 1000}
		book.observe(client.StatsSnapshot{Node: node, BootID: boot, CapturedUnixNS: uint64(now.UnixNano()), IO: io, Volumes: []client.VolumeStats{{ID: disk, IO: io}}, Buckets: []client.BucketStats{{ID: bucket, IO: io}}}, map[string]client.IOStats{user.String(): io})
	}
	sample(start, 100)
	sample(start.Add(time.Second), 1100)
	if pair := book.frames(nil).IO.Read; pair != nil {
		t.Fatal("event publication prematurely completed interval", pair)
	}
	sample(start.Add(3*time.Second), 3100)
	frames := book.frames([]client.ID{user})
	for _, check := range []struct {
		pair *dashboardRatePair
		want float64
	}{
		{frames.IO.Read, 1000}, {frames.Volumes[disk.String()].Read, 1000},
		{frames.Buckets[bucket.String()].Read, 1000}, {frames.Users[user.String()].LogicalRead, 3000},
		{frames.IO.Errors, 1}, {frames.Volumes[disk.String()].Errors, 1},
	} {
		if pair := check.pair; pair == nil || pair.Last != check.want || math.Abs(pair.Average-check.want*(1-math.Exp2(-3/decay.DefaultLongHalfLife.Seconds()))) > 1e-9 {
			t.Fatal("initial completed frame must be normalized and weighted from zero", pair, check.want)
		}
	}
	if pair := frames.UserIO.LogicalWrite; pair == nil || pair.Last != 4000 || math.Abs(pair.Average-4000*(1-math.Exp2(-3/decay.DefaultLongHalfLife.Seconds()))) > 1e-9 {
		t.Fatal("all-account logical traffic lost", pair)
	}
	initialMean := frames.IO.Read.Average
	if frames.Users[user.String()].Errors != nil {
		t.Fatal("logical-only user traffic exposed a physical I/O error rate")
	}
	// Current additions do not leak into the previous completed interval.
	sample(start.Add(4*time.Second), 6100)
	if pair := book.frames(nil).IO.Read; pair.Last != 1000 || pair.Average != initialMean {
		t.Fatal("current frame changed displayed interval", pair)
	}
	// Nine seconds since the last switch, regardless of configured cadence.
	sample(start.Add(12*time.Second), 21100)
	pair := book.frames(nil).IO.Read
	want := initialMean + (2000-initialMean)*(1-math.Exp2(-9/decay.DefaultLongHalfLife.Seconds()))
	if pair.Last != 2000 || math.Abs(pair.Average-want) > 1e-9 {
		t.Fatal("variable interval scaled incorrectly", pair, want)
	}
	// Getter calls never tick or change the mean. A real idle half-life halves it.
	for i := 0; i < 10; i++ {
		if got := book.frames(nil).IO.Read; *got != *pair {
			t.Fatal("polling mutated history", got)
		}
	}
	sample(start.Add(12*time.Second+decay.DefaultLongHalfLife), 21100)
	idle := book.frames(nil).IO.Read
	if idle.Last != 0 || math.Abs(idle.Average-pair.Average/2) > 1e-9 {
		t.Fatal("idle weekly half-life incorrect", idle, pair)
	}
}

func TestDashboardRatesSampleOnlyOncePerInterval(t *testing.T) {
	var book statisticsBook
	start := time.Unix(100, 0)
	snap := client.StatsSnapshot{Node: client.ID{1}, BootID: client.ID{2}, CapturedUnixNS: uint64(start.UnixNano())}
	users := 0
	readUsers := func() map[string]client.IOStats { users++; return nil }
	book.observeSnapshot(snap, readUsers)
	for i := 1; i < 300; i++ {
		snap.CapturedUnixNS = uint64(start.Add(time.Duration(i) * 10 * time.Millisecond).UnixNano())
		book.observeSnapshot(snap, readUsers)
	}
	if users != 1 || book.frames(nil).IO.Read != nil {
		t.Fatal("event burst resampled accounts or closed a frame", users)
	}
	snap.CapturedUnixNS = uint64(start.Add(3 * time.Second).UnixNano())
	snap.IO.PhysicalReadBytes = 300
	book.observeSnapshot(snap, readUsers)
	if users != 2 || book.frames(nil).IO.Read.Last != 100 {
		t.Fatal("real interval was not sampled", users)
	}
}

func TestDashboardRatesPeerSourcesAndPlannerShareFrames(t *testing.T) {
	var book statisticsBook
	start := time.Now()
	node, boot, disk := client.ID{1}, client.ID{2}, client.ID{3}
	snap := client.StatsSnapshot{Node: node, BootID: boot, Sequence: 1, CapturedUnixNS: uint64(start.UnixNano()), Volumes: []client.VolumeStats{{ID: disk}}}
	book.observePeer(snap)
	snap.Sequence++
	snap.CapturedUnixNS += uint64(3 * time.Second)
	snap.Volumes = []client.VolumeStats{{ID: disk, IO: client.IOStats{PhysicalReadBytes: 900, PhysicalWriteBytes: 1800}}}
	book.observePeer(snap)
	want := 300 * (1 - math.Exp2(-3/decay.DefaultLongHalfLife.Seconds()))
	for i := 0; i < 10; i++ {
		read, write := book.volumeForecast(node, boot, disk, time.Now())
		if math.Abs(read-want) > 1e-9 || math.Abs(write-2*want) > 1e-9 {
			t.Fatal("planner did not read the existing source frame", read, write)
		}
	}
	old := snap
	old.CapturedUnixNS += uint64(3 * time.Second)
	book.observePeer(old) // advancing time with a duplicate sequence is still a replay
	if read, _ := book.volumeForecast(node, boot, disk, time.Now()); math.Abs(read-want) > 1e-9 {
		t.Fatal("replay decayed the shared source")
	}
	snap.BootID = client.ID{9}
	book.observePeer(snap)
	if read, write := book.volumeForecast(node, boot, disk, time.Now()); read != 0 || write != 0 {
		t.Fatal("cross-boot source reused")
	}
}

func TestDashboardRatesPrecisionResetAndBoot(t *testing.T) {
	var counter statisticsCounter
	now := time.Unix(100, 0)
	base := uint64(1<<60 + 11)
	counter.observe(now, base, false)
	counter.observe(now.Add(3*time.Second), base+3, true)
	if got := counter.window.Snapshot(); got.Last != 3 || counter.rate().Last != 1 {
		t.Fatal("delta lost precision above float64 integer range", got)
	}
	counter.observe(now.Add(4*time.Second), 1, true)
	if counter.rate() != nil {
		t.Fatal("reset counter retained old frame")
	}
	counter.observe(now.Add(7*time.Second), 7, true)
	if counter.rate().Last != 2 {
		t.Fatal("reset did not recover after real interval")
	}
	counter.observe(now.Add(10*time.Second), math.MaxUint64, true)
	if counter.rate() != nil {
		t.Fatal("unrepresentable amount invented a valid rate")
	}
	var book statisticsBook
	snap := client.StatsSnapshot{Node: client.ID{1}, BootID: client.ID{2}, CapturedUnixNS: uint64(now.UnixNano())}
	book.observe(snap, nil)
	snap.CapturedUnixNS += uint64(3 * time.Second)
	snap.IO.PhysicalReadBytes = 300
	book.observe(snap, nil)
	if book.frames(nil).IO.Read.Last != 100 {
		t.Fatal("fixture")
	}
	// Old publications do not rewind the clock or consume counter deltas.
	old := snap
	old.CapturedUnixNS--
	old.IO.PhysicalReadBytes++
	book.observe(old, nil)
	if book.frames(nil).IO.Read.Last != 100 {
		t.Fatal("old publication changed frame")
	}
	snap.BootID = client.ID{9}
	book.observe(snap, nil)
	if book.frames(nil).IO.Read != nil {
		t.Fatal("new process reused a previous process's mean")
	}
}

func TestDashboardRatesNativeAuthorization(t *testing.T) {
	s := &Server{}
	e := client.Encoder{}
	e.U16(1)
	e.V(0)
	m := client.Message{Kind: client.Request, Opcode: client.StatsRatesGet, Body: e.B}
	for _, p := range []principal{{}, {User: account{Role: "USER"}}, {ClusterPeer: true}, {connection: &connectionAuthorization{bucket: &Bucket{}, permissions: BucketRead}}} {
		if _, status := s.dispatchAs(m, nil, p); status != 403 {
			t.Fatal("rate frames exposed without administration capability", status)
		}
	}
	admin := principal{User: account{Role: "ADMIN"}}
	wire, status := s.dispatchAs(m, nil, admin)
	if status != 200 {
		t.Fatal(status)
	}
	d := client.Decoder{B: wire}
	if d.V() != 200 {
		t.Fatal("response status")
	}
	d.Blob()
	var frame dashboardRateFrames
	if err := json.Unmarshal([]byte(d.Text()), &frame); err != nil || d.Done() != nil || frame.Schema != 1 || frame.IO.Read != nil {
		t.Fatal("invalid native frame response", err, frame)
	}
	m.Body = []byte{2, 0, 0}
	if _, status := s.dispatchAs(m, nil, admin); status != 400 {
		t.Fatal("unknown schema accepted", status)
	}
	m.Body = append(e.B, 0)
	if _, status := s.dispatchAs(m, nil, admin); status != 400 {
		t.Fatal("trailing bytes accepted", status)
	}
	if !client.NodeLocalAdminOpcode(client.StatsRatesGet) || baselineOpcode(client.StatsRatesGet) {
		t.Fatal("rate frames must be explicit optional delegated operations")
	}
	if checkPeerOperation(s.protocolVersion(), legacyProfile(), client.StatsRatesGet) == nil {
		t.Fatal("legacy peers assumed to support new rate frames")
	}
	s.statistics.observe(client.StatsSnapshot{CapturedUnixNS: uint64(time.Now().Add(-20 * time.Second).UnixNano())}, nil)
	m.Body = e.B
	if _, status := s.dispatchAs(m, nil, admin); status != 503 {
		t.Fatal("stale publisher renewed a cached rate frame", status)
	}
}
