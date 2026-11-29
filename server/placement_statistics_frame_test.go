// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"math"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/decay"
)

func TestPlacementVolumeSampleDistinguishesIdleAndUnknown(t *testing.T) {
	node, boot, disk := client.ID{1}, client.ID{2}, client.ID{3}
	var book statisticsBook
	start := time.Now()
	snap := client.StatsSnapshot{Node: node, BootID: boot, Sequence: 1,
		CapturedUnixNS: uint64(start.UnixNano()), Volumes: []client.VolumeStats{{ID: disk}}}
	if book.volumeSample(node, boot, disk, time.Now()).Known {
		t.Fatal("missing publisher was reported as measured idle")
	}
	book.observe(snap, nil)
	if book.volumeSample(node, boot, disk, time.Now()).Known {
		t.Fatal("a baseline is not a completed measurement")
	}
	snap.Sequence++
	snap.CapturedUnixNS += uint64(dashboardRateInterval)
	book.observe(snap, nil)
	frame := book.volumeSample(node, boot, disk, time.Now())
	if !frame.Known || frame.Node != node || frame.Boot != boot || frame.Sequence != 2 ||
		frame.Read.Last != 0 || frame.Read.Average != 0 || frame.Write.Average != 0 {
		t.Fatal("completed zero-traffic interval lost its source or known status", frame)
	}
	for i := 0; i < 100; i++ {
		if got := book.volumeSample(node, boot, disk, time.Now()); got != frame {
			t.Fatal("planning changed the completed frame", got, frame)
		}
	}
	for _, key := range [][3]client.ID{{node, client.ID{9}, disk}, {node, boot, client.ID{9}}, {client.ID{9}, boot, disk}} {
		if book.volumeSample(key[0], key[1], key[2], time.Now()).Known {
			t.Fatal("unknown source incarnation or volume became idle", key)
		}
	}
	book.mu.Lock()
	received := book.received
	book.mu.Unlock()
	if book.volumeSample(node, boot, disk, received.Add(10*time.Second)).Known ||
		book.volumeSample(node, boot, disk, received.Add(-time.Nanosecond)).Known {
		t.Fatal("stale or future local reception must not authorize optional moves")
	}
}

func TestPlacementVolumeSampleUsesPublisherCutAndWeeklyMean(t *testing.T) {
	node, boot, disk := client.ID{1}, client.ID{2}, client.ID{3}
	var book statisticsBook
	snap := client.StatsSnapshot{Node: node, BootID: boot, Sequence: 1,
		CapturedUnixNS: uint64(time.Now().UnixNano()), Volumes: []client.VolumeStats{{ID: disk}}}
	book.observePeer(snap)
	snap.Sequence++
	snap.CapturedUnixNS += uint64(3 * time.Second)
	snap.Volumes[0].IO = client.IOStats{PhysicalReadBytes: 300, PhysicalWriteBytes: 600}
	book.observePeer(snap)
	frame := book.volumeSample(node, boot, disk, time.Now())
	want := 100 * (1 - math.Exp2(-3/decay.DefaultLongHalfLife.Seconds()))
	if !frame.Known || frame.Read.Last != 100 || frame.Write.Last != 200 || math.Abs(frame.Read.Average-want) > 1e-10 || math.Abs(frame.Write.Average-2*want) > 1e-10 {
		t.Fatal("source weekly measurements were not exposed", frame)
	}
	// Neither a planner query nor an ignored replay can create another cut.
	replay := snap
	replay.CapturedUnixNS += uint64(3 * time.Second)
	book.observePeer(replay)
	if got := book.volumeSample(node, boot, disk, time.Now()); got != frame {
		t.Fatal("replayed frame changed planner inputs", got, frame)
	}
	snap.Sequence++
	snap.CapturedUnixNS += uint64(decay.DefaultLongHalfLife)
	book.observePeer(snap)
	idle := book.volumeSample(node, boot, disk, time.Now())
	if !idle.Known || idle.Sequence != snap.Sequence || !idle.Captured.After(frame.Captured) ||
		idle.Read.Last != 0 || math.Abs(idle.Read.Average-want/2) > 1e-10 || math.Abs(idle.Write.Average-want) > 1e-10 {
		t.Fatal("long-term history and current inactivity were conflated", idle)
	}
	snap.Sequence++
	snap.CapturedUnixNS += uint64(3 * time.Second)
	snap.Volumes[0].IO = client.IOStats{}
	book.observePeer(snap)
	if book.volumeSample(node, boot, disk, time.Now()).Known {
		t.Fatal("counter reset reused pre-reset pressure")
	}
}
