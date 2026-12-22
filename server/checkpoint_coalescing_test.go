// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type checkpointParallelIO struct {
	volume.VolumeIO
	mu      sync.Mutex
	entered chan struct{}
	gate    chan struct{}
	delay   time.Duration
	fail    error
}

func (d *checkpointParallelIO) Sync() error {
	d.mu.Lock()
	entered, gate, delay, fail := d.entered, d.gate, d.delay, d.fail
	d.entered = nil
	d.mu.Unlock()
	if entered != nil {
		close(entered)
	}
	if gate != nil {
		<-gate
	}
	if delay != 0 {
		time.Sleep(delay)
	}
	if fail != nil {
		return fail
	}
	return d.VolumeIO.Sync()
}
func checkpointServerFixture(t *testing.T) (*Server, *Bucket, principal, []*volume.Volume, []*checkpointParallelIO) {
	t.Helper()
	s := testServer(t)
	bucket, _ := createProtocolBucket(t, s, "coalesced-fences")
	var stores []*volume.Volume
	var devices []*checkpointParallelIO
	for i := range 2 {
		memory, err := volume.NewMemory(16 << 20)
		if err != nil {
			t.Fatal(err)
		}
		dev := &checkpointParallelIO{VolumeIO: memory}
		v, err := volume.Format(dev, volume.FormatOptions{Class: volume.SSD, VolumeID: volume.ID{byte(i + 1)}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { v.Close() })
		stores = append(stores, v)
		devices = append(devices, dev)
	}
	return s, bucket, userPrincipal(t, s), stores, devices
}
func publishCheckpointServerCut(t *testing.T, s *Server, bucket *Bucket, stores []*volume.Volume) {
	t.Helper()
	for _, v := range stores {
		h, err := v.Open(true)
		if err != nil {
			t.Fatal(err)
		}
		_, err = h.Put(volume.Key{Bucket: bucket.ID(), Object: volume.ObjectID{1}}, []byte("accepted"), volume.Options{Accepted: true})
		gen, genErr := h.Generation()
		h.Close()
		if err != nil || genErr != nil {
			t.Fatal(err, genErr)
		}
		s.recordAccepted(bucket.ID(), v, gen)
	}
}
func checkpointServerMessage(t *testing.T, s *Server, bucket *Bucket) client.Message {
	t.Helper()
	mark, ok := s.acceptedMark(bucket.ID())
	if !ok {
		t.Fatal("missing accepted mark")
	}
	e := client.Encoder{}
	e.ID(client.ID(bucket.ID()))
	e.ID(mark.Boot)
	e.U64(mark.Sequence)
	return client.Message{Kind: client.Request, Opcode: client.BucketSync, ID: client.NewRequestID(), Body: e.B}
}

func TestCowSyncOnlyFencesSourceBucketAcceptedWrites(t *testing.T) {
	s, source, _, stores, _ := checkpointServerFixture(t)
	other, _ := createProtocolBucket(t, s, "unrelated-fence")
	publishCheckpointServerCut(t, s, other, stores)
	before := make([]uint64, len(stores))
	for i, v := range stores {
		before[i] = v.IOStats().SyncOps
	}
	if err := s.checkpointCloneSource(source.ID()); err != nil {
		t.Fatal(err)
	}
	for i, v := range stores {
		if v.IOStats().SyncOps != before[i] {
			t.Fatal("COW source sync flushed unrelated bucket writes")
		}
	}
	publishCheckpointServerCut(t, s, source, stores)
	if err := s.checkpointCloneSource(source.ID()); err != nil {
		t.Fatal(err)
	}
	for i, v := range stores {
		if v.IOStats().SyncOps <= before[i] {
			t.Fatal("COW source accepted write was not fenced")
		}
	}
}
func TestBucketCheckpointIndependentVolumesStartTogether(t *testing.T) {
	s, b, p, stores, devices := checkpointServerFixture(t)
	publishCheckpointServerCut(t, s, b, stores)
	// Block the replica and both local disks on the same release. A
	// sequential implementation cannot reach all three entry points.
	remote := make(chan struct{})
	gate := make(chan struct{})
	s.replicas = &replicaManager{call: func(ctx context.Context, node client.ID, op uint16, body []byte) ([]byte, error) {
		close(remote)
		<-gate
		return nil, nil
	}}
	if err := s.noteReplica(context.Background(), b.ID(), client.Location{Node: client.ID{2}, Volume: client.ID{3}}, (client.CommitMark{Boot: client.ID{4}, Sequence: 7}).MarshalBinary()); err != nil {
		t.Fatal(err)
	}
	before := make([]uint64, len(stores))
	for i, v := range stores {
		before[i] = v.IOStats().SyncOps
	}
	var release sync.Once
	unblock := func() {
		release.Do(func() {
			close(gate)
			for _, d := range devices {
				close(d.gate)
			}
		})
	}
	for _, d := range devices {
		d.entered = make(chan struct{})
		d.gate = make(chan struct{})
	}
	entered := []<-chan struct{}{devices[0].entered, devices[1].entered, remote}
	finished := make(chan struct{})
	type result struct {
		status int
		err    error
	}
	results := make(chan result, 1)
	defer func() { unblock(); <-finished }()
	m := checkpointServerMessage(t, s, b)
	go func() {
		_, status, err := s.executeSync(context.Background(), m, nil, p)
		results <- result{status, err}
		close(finished)
	}()
	deadline := time.After(time.Second)
	for i, ch := range entered {
		select {
		case <-ch:
		case <-deadline:
			t.Fatalf("independent volume%d waited for another volume's physical fence", i)
		}
	}
	select {
	case <-finished:
		t.Fatal("fence acknowledged before storage was released")
	default:
	}
	unblock()
	r := <-results
	if r.err != nil || r.status != 200 {
		t.Fatal(r)
	}
	for i, v := range stores {
		if delta := v.IOStats().SyncOps - before[i]; delta != 4 {
			t.Fatalf("volume%d had %d raw Sync calls, want one four-phase checkpoint", i, delta)
		}
	}
}

// The artificial device delay makes the IO critical path measurable without
// attributing machine-specific disk throughput to this deterministic fixture.
func TestCheckpointTwoVolumeLatencyAttribution(t *testing.T) {
	for _, modern := range []bool{false, true} {
		name := "BucketSync"
		if modern {
			name = "ConnectionSync"
		}
		t.Run(name, func(t *testing.T) {
			s, b, p, stores, devices := checkpointServerFixture(t)
			for _, d := range devices {
				d.delay = 5 * time.Millisecond
			}
			for iteration := range 3 {
				publishCheckpointServerCut(t, s, b, stores)
				before := uint64(0)
				for _, v := range stores {
					before += v.IOStats().SyncOps
				}
				started := time.Now()
				if modern {
					ws := &wsSession{server: s}
					ws.connectionFenceCap.Store(true)
					for _, v := range stores {
						ws.observeConnectionVolume(v, v.Header().Generation)
					}
					m := client.Message{Kind: client.Request, Opcode: client.ConnectionSync, ID: client.NewRequestID()}
					ws.admitConnectionMessage(m)
					if _, status := ws.executeConnectionSync(context.Background(), m); status != 200 {
						t.Fatal(status)
					}
				} else if _, status, err := s.executeSync(context.Background(), checkpointServerMessage(t, s, b), nil, p); err != nil || status != 200 {
					t.Fatal(status, err)
				}
				after := uint64(0)
				for _, v := range stores {
					after += v.IOStats().SyncOps
				}
				if after-before != 8 {
					t.Fatal("physical barrier count", after-before)
				}
				t.Logf("iteration%d logical_fences=1 volumes=2 raw_syncs=%d device_delay_per_raw_sync=5ms elapsed=%s", iteration, after-before, time.Since(started))
			}
		})
	}
}

func TestBucketCheckpointFailureAndCancellation(t *testing.T) {
	for _, mode := range []string{"failed-volume", "canceled-before", "canceled-inflight"} {
		t.Run(mode, func(t *testing.T) {
			s, b, p, stores, devices := checkpointServerFixture(t)
			publishCheckpointServerCut(t, s, b, stores)
			m := checkpointServerMessage(t, s, b)
			before := []uint64{stores[0].IOStats().SyncOps, stores[1].IOStats().SyncOps}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "canceled-before" {
				cancel()
				if _, _, err := s.executeSync(ctx, m, nil, p); err != context.Canceled {
					t.Fatal(err)
				}
				for i, v := range stores {
					if v.IOStats().SyncOps != before[i] {
						t.Fatal("canceled cut initiated IO")
					}
				}
				return
			}
			devices[0].entered = make(chan struct{})
			devices[1].entered = make(chan struct{})
			devices[1].gate = make(chan struct{})
			entered := []<-chan struct{}{devices[0].entered, devices[1].entered}
			var release sync.Once
			unblock := func() { release.Do(func() { close(devices[1].gate) }) }
			if mode == "failed-volume" {
				devices[0].fail = errCheckpointTestFailure
			}
			finished := make(chan struct{})
			results := make(chan error, 1)
			defer func() { unblock(); <-finished }()
			go func() { _, _, err := s.executeSync(ctx, m, nil, p); results <- err; close(finished) }()
			for _, ch := range entered {
				select {
				case <-ch:
				case <-time.After(time.Second):
					t.Fatal("independent volume never started")
				}
			}
			if mode == "canceled-inflight" {
				cancel()
			}
			select {
			case <-finished:
				t.Fatal("logical fence returned before admitted physical IO completed")
			default:
			}
			unblock()
			err := <-results
			if err == nil {
				t.Fatal("failed/canceled prefix acknowledged")
			}
			if _, pending := s.acceptedMark(b.ID()); !pending {
				t.Fatal("failed prefix discarded")
			}
			if mode == "canceled-inflight" {
				checkpointed := []uint64{stores[0].IOStats().SyncOps, stores[1].IOStats().SyncOps}
				if _, status, err := s.executeSync(context.Background(), m, nil, p); err != nil || status != 200 {
					t.Fatal(status, err)
				}
				for i, v := range stores {
					if v.IOStats().SyncOps != checkpointed[i] {
						t.Fatal("retry re-flushed already covered generation")
					}
				}
			}
		})
	}
}

var errCheckpointTestFailure = fmt.Errorf("injected physical checkpoint failure")

func TestConnectionCheckpointConcurrentCapturedCut(t *testing.T) {
	s, b, _, stores, devices := checkpointServerFixture(t)
	publishCheckpointServerCut(t, s, b, stores)
	ws := &wsSession{server: s}
	ws.connectionFenceCap.Store(true)
	before := make([]uint64, len(stores))
	for i, v := range stores {
		before[i] = v.IOStats().SyncOps
		ws.observeConnectionVolume(v, v.Header().Generation)
		devices[i].entered = make(chan struct{})
		devices[i].gate = make(chan struct{})
	}
	entered := []<-chan struct{}{devices[0].entered, devices[1].entered}
	var release sync.Once
	unblock := func() {
		release.Do(func() {
			for _, d := range devices {
				close(d.gate)
			}
		})
	}
	defer unblock()
	messages := make([]client.Message, 32)
	for i := range messages {
		messages[i] = client.Message{Kind: client.Request, Opcode: client.ConnectionSync, ID: client.NewRequestID()}
		if !ws.admitConnectionMessage(messages[i]) {
			t.Fatal("admit")
		}
	}
	statuses := make(chan int, len(messages))
	for _, m := range messages {
		go func(m client.Message) {
			_, status := ws.executeConnectionSync(context.Background(), m)
			statuses <- status
		}(m)
	}
	for _, ch := range entered {
		select {
		case <-ch:
		case <-time.After(time.Second):
			t.Fatal("connection cut did not parallelize owners")
		}
	}
	// TryOpenBuffered may lose the metadata TryLock to another captured-cut
	// waiter. Its later Put can also lose a TryLock during private preparation.
	// Require progress while physical IO is still gated, not success on one
	// opportunistic admission attempt.
	deadline := time.Now().Add(5 * time.Second)
	var later uint64
	for {
		h, ok, err := stores[0].TryOpenBuffered()
		if err == nil && ok {
			_, err = h.Put(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{1}}, []byte("later"), volume.Options{Accepted: true})
			if err == nil {
				var generationErr error
				later, generationErr = h.Generation()
				h.Close()
				if generationErr != nil {
					t.Fatal("published write lost its generation", generationErr)
				}
				break
			}
			h.Close()
		}
		var published interface{ MayHavePublished() bool }
		if err != nil && (!errors.Is(err, volume.ErrBusy) || errors.As(err, &published) && published.MayHavePublished()) || time.Now().After(deadline) {
			t.Fatal("later buffered write could not proceed while checkpoint blocked", ok, err)
		}
		time.Sleep(time.Millisecond)
	}
	ws.observeConnectionVolume(stores[0], later)
	unblock()
	for range messages {
		if status := <-statuses; status != 200 {
			t.Fatal(status)
		}
	}
	for i, v := range stores {
		if delta := v.IOStats().SyncOps - before[i]; delta != 4 {
			t.Fatalf("connection burst volume%d physical fences=%d", i, delta)
		}
	}
	if stores[0].IsDurableThrough(later) {
		t.Fatal("older connection cut incorrectly confirmed later write")
	}
	ws.fenceMu.Lock()
	pending := ws.connectionTouches[stores[0]]
	ws.fenceMu.Unlock()
	if pending != later {
		t.Fatal("older cut forgot later touch", pending, later)
	}
	t.Log("logical_connection_fences=32 independent_volumes=2 raw_syncs=8 later_touch_retained=true")
}

func TestBucketSyncDuringControlRound(t *testing.T) {
	s, b, p, stores, _ := checkpointServerFixture(t)
	publishCheckpointServerCut(t, s, b, stores)
	m := checkpointServerMessage(t, s, b)
	s.opMu.Lock()
	defer s.opMu.Unlock()
	done := make(chan error, 1)
	go func() {
		_, status, err := s.executeSync(context.Background(), m, nil, p)
		if status != 200 && err == nil {
			err = client.ErrProtocol
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("bucket sync blocked by unrelated control round")
	}
}
