// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"io"
	"sync"
	"testing"
	"time"
)

func TestReplicaPrepareRecoveryVisibilityAndExactlyOnce(t *testing.T) {
	v, disk := memoryVolume(t, 8<<20)
	k, id := testKey(1), testID(88)
	if _, err := testPut(v, k, []byte("old"), Options{}); err != nil {
		t.Fatal(err)
	}
	if err := v.SetAdmission(func(c StorageChange) (uint64, error) { return 0, nil }); err != nil {
		t.Fatal(err)
	}
	binding := ReplicaBinding{Epoch: 1, Sequence: 7, SetHash: [32]byte{1}}
	h, _ := v.Open(true)
	result, err := h.PrepareMutation(opAppend, k, 0, 1, bytes.NewBufferString("!"), nil, Options{RequestID: id}, binding)
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	if result.Offset != 3 || result.Info.Length != 4 {
		t.Fatal(result)
	}
	mustGet(t, v, k, []byte("old"))
	if _, ok, err := testOperationStatus(v, id); err != nil || ok {
		t.Fatalf("prepare became success: %v %v", ok, err)
	}
	if _, err := testAppend(v, k, []byte("other"), Options{}); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	if _, err := testPut(v, testKey(2), []byte("independent"), Options{}); err != nil {
		t.Fatal(err)
	}
	v = reopen(t, v, disk)
	if err := v.Scrub(); err != nil {
		t.Fatal(err)
	}
	mustGet(t, v, k, []byte("old"))
	h, _ = v.Open(true)
	if _, err = h.PublishReplica(id, binding); !errors.Is(err, ErrPrecondition) {
		t.Fatal(err)
	}
	if err = h.DecideReplica(id, binding); err != nil {
		t.Fatal(err)
	}
	if err = h.AbortReplica(id, binding); !errors.Is(err, ErrPrecondition) {
		t.Fatal(err)
	}
	h.Close()
	v = reopen(t, v, disk)
	mustGet(t, v, k, []byte("old"))
	h, _ = v.Open(true)
	published, err := h.PublishReplica(id, binding)
	h.Close()
	if err != nil || published != result {
		t.Fatalf("%+v %v", published, err)
	}
	v = reopen(t, v, disk)
	mustGet(t, v, k, []byte("old!"))
	h, _ = v.Open(true)
	retry, err := h.PrepareMutation(opAppend, k, 0, 1, bytes.NewBufferString("!"), nil, Options{RequestID: id}, binding)
	if err != nil || retry != result {
		t.Fatalf("%+v %v", retry, err)
	}
	if _, err = h.PrepareMutation(opAppend, k, 0, 1, bytes.NewBufferString("?"), nil, Options{RequestID: id}, binding); !errors.Is(err, ErrRequestID) {
		t.Fatal(err)
	}
	h.Close()
	if err := v.SetAdmission(func(c StorageChange) (uint64, error) { return 0, nil }); err != nil {
		t.Fatal(err)
	}
	if err := v.Scrub(); err != nil {
		t.Fatal(err)
	}
}

func TestAcceptedReplicaReadyRequiresExplicitSync(t *testing.T) {
	disk := &writebackTestIO{crashIO: newCrash(16 << 20)}
	v, err := Format(disk, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	k, id := testKey(1), testID(71)
	if _, err = testPut(v, k, []byte("old"), Options{}); err != nil {
		t.Fatal(err)
	}
	// A second key must not turn a buffered prepare into a volume fence.
	if _, err := testPut(v, testKey(2), []byte("pending"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	syncs := disk.syncs
	h, _ := v.Open(true)
	_, err = h.PrepareMutation(opAppend, k, 0, 1, bytes.NewBufferString("!"), nil, Options{RequestID: id, Accepted: true}, ReplicaBinding{Epoch: 1, Sequence: 1, SetHash: [32]byte{1}})
	h.Close()
	if err != nil {
		t.Fatal(err)
	}
	if disk.syncs != syncs {
		t.Fatalf("prepare forced %d unrelated syncs", disk.syncs-syncs)
	}
	volatile, err := Open(disk.crash(), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	probe, err := volatile.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, e := probe.ReplicaStatus(id); e != nil || ok {
		t.Fatal("implicit durable READY", ok, e)
	}
	probe.Close()
	if err = v.CheckpointThrough(v.Header().Generation); err != nil {
		t.Fatal(err)
	}
	recovered, err := Open(disk.crash(), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mustGet(t, recovered, testKey(2), []byte("pending"))
	mustGet(t, recovered, k, []byte("old"))
	h, _ = recovered.Open(false)
	record, found, err := h.ReplicaStatus(id)
	h.Close()
	if err != nil || !found || record.State != ReplicaPrepared {
		t.Fatalf("READY was volatile: %+v %v %v", record, found, err)
	}
}

func TestReplicaAbortHistoryRestoreDurabilityAndConflicts(t *testing.T) {
	disk := newCrash(8 << 20)
	v, err := Format(disk, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testPut(v, testKey(2), []byte("accepted"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	record := ReplicaRecord{State: ReplicaAborted, AbortStatus: 507, Binding: ReplicaBinding{Epoch: 1, Sequence: 4, SetHash: [32]byte{1}}, Request: RequestRecord{ID: testID(77), Key: testKey(1), Fingerprint: [32]byte{5}, Result: Result{Info: Info{Length: 8}}}}
	h, _ := v.Open(true)
	if err := h.RestoreReplicaAbort(record, Options{}); err != nil {
		t.Fatal(err)
	}
	if err := h.RestoreReplicaAbort(record, Options{}); err != nil {
		t.Fatal("idempotent import", err)
	}
	conflict := record
	conflict.Request.Fingerprint[0]++
	if err := h.RestoreReplicaAbort(conflict, Options{}); !errors.Is(err, ErrRequestID) {
		t.Fatal("changed failure fingerprint accepted", err)
	}
	h.Close()
	recovered, err := Open(disk.crash(), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h, _ = recovered.Open(true)
	found, ok, err := h.ReplicaStatus(record.Request.ID)
	if err != nil || !ok || found.AbortStatus != 507 || found.State != ReplicaAborted {
		t.Fatalf("failure import was not durable: %+v %v", found, err)
	}
	if err := h.ForgetRequest(record.Request.ID); err != nil {
		t.Fatal("terminal failure reclamation", err)
	}
	if _, ok, err := h.ReplicaStatus(record.Request.ID); err != nil || ok {
		t.Fatal("failed outcome was not reclaimed", err)
	}
	h.Close()
	if err := recovered.Scrub(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicaAbortReleasesStorageAndFencesBinding(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	k, id := testKey(1), testID(7)
	if _, err := testPut(v, k, []byte("original"), Options{}); err != nil {
		t.Fatal(err)
	}
	if err := v.SetAdmission(func(c StorageChange) (uint64, error) { return 0, nil }); err != nil {
		t.Fatal(err)
	}
	binding := ReplicaBinding{Epoch: 2, Sequence: 1, SetHash: [32]byte{2}}
	h, _ := v.Open(true)
	if _, err := h.PrepareMutation(opPutRange, k, 2, 3, bytes.NewBufferString("NEW"), nil, Options{RequestID: id}, binding); err != nil {
		t.Fatal(err)
	}
	bad := binding
	bad.Epoch++
	if err := h.DecideReplica(id, bad); !errors.Is(err, ErrPrecondition) {
		t.Fatal(err)
	}
	if err := h.AbortReplica(id, binding); err != nil {
		t.Fatal(err)
	}
	if _, err := h.PrepareMutation(opPutRange, k, 2, 3, bytes.NewBufferString("NEW"), nil, Options{RequestID: id}, binding); !errors.Is(err, ErrPrecondition) {
		t.Fatal("late prepare resurrected an aborted operation", err)
	}
	h.Close()
	mustGet(t, v, k, []byte("original"))
	if _, err := testAppend(v, k, []byte("!"), Options{}); err != nil {
		t.Fatal(err)
	}
	if err := v.Scrub(); err != nil {
		t.Fatal(err)
	}
}

type replicaGateReader struct {
	begin, release chan struct{}
	once           sync.Once
	data           *bytes.Reader
}

func (r *replicaGateReader) Read(b []byte) (int, error) {
	r.once.Do(func() { close(r.begin) })
	<-r.release
	return r.data.Read(b)
}

func TestReplicaReadersContinueWhilePrepareStreamsPayload(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	k := testKey(1)
	if _, err := testPut(v, k, []byte("committed"), Options{}); err != nil {
		t.Fatal(err)
	}
	reader := &replicaGateReader{begin: make(chan struct{}), release: make(chan struct{}), data: bytes.NewReader(bytes.Repeat([]byte{1}, 128<<10))}
	var release sync.Once
	defer release.Do(func() { close(reader.release) })
	done := make(chan error, 1)
	go func() {
		h, err := v.Open(true)
		if err != nil {
			done <- err
			return
		}
		defer h.Close()
		_, err = h.PrepareMutation(opPut, k, 0, 128<<10, reader, nil, Options{RequestID: testID(90)}, ReplicaBinding{Epoch: 1, Sequence: 1, SetHash: [32]byte{1}})
		done <- err
	}()
	select {
	case <-reader.begin:
	case <-time.After(time.Second):
		t.Fatal("prepare did not start streaming")
	}
	type answer struct {
		data []byte
		err  error
	}
	read := make(chan answer, 1)
	go func() { b, _, err := testGet(v, k); read <- answer{b, err} }()
	select {
	case a := <-read:
		if a.err != nil || string(a.data) != "committed" {
			t.Fatalf("read %q %v", a.data, a.err)
		}
	case <-time.After(time.Second):
		t.Fatal("reader waited for unfinished PREPARE payload")
	}
	writer := make(chan error, 1)
	go func() {
		_, err := testPut(v, testKey(2), []byte("independent"), Options{Accepted: true})
		writer <- err
	}()
	select {
	case err := <-writer:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("independent writer waited for private payload receive")
	}
	release.Do(func() { close(reader.release) })
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("prepare did not finish")
	}
	mustGet(t, v, testKey(2), []byte("independent"))
	mustGet(t, v, k, []byte("committed"))
}

func TestReplicaTinyAppendsReuseInvisibleArenaTail(t *testing.T) {
	for _, variant := range []string{"raw"} {
		t.Run(variant, func(t *testing.T) {
			v, _ := memoryVolume(t, 8<<20)
			k := testKey(1)
			for i := 0; i < 256; i++ {
				h, err := v.Open(true)
				if err != nil {
					t.Fatal(err)
				}
				binding := ReplicaBinding{Epoch: 1, Sequence: uint64(i + 1), SetHash: [32]byte{1}}
				id := testID(uint64(i + 1000))
				result, err := h.PrepareMutation(opAppend, k, 0, 1, bytes.NewBufferString("x"), nil, Options{RequestID: id}, binding)
				if err != nil {
					t.Fatal(err)
				}
				if result.Offset != uint64(i) {
					t.Fatal(result)
				}
				if err = h.DecideReplica(id, binding); err != nil {
					t.Fatal(err)
				}
				if _, err = h.PublishReplica(id, binding); err != nil {
					t.Fatal(err)
				}
				h.Close()
			}
			mustGet(t, v, k, bytes.Repeat([]byte("x"), 256))
			h, _ := v.Open(false)
			allocated, err := h.AllocatedPhysical(k)
			h.Close()
			if err != nil || allocated > 2*PageSize {
				t.Fatalf("tiny appends grew per-operation allocation: %d %v", allocated, err)
			}
			if err := v.Scrub(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestReplicaCopyOnWriteTouchesOnlyDeltaAndRetainsAliasedExtents(t *testing.T) {
	for _, variant := range []string{"raw"} {
		t.Run(variant, func(t *testing.T) { checkReplicaCopyOnWrite(t) })
	}
}
func checkReplicaCopyOnWrite(t *testing.T) {
	v, disk := memoryVolume(t, 16<<20)
	k := testKey(4)
	original := bytes.Repeat([]byte("a"), 2<<20)
	if _, err := testPut(v, k, original, Options{}); err != nil {
		t.Fatal(err)
	}
	if err := v.SetAdmission(func(StorageChange) (uint64, error) { return 0, nil }); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		binding := ReplicaBinding{Epoch: 1, Sequence: uint64(i + 1), SetHash: [32]byte{1}}
		id := testID(uint64(100 + i))
		before := v.Stats().IO.WriteBytes
		h, _ := v.Open(true)
		if _, err := h.PrepareMutation(opPutRange, k, uint64(10+i*3), 1, bytes.NewBufferString("X"), nil, Options{RequestID: id}, binding); err != nil {
			t.Fatal(err)
		}
		if err := h.DecideReplica(id, binding); err != nil {
			t.Fatal(err)
		}
		if _, err := h.PublishReplica(id, binding); err != nil {
			t.Fatal(err)
		}
		h.Close()
		if written := v.Stats().IO.WriteBytes - before; written > 256<<10 {
			t.Fatalf("one-byte change rewrote %d bytes", written)
		}
		original[10+i*3] = 'X'
		v = reopen(t, v, disk)
		mustGet(t, v, k, original)
		if err := v.Scrub(); err != nil {
			t.Fatal(err)
		}
	}
	// Updating two slices of one underlying checksum block must see earlier
	// writes in the same transaction, and freeing them must happen only once.
	if _, err := testPutRange(v, k, 9, []byte("ABCDEFGHIJK"), Options{}); err != nil {
		t.Fatal(err)
	}
	copy(original[9:], "ABCDEFGHIJK")
	mustGet(t, v, k, original)
	if err := v.Compact(); err != nil {
		t.Fatal(err)
	}
	mustGet(t, v, k, original)
	if err := testDelete(v, k, Options{}); err != nil {
		t.Fatal(err)
	}
	if err := v.Scrub(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicaPowerCutAtEveryPrepareDecisionAndPublicationStep(t *testing.T) {
	for phase := 0; phase < 4; phase++ {
		for _, through := range []bool{false, true} {
			base := newCrash(1 << 20)
			v, err := Format(base, FormatOptions{Class: SSD})
			if err != nil {
				t.Fatal(err)
			}
			k, id := testKey(1), testID(200)
			binding := ReplicaBinding{Epoch: 1, Sequence: 1, SetHash: [32]byte{1}}
			if _, err = testAppend(v, k, []byte("confirmed"), Options{}); err != nil {
				t.Fatal(err)
			}
			if phase > 0 {
				h, _ := v.Open(true)
				_, err = h.PrepareMutation(opAppend, k, 0, 1, bytes.NewBufferString("!"), nil, Options{RequestID: id}, binding)
				h.Close()
				if err != nil {
					t.Fatal(err)
				}
			}
			if phase == 2 {
				h, _ := v.Open(true)
				err = h.DecideReplica(id, binding)
				h.Close()
				if err != nil {
					t.Fatal(err)
				}
			}
			for fail := 1; fail <= 36; fail++ {
				d := base.crash()
				w, err := Open(d, OpenOptions{})
				if err != nil {
					t.Fatal(err)
				}
				d.steps = 0
				d.fail = fail
				d.writeThrough = through
				d.persistFailedSync = true
				h, _ := w.Open(true)
				switch phase {
				case 0:
					_, err = h.PrepareMutation(opAppend, k, 0, 1, bytes.NewBufferString("!"), nil, Options{RequestID: id}, binding)
				case 1:
					err = h.DecideReplica(id, binding)
				case 2:
					_, err = h.PublishReplica(id, binding)
				case 3: // follower receives the owner's decision while still prepared
					_, err = h.ApplyReplicaCommit(id, binding, Options{})
				}
				h.Close()
				if err != nil && !errors.Is(err, ErrRecovery) {
					t.Fatalf("phase=%d fail=%d: %v", phase, fail, err)
				}
				recovered, err := Open(d.crash(), OpenOptions{})
				if err != nil {
					t.Fatalf("phase=%d fail=%d reopen: %v", phase, fail, err)
				}
				got, _, err := testGet(recovered, k)
				if err != nil || string(got) != "confirmed" && string(got) != "confirmed!" {
					t.Fatalf("phase=%d fail=%d read %q %v", phase, fail, got, err)
				}
				if phase < 2 && string(got) != "confirmed" {
					t.Fatal("unpublished data became visible")
				}
				h, _ = recovered.Open(true)
				if _, err = h.PrepareMutation(opAppend, k, 0, 1, bytes.NewBufferString("!"), nil, Options{RequestID: id}, binding); err != nil {
					t.Fatal(err)
				}
				if err = h.DecideReplica(id, binding); err != nil {
					t.Fatal(err)
				}
				if _, err = h.PublishReplica(id, binding); err != nil {
					t.Fatal(err)
				}
				h.Close()
				mustGet(t, recovered, k, []byte("confirmed!"))
				if err = recovered.Scrub(); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
}

// A metadata admission retry can resume after the decision worker published
// the result but before the primary retired its temporary replica record.
func TestReplicaPrepareAfterPublicationBeforeForget(t *testing.T) {
	for name, op := range map[string]uint8{"PUT": opPut, "CAS": opCAS} {
		t.Run(name, func(t *testing.T) {
			v, _ := memoryVolume(t, 8<<20)
			k, id := testKey(1), testID(88)
			if _, err := testPut(v, k, []byte("old"), Options{}); err != nil {
				t.Fatal(err)
			}
			h, err := v.Open(true)
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			binding := ReplicaBinding{Epoch: 1, Sequence: 7, SetHash: [32]byte{1}}
			var expected []byte
			if op == opCAS {
				expected = []byte("old")
			}
			prepare := func(value string) (Result, error) {
				return h.PrepareMutation(op, k, 0, uint64(len(value)), bytes.NewBufferString(value), expected, Options{RequestID: id}, binding)
			}
			first, err := prepare("new")
			if err != nil {
				t.Fatal(err)
			}
			if err := h.DecideReplica(id, binding); err != nil {
				t.Fatal(err)
			}
			if _, err := h.PublishReplica(id, binding); err != nil {
				t.Fatal(err)
			}
			if got, err := prepare("new"); err != nil || got != first {
				t.Fatalf("resume: %v, %v", got, err)
			}
			binding.Sequence++
			if _, err := prepare("new"); !errors.Is(err, ErrBusy) {
				t.Fatalf("changed binding: %v", err)
			}
			binding.Sequence--
			if _, err := prepare("bad"); !errors.Is(err, ErrRequestID) {
				t.Fatalf("changed payload: %v", err)
			}
			if err := h.ForgetRequest(id); err != nil {
				t.Fatal(err)
			}
			if op == opCAS {
				if _, err := prepare("new"); !errors.Is(err, ErrPrecondition) {
					t.Fatalf("CAS after cleanup: %v", err)
				}
			}
		})
	}
}

func TestPendingReplicaStatusDoesNotConfuseConsecutiveRequests(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	key := testKey(1)
	for i := uint64(1); i <= 2; i++ {
		binding := ReplicaBinding{Epoch: 1, Sequence: i, SetHash: [32]byte{1}}
		id := testID(i)
		if _, err := h.PrepareMutation(opPut, key, 0, 1, bytes.NewBufferString("x"), nil, Options{RequestID: id}, binding); err != nil {
			t.Fatal(err)
		}
		if err := h.AbortReplicaPending(id, binding, 409); err != nil {
			t.Fatal(err)
		}
		if _, ok, err := h.PendingReplicaStatus(id); err != nil || !ok {
			t.Fatalf("lost pending abort %v", err)
		}
		if i == 2 {
			if _, ok, err := h.PendingReplicaStatus(testID(1)); err != nil || ok {
				t.Fatalf("settled abort became pending again %v", err)
			}
		}
		if err := h.FinishReplicaAbort(id, binding); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReplicaStartupSkipsSettledHistory(t *testing.T) {
	v, disk := memoryVolume(t, 8<<20)
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	binding := ReplicaBinding{Epoch: 1, SetHash: [32]byte{4}}
	for i := 1; i <= 140; i++ {
		binding.Sequence = uint64(i)
		id := testID(uint64(i))
		op := uint8(opAppend)
		if i == 139 {
			op = opPut
		}
		if _, err = h.PrepareMutation(op, testKey(uint64(i)), 0, 1, bytes.NewBufferString("v"), nil, Options{RequestID: id}, binding); err != nil {
			t.Fatal(i, err)
		}
		if i == 140 {
			break
		}
		if err = h.DecideReplica(id, binding); err != nil {
			t.Fatal(err)
		}
		if _, err = h.PublishPrimaryReplica(id, binding, Options{}); err != nil {
			t.Fatal(err)
		}
	}
	h.Close()
	v = reopen(t, v, disk)
	if err = v.Scrub(); err != nil {
		t.Fatal(err)
	}
	if v.Header().ReplicaSequence != 140 {
		t.Fatal("lost sequence", v.Header().ReplicaSequence)
	}
	h, err = v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	var ids []ID
	if err = h.ScanReplicaWork(func(r ReplicaRecord) error { ids = append(ids, r.Request.ID); return nil }); err != nil || len(ids) != 2 || ids[0] != testID(140) || ids[1] != testID(139) {
		t.Fatal(ids, err)
	}
	if _, err = h.ForgetRequestsAccepted([]ID{testID(139)}); err != nil {
		t.Fatal(err)
	}
	ids = nil
	if err = h.ScanReplicaWork(func(r ReplicaRecord) error { ids = append(ids, r.Request.ID); return nil }); err != nil || len(ids) != 1 || ids[0] != testID(140) {
		t.Fatal(ids, err)
	}
}

func TestReplicaBorrowedPutReceipt(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	data := make([]byte, BlockSize)
	for i := range data {
		data[i] = byte(i >> 5)
	}
	k, id := testKey(9), testID(81)
	binding := ReplicaBinding{Epoch: 1, Sequence: 1, SetHash: [32]byte{4}}
	prepare := func(r io.Reader) (Result, error) {
		return h.PrepareMutation(opPut, k, 0, uint64(len(data)), r, nil, Options{RequestID: id, Accepted: true}, binding)
	}
	first, err := prepare(bytes.NewBuffer(data))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := prepare(bytes.NewReader(data)); err != nil || got != first {
		t.Fatalf("stream replay: %v %v", got, err)
	}
	data[len(data)-1] ^= 1
	if _, err := prepare(bytes.NewBuffer(data)); !errors.Is(err, ErrRequestID) {
		t.Fatalf("different retry: %v", err)
	}
}
