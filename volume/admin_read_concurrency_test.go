// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"testing"
)

type unlockedExportWriter struct {
	volume *Volume
	bytes.Buffer
}

func (w *unlockedExportWriter) Write(data []byte) (int, error) {
	if !w.volume.mu.TryLock() {
		return 0, errors.New("JSON writer called under volume metadata mutex")
	}
	w.volume.mu.Unlock()
	return w.Buffer.Write(data)
}
func TestAdministrativeExportAndScrubReleaseMetadataForPayload(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	key := testKey(1195)
	payload := bytes.Repeat([]byte("x"), 64<<10)
	if _, err := testPut(v, key, payload, Options{}); err != nil {
		t.Fatal(err)
	}
	old, err := v.loadObject(key)
	if err != nil {
		t.Fatal(err)
	}
	meter := v.dev.(*meteredIO)
	probe := &conditionLockProbe{VolumeIO: meter.VolumeIO, volume: v, start: old.Spans[0].Location, end: old.Spans[0].Location + old.Spans[0].Stored}
	meter.VolumeIO = probe
	before := v.IOStats()
	writer := &unlockedExportWriter{volume: v}
	if err = v.Export(writer); err != nil {
		t.Fatal("export", err)
	}
	if err = v.Scrub(); err != nil {
		t.Fatal("scrub", err)
	}
	after := v.IOStats()
	if after.WriteBytes != before.WriteBytes || after.SyncOps != before.SyncOps {
		t.Fatal("read-only administration wrote storage", before, after)
	}
	if probe.blocked.Load() {
		t.Fatal("administrative payload read held metadata mutex")
	}
	target, _ := memoryVolume(t, 16<<20)
	if err = target.Import(bytes.NewReader(writer.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	mustGet(t, target, key, payload)
}

func TestAdministrativeScanCallbacksRunOutsideMetadataAndHandleLocks(t *testing.T) {
	v, _ := memoryVolume(t, 16<<20)
	key := testKey(1196)
	if _, err := testPut(v, key, []byte("old"), Options{RequestID: testID(1196)}); err != nil {
		t.Fatal(err)
	}
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	next := key
	next.Object[31] ^= 1
	if _, err = h.PrepareMutation(opPut, next, 0, 1, bytes.NewReader([]byte("x")), nil, Options{RequestID: testID(1197)}, ReplicaBinding{Epoch: 1, Sequence: 1, SetHash: [32]byte{1}}); err != nil {
		t.Fatal(err)
	}
	check := func() error {
		if !v.mu.TryLock() {
			return errors.New("scan consumer held metadata mutex")
		}
		v.mu.Unlock()
		_, err := h.Stat(key)
		return err
	}
	calls := 0
	object := func(Key, Info) error { calls++; return check() }
	request := func(RequestRecord) error { calls++; return check() }
	replica := func(ReplicaRecord) error { calls++; return check() }
	for _, run := range []func() error{
		func() error { return h.Scan(key.Bucket, ObjectID{}, ObjectID{}, object) },
		func() error { return h.ScanRequests(request) },
		func() error { return h.ScanReplicas(replica) },
		func() error { return h.ScanPendingReplicas(replica) },
	} {
		before := calls
		if err := run(); err != nil {
			t.Fatal(err)
		}
		if calls == before {
			t.Fatal("fixture did not visit a record")
		}
	}
}
