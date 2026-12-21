// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"testing"
)

func legacyCompactFixture(t *testing.T, d VolumeIO) (Key, ID, Result) {
	t.Helper()
	v, err := Format(d, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	legacy := v.Header()
	legacy.Format = 5
	v.mu.Lock()
	err = v.publish(legacy)
	v.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	k, request := testKey(9), testID(19)
	if _, err = testPut(v, k, []byte("version:1.0"), Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err = testPut(v, testKey(10), []byte("small"), Options{}); err != nil {
		t.Fatal(err)
	}
	result, err := testAppend(v, k, []byte("!"), Options{RequestID: request})
	if err != nil {
		t.Fatal(err)
	}
	if err = v.Close(); err != nil {
		t.Fatal(err)
	}
	return k, request, result
}

func verifyCompactUpgrade(t *testing.T, v *Volume, k Key, request ID, result Result) {
	t.Helper()
	if v.sb.Format != FormatVersion || v.sb.UpgradePending || v.sb.ReceiptRoot == 0 {
		t.Fatalf("upgrade incomplete: %+v", v.sb)
	}
	mustGet(t, v, k, []byte("version:1.0!"))
	tiny, err := v.loadObject(testKey(10))
	if err != nil || !tiny.Inline || tiny.Size != 21 {
		t.Fatalf("legacy small object was not compacted: %+v %v", tiny, err)
	}
	mustGet(t, v, testKey(10), []byte("small"))
	oldPointer, err := v.lookupView(requestKey(request))
	if err != nil || oldPointer != 0 {
		t.Fatalf("receipt remained in object tree: %d %v", oldPointer, err)
	}
	newPointer, err := v.receiptPointer(request)
	if err != nil || newPointer == 0 {
		t.Fatalf("receipt missing in separate tree: %d %v", newPointer, err)
	}
	retry, err := testAppend(v, k, []byte("!"), Options{RequestID: request})
	if err != nil || retry != result {
		t.Fatalf("append replay changed: %+v %v, want %+v", retry, err, result)
	}
	mustGet(t, v, k, []byte("version:1.0!"))
}

func TestLegacyVolumeUpgradesObjectsAndReceiptsOnOpen(t *testing.T) {
	d := newCrash(2 << 20)
	k, request, result := legacyCompactFixture(t, d)
	v, err := Open(d, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	verifyCompactUpgrade(t, v, k, request, result)
	if err = v.Close(); err != nil {
		t.Fatal(err)
	}
	v, err = Open(d.crash(), OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	verifyCompactUpgrade(t, v, k, request, result)
}

func TestLegacyVolumeUpgradeResumesAfterWriteFailure(t *testing.T) {
	failures := 0
	for cut := 1; cut <= 24; cut++ {
		d := newCrash(2 << 20)
		k, request, result := legacyCompactFixture(t, d)
		d.fail = d.steps + cut
		v, err := Open(d, OpenOptions{})
		if err == nil {
			v.Close()
			continue
		}
		failures++
		recovered, err := Open(d.crash(), OpenOptions{})
		if err != nil {
			t.Fatalf("cut %d: recovery: %v", cut, err)
		}
		verifyCompactUpgrade(t, recovered, k, request, result)
		if err := recovered.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if failures == 0 {
		t.Fatal("fault injection never interrupted an upgrade")
	}
}

func TestNearlyFullLegacyVolumeUpgradesInPlace(t *testing.T) {
	d := newCrash(512 << 10)
	v, err := Format(d, FormatOptions{Class: SSD})
	if err != nil {
		t.Fatal(err)
	}
	legacy := v.Header()
	legacy.Format = 5
	v.mu.Lock()
	err = v.publish(legacy)
	v.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	appendID := testID(99999)
	appendResult, err := testAppend(v, testKey(0), []byte("log"), Options{RequestID: appendID})
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for i := 1; i <= 10000; i++ {
		_, err = testPut(v, testKey(uint64(i)), []byte("x"), Options{})
		if errors.Is(err, ErrFull) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		count++
	}
	if count < 100 || err == nil {
		t.Fatalf("fixture did not fill the old format: %d %v", count, err)
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	v, err = Open(d.crash(), OpenOptions{})
	if err != nil {
		t.Fatal("in-place upgrade of near-full volume", err)
	}
	defer v.Close()
	if v.sb.Format != FormatVersion || !v.sb.UpgradePending || v.sb.ReceiptRoot != 0 {
		t.Fatal("full volume did not retain a readable upgrade state")
	}
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	records, err := h.ScanRequestRecords(nil, 2)
	h.Close()
	if err != nil || len(records) != 1 || records[0].ID != appendID {
		t.Fatal("pending upgrade hid legacy append receipt", records, err)
	}
	mustGet(t, v, testKey(1), []byte("x"))
	mustGet(t, v, testKey(uint64(count)), []byte("x"))
	if retry, err := testAppend(v, testKey(0), []byte("log"), Options{RequestID: appendID}); err != nil || retry != appendResult {
		t.Fatal("append receipt lost during near-full upgrade", retry, err)
	}
}

func TestPendingUpgradeReadsReceiptsFromBothTrees(t *testing.T) {
	v, _ := memoryVolume(t, 2<<20)
	header := v.Header()
	header.UpgradePending = true
	v.mu.Lock()
	err := v.publish(header)
	v.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	first, second := testID(20), testID(10)
	key := testKey(200)
	if _, err := testAppend(v, key, []byte("a"), Options{RequestID: first}); err != nil {
		t.Fatal(err)
	}
	if _, err := testAppend(v, key, []byte("b"), Options{RequestID: second}); err != nil {
		t.Fatal(err)
	}
	v.mu.Lock()
	off, err := v.lookup(requestKey(first))
	if err == nil {
		tx := v.transaction()
		err = tx.linkReceipt(first, off, key)
		if err == nil {
			err = tx.remove(&tx.sb.ObjectRoot, requestKey(first))
		}
		if err == nil {
			err = tx.commit(false)
		} else {
			tx.close()
		}
	}
	v.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	h, err := v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	records, err := h.ScanRequestRecords(nil, 2)
	h.Close()
	if err != nil || len(records) != 2 || records[0].ID != second || records[1].ID != first {
		t.Fatal("mixed receipt scan", records, err)
	}
	if retry, err := testAppend(v, key, []byte("b"), Options{RequestID: second}); err != nil || retry.Info.Length != 2 {
		t.Fatal("legacy receipt retry", retry, err)
	}
	h, err = v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	err = h.ForgetRequests([]ID{first, second})
	h.Close()
	if err != nil {
		t.Fatal("mixed receipt cleanup", err)
	}
	h, err = v.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	records, err = h.ScanRequestRecords(nil, 2)
	h.Close()
	if err != nil || len(records) != 0 {
		t.Fatal("mixed receipts remained after cleanup", records, err)
	}
}

func TestInlineRecordUsesNoSeparatePayload(t *testing.T) {
	v, _ := memoryVolume(t, 1<<20)
	k := testKey(13)
	value := []byte("version:1.0")
	if _, err := testPut(v, k, value, Options{RequestID: testID(13)}); err != nil {
		t.Fatal(err)
	}
	o, err := v.loadObject(k)
	if err != nil || !o.Inline || o.Size != uint64(16+len(value)) || v.sb.PayloadBytes != 0 || v.sb.ReceiptRoot != 0 {
		t.Fatalf("not inline: %+v %v, payload %d", o, err, v.sb.PayloadBytes)
	}
	mustGet(t, v, k, value)
	pin, err := v.PinRead(k, 0, uint64(len(value)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testPutRange(v, k, 0, []byte("V"), Options{}); err != nil {
		t.Fatal(err)
	}
	mustGet(t, v, k, []byte("Version:1.0"))
	old := make([]byte, len(value))
	if _, err := pin.ReadAt(old, 0); err != nil || string(old) != string(value) {
		t.Fatalf("inline preimage changed under pin: %q %v", old, err)
	}
	if err := pin.Close(); err != nil {
		t.Fatal(err)
	}
	updated, err := v.loadObject(k)
	if err != nil || !updated.Inline || v.sb.PayloadBytes != 0 {
		t.Fatalf("small ranged update left inline format: %+v %v, payload %d", updated, err, v.sb.PayloadBytes)
	}
}

func TestFormat6LegacyTableRetiredWithoutReadingPayload(t *testing.T) {
	v, d := memoryVolume(t, 8<<20)
	key := testKey(99)
	// Reproduce a format-6 two-block extent and its separate CRC allocation.
	payload := make([]byte, 2*BlockSize)
	payload[BlockSize+7] = 88
	v.mu.Lock()
	tx := v.transaction()
	tx.sb.Format = 6
	at, err := tx.alloc(uint64(len(payload)), false)
	if err != nil {
		t.Fatal(err)
	}
	table, err := tx.alloc(8, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = tx.writeBytes(at, payload); err != nil {
		t.Fatal(err)
	}
	var crcs [8]byte
	diskOrder.PutUint32(crcs[:], checksum(payload[:BlockSize]))
	diskOrder.PutUint32(crcs[4:], checksum(payload[BlockSize:]))
	if err = tx.patch(table, crcs[:]); err != nil {
		t.Fatal(err)
	}
	n := uint64(len(payload))
	o := &object{Info: Info{Length: n}, Spans: []dataSpan{{Location: at, Length: n, Stored: n, Capacity: n, Checksums: table}}}
	if err = tx.saveObject(key, o); err != nil {
		t.Fatal(err)
	}
	tx.sb.Objects, tx.sb.LogicalBytes = 1, n
	if err = tx.commit(false); err != nil {
		t.Fatal(err)
	}
	v.mu.Unlock()
	v = reopen(t, v, d)
	if v.Header().Format != FormatVersion || v.Header().UpgradePending {
		t.Fatal("format transition did not finish")
	}
	got, err := v.loadObject(key)
	if err != nil || got.Spans[0].Location != at || got.Spans[0].Checksums != table {
		t.Fatal("upgrade rewrote legacy extent", err)
	}
	mustGet(t, v, key, payload)
	before := testReadWorkBytes(v.IOStats())
	if _, err = testTrunc(v, key, BlockSize+10, Options{}); err != nil {
		t.Fatal(err)
	}
	if touched := testReadWorkBytes(v.IOStats()) - before; touched >= BlockSize {
		t.Fatalf("truncation read %d bytes", touched)
	}
	v = reopen(t, v, d)
	defer v.Close()
	mustGet(t, v, key, payload[:BlockSize+10])
	got, err = v.loadObject(key)
	if err != nil || got.Spans[0].Checksums != 0 {
		t.Fatal("legacy allocation retained", err)
	}
	assertFreeTree(t, v)
}
