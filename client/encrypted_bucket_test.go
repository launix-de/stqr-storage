// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"testing"
	"time"
)

func encryptedBucketInfoFixture(id BucketID, encrypted bool, packed, public string) []byte {
	e := Encoder{}
	e.ID(id)
	e.U64(1)
	e.Text("encrypted-fixture")
	e.U8(0) // active
	e.U8(0) // hdd
	e.U8(0) // count
	e.U8(0) // single
	e.U16(1)
	e.U16(0)
	e.U16(0)
	e.Bool(false)
	e.U16(0)
	e.U64(0)
	e.U8(0) // logical quota
	e.U64(0)
	e.Bool(true)
	e.U64(0)
	e.U32(0)
	e.U32(uint32(BucketAccessReadWrite))
	e.Bool(encrypted)
	e.Text(packed)
	e.Text(public)
	return e.B
}

func TestEncryptedBucketInfoRequiresCompleteKey(t *testing.T) {
	id := BucketID{3}
	_, public, err := DeriveCredential("fixture-password", [16]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	var key [32]byte
	key[0] = 9
	frame, err := SealForCredential(public, key[:])
	if err != nil {
		t.Fatal(err)
	}
	packed := hex.EncodeToString(frame)
	for _, tc := range []struct {
		name    string
		packed  string
		public  string
		wantErr bool
	}{
		{"valid", packed, public, false},
		{"missing packed key", "", public, true},
		{"missing public key", packed, "", true},
		{"bad hex", "xyz", public, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			security, err := decodeBucketSecurity(encryptedBucketInfoFixture(id, true, tc.packed, tc.public), id, true)
			if (err != nil) != tc.wantErr {
				t.Fatalf("decode err=%v, wantErr=%v", err, tc.wantErr)
			}
			if !tc.wantErr && (!security.encrypted || security.packedKey != packed) {
				t.Fatal("encrypted bucket security lost")
			}
		})
	}
	if _, err := decodeBucketSecurity(encryptedBucketInfoFixture(id, false, packed, ""), id, true); err == nil {
		t.Fatal("raw bucket accepted a packed key")
	}
}

func TestEncryptedBucketWirePutReadCiphertext(t *testing.T) {
	peer, server := newWirePeer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := Dial(ctx, server.URL, "user", "credential", peer.bucket, "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var key [32]byte
	for i := range key {
		key[i] = byte(i + 1)
	}
	c.mu.Lock()
	c.encrypted, c.encryptionKey = true, key
	c.mu.Unlock()
	id := ObjectID{5}
	cleartext := bytes.Repeat([]byte("secret-pattern"), 12000)
	info, err := c.Put(ctx, id, cleartext, PutOptions{})
	if err != nil || info.Length != uint64(len(cleartext)) {
		t.Fatalf("put encrypted object: %+v %v", info, err)
	}
	peer.mu.Lock()
	wire := bytes.Clone(peer.data[encryptObjectID(key, id)])
	_, plainAddressExists := peer.data[id]
	peer.mu.Unlock()
	if plainAddressExists || len(wire) <= len(cleartext) || bytes.Contains(wire, []byte("secret-pattern")) {
		t.Fatal("server received clear object ID or payload")
	}
	reads := peer.readRequests.Load()
	got, info, err := c.Get(ctx, id)
	if err != nil || !bytes.Equal(got, cleartext) || info.Length != uint64(len(cleartext)) {
		t.Fatalf("get encrypted object: %+v %v", info, err)
	}
	if got := peer.readRequests.Load() - reads; got != 1 {
		t.Fatalf("full encrypted read used %d GET requests, want one", got)
	}
	reads = peer.readRequests.Load()
	segment, _, err := c.GetRange(ctx, id, encryptedBlockSize-11, 40)
	if err != nil || !bytes.Equal(segment, cleartext[encryptedBlockSize-11:encryptedBlockSize+29]) {
		t.Fatalf("range crossing block boundary: %v", err)
	}
	if got := peer.readRequests.Load() - reads; got != 1 {
		t.Fatalf("cross-frame encrypted read used %d GET requests, want one", got)
	}
}

func TestEncryptedAlignedPutRangeWritesFramesWithoutRead(t *testing.T) {
	peer, server := newWirePeer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := Dial(ctx, server.URL, "user", "credential", peer.bucket, "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var key [32]byte
	key[0] = 91
	c.mu.Lock()
	c.encrypted, c.encryptionKey = true, key
	c.mu.Unlock()
	id := ObjectID{17}
	initial := bytes.Repeat([]byte{0x41}, 3*encryptedBlockSize)
	if _, err := c.Put(ctx, id, initial, PutOptions{}); err != nil {
		t.Fatal(err)
	}
	wireID := encryptObjectID(key, id)
	peer.mu.Lock()
	before := bytes.Clone(peer.data[wireID])
	peer.mu.Unlock()
	reads := peer.readRequests.Load()
	replacement := bytes.Repeat([]byte{0x42}, encryptedBlockSize)
	info, err := c.PutRange(ctx, id, encryptedBlockSize, replacement, PutOptions{})
	if err != nil || info.Length != uint64(len(initial)) {
		t.Fatalf("aligned PutRange: %+v %v", info, err)
	}
	if peer.readRequests.Load() != reads {
		t.Fatal("aligned PutRange read old frames")
	}
	peer.mu.Lock()
	after := bytes.Clone(peer.data[wireID])
	peer.mu.Unlock()
	if !bytes.Equal(before[:encryptedFullFrameSize], after[:encryptedFullFrameSize]) || !bytes.Equal(before[2*encryptedFullFrameSize:], after[2*encryptedFullFrameSize:]) {
		t.Fatal("aligned PutRange changed unaffected frames")
	}
	opened, err := decryptObjectBytes(key, id, after)
	if err != nil || !bytes.Equal(opened[encryptedBlockSize:2*encryptedBlockSize], replacement) {
		t.Fatalf("aligned PutRange payload: %v", err)
	}
}

func TestEncryptedBucketLargeAppendFrom(t *testing.T) {
	peer, server := newWirePeer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := Dial(ctx, server.URL, "user", "credential", peer.bucket, "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var key [32]byte
	key[0] = 77
	c.mu.Lock()
	c.encrypted, c.encryptionKey = true, key
	c.mu.Unlock()
	id := ObjectID{11}
	initial := []byte("old-tail")
	if _, err := c.Put(ctx, id, initial, PutOptions{}); err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("streaming-append-data"), (17<<20)/len("streaming-append-data")+1)
	data = data[:17<<20]
	requestID := NewRequestID()
	result, err := c.AppendFrom(ctx, id, bytes.NewReader(data), uint64(len(data)), AppendOptions{RequestID: requestID})
	if err != nil || result.StartOffset != uint64(len(initial)) || result.Length != uint64(len(initial)+len(data)) {
		t.Fatalf("large append: %+v %v", result, err)
	}
	replayed, err := c.AppendFrom(ctx, id, bytes.NewReader(data), uint64(len(data)), AppendOptions{RequestID: requestID})
	if err != nil || replayed.StartOffset != result.StartOffset || replayed.Length != result.Length {
		t.Fatalf("large append replay: %+v %v", replayed, err)
	}
	data[0] ^= 1
	_, err = c.AppendFrom(ctx, id, bytes.NewReader(data), uint64(len(data)), AppendOptions{RequestID: requestID})
	data[0] ^= 1
	if !errors.Is(err, ErrPrecondition) {
		t.Fatalf("changed payload reused a completed append request: %v", err)
	}
	peer.mu.Lock()
	wire := bytes.Clone(peer.data[encryptObjectID(key, id)])
	peer.mu.Unlock()
	opened, err := decryptObjectBytes(key, id, wire)
	if err != nil || !bytes.Equal(opened, append(initial, data...)) {
		t.Fatalf("large streamed append did not preserve data: %v", err)
	}
	plainLength := uint64(len(opened))
	conditionOffset := plainLength - 32
	var selected bytes.Buffer
	info, err := c.GetRangeToMatching(ctx, id, 3, 90000, ReadCondition{Length: &plainLength, Offset: conditionOffset, Bytes: opened[conditionOffset:]}, &selected)
	if err != nil || info.Length != plainLength || !bytes.Equal(selected.Bytes(), opened[3:90003]) {
		t.Fatalf("bounded conditional encrypted read: %+v %v", info, err)
	}
}

func TestEncryptedRangeBudget(t *testing.T) {
	peer, server := newWirePeer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := Dial(ctx, server.URL, "user", "credential", peer.bucket, "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	key, id := [32]byte{1}, ObjectID{7}
	c.mu.Lock()
	c.encrypted, c.encryptionKey = true, key
	c.mu.Unlock()
	data := make([]byte, 1<<20)
	for i := range data {
		data[i] = byte(i * 37)
	}
	if _, err = c.Put(ctx, id, data, PutOptions{}); err != nil {
		t.Fatal(err)
	}
	ref, _, err := c.Get(ctx, id)
	if err != nil || !bytes.Equal(ref, data) {
		t.Fatal("reference", err)
	}
	for _, stream := range []bool{false, true} {
		for _, r := range [][3]uint64{{255 * 4096, 4096, 1}, {9, 4087, 1}, {4095, 8194, 4}, {12, 0, 0}, {1048575, 20, 1}, {1048576, 1, 0}, {1048577, 1, 0}} {
			off, n, frames := r[0], r[1], r[2]
			before := peer.readBytes.Load()
			var out []byte
			var info ObjectInfo
			if stream {
				var buf bytes.Buffer
				info, err = c.GetRangeTo(ctx, id, off, n, &buf)
				out = buf.Bytes()
			} else {
				out, info, err = c.GetRange(ctx, id, off, n)
			}
			size := uint64(len(ref))
			got := peer.readBytes.Load() - before
			if err != nil || info.Length != size || !bytes.Equal(out, ref[min(size, off):min(size, off+n)]) || got != frames*encryptedFullFrameSize {
				t.Fatalf("stream=%v range=%v got %d payload bytes, length=%d output=%d err=%v", stream, r, got, info.Length, len(out), err)
			}
		}
	}
	peer.mu.Lock()
	peer.data[encryptObjectID(key, id)][encryptedFullFrameSize+18] ^= 1
	peer.mu.Unlock()
	var buf bytes.Buffer
	if _, err = c.GetRangeTo(ctx, id, 4096, 1, &buf); err == nil || buf.Len() != 0 {
		t.Fatal("exposed corrupt frame", err)
	}
	if p, _, e := c.GetRange(ctx, id, 4096, 1); e == nil || len(p) != 0 {
		t.Fatal("accepted corrupt frame", e)
	}
}

func TestEncryptedRangeOneDecision(t *testing.T) {
	peer, server := newWirePeer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c, err := Dial(ctx, server.URL, "user", "credential", peer.bucket, "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// The wire fixture has no credential catalog. Install the key locally,
	// allowing one reconnect after the injected missing acknowledgement.
	c.mu.Lock()
	c.encrypted, c.encryptionKey, c.securityKnown = true, [32]byte{27}, false
	c.mu.Unlock()
	id := ObjectID{8}
	old := bytes.Repeat([]byte{'A'}, 2<<20)
	next := bytes.Repeat([]byte{'B'}, len(old))
	if _, err := c.Put(ctx, id, old, PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutRangeFrom(ctx, id, 0, bytes.NewReader(next[:1<<20]), 1<<20+1, PutOptions{}); err == nil {
		t.Fatal("short input accepted")
	}
	if _, err := c.PutRange(ctx, id, 0, next, PutOptions{CompareOffset: 1 << 20, Compare: []byte{'X'}}); !errors.Is(err, ErrPrecondition) {
		t.Fatal("comparison", err)
	}
	if got, _, err := c.Get(ctx, id); err != nil || !bytes.Equal(got, old) {
		t.Fatal("failed write changed data", err)
	}
	if peer.commits.Load() != 1 {
		t.Fatal("partial publication")
	}
	for _, stream := range []bool{false, true} {
		before := peer.commits.Load()
		opt := PutOptions{RequestID: NewRequestID()}
		if stream {
			peer.dropNext.Store(true)
		}
		done := make(chan error, 1)
		go func() {
			var err error
			if stream {
				_, err = c.PutRangeFrom(ctx, id, 0, bytes.NewReader(next), uint64(len(next)), opt)
			} else {
				_, err = c.PutRange(ctx, id, 0, next, opt)
			}
			done <- err
		}()
		got, _, readErr := c.Get(ctx, id)
		if err := <-done; err != nil {
			t.Fatal("range update", err)
		}
		if readErr != nil || !bytes.Equal(got, old) && !bytes.Equal(got, next) {
			t.Fatal("mixed read", readErr)
		}
		if got, _, err = c.Get(ctx, id); err != nil || !bytes.Equal(got, next) {
			t.Fatal("wrong result", err)
		}
		peer.mu.Lock()
		seen := peer.seen[opt.RequestID]
		peer.mu.Unlock()
		if peer.commits.Load() != before+1 || seen != map[bool]int{false: 1, true: 2}[stream] {
			t.Fatalf("stream=%v: commits %d, attempts %d", stream, peer.commits.Load()-before, seen)
		}
		old, next = next, old
	}
}
