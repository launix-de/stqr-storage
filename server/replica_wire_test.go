// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestReplicaDeliveryWire(t *testing.T) {
	h := replicaHeader{Schema: 1, Volume: volume.ID{1}, Deferred: true, Opcode: 1, Length: 99999,
		Request: volume.RequestRecord{ID: volume.ID{2}, Key: volume.Key{Bucket: volume.ID{3}, Object: volume.ObjectID{31: 4}}, Fingerprint: [32]byte{31: 5}, Result: volume.Result{Info: volume.Info{Length: 99999, Generation: 6}}},
		Binding: volume.ReplicaBinding{Epoch: 7, Sequence: 8, SetHash: [32]byte{31: 9}},
		Options: volume.Options{Accepted: true, Generation: 6, RequestID: volume.ID{2}}}
	for _, delta := range []bool{false, true} {
		if delta {
			h.Opcode, h.OwnerOperation, h.Offset, h.Request.Result.Offset = 2, 6, 9, 9
			h.Length -= 9
			h.Base = &volume.Info{Generation: 5, Length: 99999}
		}
		raw := encodeReplicaHeader(h, true)
		if raw[0] != 2 {
			t.Fatal("did not use compact encoding")
		}
		var out replicaHeader
		if err := decodeReplicaHeader(raw, &out); err != nil || !reflect.DeepEqual(h, out) {
			t.Fatalf("round trip: %v %+v", err, out)
		}
		if decodeReplicaHeader(raw[:len(raw)-1], new(replicaHeader)) == nil || decodeReplicaHeader(append(raw, 1), new(replicaHeader)) == nil {
			t.Fatal("invalid header size accepted")
		}
	}
}

func TestReplicaDeliveryIndependentStreams(t *testing.T) {
	r := newReplicaManager(testServer(t))
	entry := client.RangeEntry{Locations: []client.Location{{Node: client.ID{1}}, {Node: client.ID{2}, Role: 1}, {Node: client.ID{3}, Role: 1}}}
	data := bytes.Repeat([]byte("abcd"), 300000)
	h := replicaHeader{Deferred: true, Opcode: 1, Length: uint64(len(data))}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	advanced := make(chan struct{})
	var next [4]uint64
	r.call = func(ctx context.Context, node client.ID, op uint16, body []byte) ([]byte, error) {
		d := client.Decoder{B: body}
		d.Blob()
		offset, part := d.U64(), d.Blob()
		if op != peerReplicaChunk || d.Done() != nil || offset != next[node[0]] || !bytes.Equal(data[offset:offset+uint64(len(part))], part) {
			return nil, client.ErrProtocol
		}
		if node[0] == 2 && offset == 0 {
			select {
			case <-advanced:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		next[node[0]] += uint64(len(part))
		if next[node[0]] == h.Length {
			if node[0] == 3 {
				close(advanced)
			}
			return (client.CommitMark{Boot: node, Sequence: 1}).MarshalBinary(), nil
		}
		return nil, nil
	}
	if err := r.sendDeferred(ctx, entry, h, bytes.NewReader(data), true); err != nil {
		t.Fatal(err)
	}
	if next[2] != h.Length || next[3] != h.Length {
		t.Fatal(next)
	}
}

func TestReplicaDeliveryFrameOwnership(t *testing.T) {
	ws := &wsSession{responses: make(chan []byte, 1)}
	var e client.Encoder
	e.Blob([]byte("header"))
	e.U64(0)
	e.Blob(make([]byte, 1<<20))
	wire := append(make([]byte, 20), e.B...)
	f := &replicaFrame{context.Background(), wire}
	m := client.Message{Kind: client.Request, Opcode: peerReplicaChunk, ID: client.NewRequestID(), Body: wire[20:]}
	if err := ws.queueMessage(f, m); err != nil {
		t.Fatal(err)
	}
	sent := <-ws.responses
	defer ws.releaseOutputMemory(sent)
	if f.wire != nil || &wire[0] != &sent[0] || !bytes.Equal(sent, client.EncodeMessage(m)) {
		t.Fatal("lost frame ownership")
	}
	if n := mutationCapacity(m, m.Body[:32], nil); n != len(m.Body) {
		t.Fatal(n)
	}
	if n := mutationCapacity(m, m.Body[:2], nil); n != 0 {
		t.Fatal(n)
	}
	received, buffer, err := ws.readMemoryMessage(bytes.NewReader(sent))
	if err != nil {
		t.Fatal(err)
	}
	defer buffer.release()
	if buffer.slot != &ws.memory.chunk || buffer.owned == nil {
		t.Fatal("replica chunk did not use the reusable receive slot")
	}
	if !bytes.Equal(received.Body, m.Body) || cap(received.Body) != len(m.Body) {
		t.Fatal("unexpected receive capacity or payload")
	}
}

func TestReplicaDeliveryPredicateFallback(t *testing.T) {
	h := replicaHeader{Schema: 1, Opcode: 2, Offset: 7, Inline: true, Length: 3, Options: volume.Options{Compare: []byte{}, CompareOffset: 1, CreateOnly: true}}
	for _, compact := range []bool{false, true} {
		raw := encodeReplicaHeader(h, compact)
		var out replicaHeader
		if raw[0] == 2 || decodeReplicaHeader(raw, &out) != nil || !reflect.DeepEqual(h, out) {
			t.Fatal("lost conditional options")
		}
	}
}
