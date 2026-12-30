// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

func TestRangeIntoWire(t *testing.T) {
	peer, host := newWirePeer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c, err := Dial(ctx, host.URL, "user", "credential", peer.bucket, "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	id := ObjectID{8}
	data := bytes.Repeat([]byte("abcd1234"), transferChunk/4)
	if _, err = c.Put(ctx, id, data, PutOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, request := range []context.Context{context.Background(), ctx} {
		for _, size := range []int{0, 7, 4096, transferChunk, transferChunk + 71} {
			dst := make([]byte, size+1)
			dst[size] = 93
			before := peer.readRequests.Load()
			n, info, err := c.GetRangeInto(request, id, 17, dst[:size])
			if err != nil || n != size || info.Length != uint64(len(data)) || dst[size] != 93 || !bytes.Equal(dst[:n], data[17:17+size]) || peer.readRequests.Load() != before+1 {
				t.Fatalf("size %d: n=%d length=%d err=%v requests=%d", size, n, info.Length, err, peer.readRequests.Load()-before)
			}
		}
	}
}

type rangeStall struct {
	entered, release chan struct{}
	*bytes.Reader
}

func (r *rangeStall) Read(p []byte) (int, error) {
	if r.Len() == 4096 {
		close(r.entered)
		<-r.release
	}
	return r.Reader.Read(p)
}

// Cancellation must return dst even if the socket stops after the prefix.
func TestRangeIntoCancellation(t *testing.T) {
	tr := &objectTransport{pending: map[ID]*pendingObject{}, send: make(chan outboundObject, 4), done: make(chan struct{})}
	c := &Client{transport: tr, done: make(chan struct{})}
	dst := make([]byte, 4097)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, _, err := c.GetRangeInto(ctx, ObjectID{9}, 0, dst); done <- err }()
	var out outboundObject
	select {
	case out = <-tr.send:
	case <-time.After(2 * time.Second):
		t.Fatal("missing request")
	}
	defer out.credit.Release()
	r := &rangeStall{make(chan struct{}), make(chan struct{}), bytes.NewReader(make([]byte, 4096))}
	drained := make(chan error, 1)
	go func() {
		handled, err := tr.readRangeInto(out.message, r, []byte{7}, 4096)
		if !handled {
			err = ErrProtocol
		}
		drained <- err
	}()
	select {
	case <-r.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("reader not reached")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		close(r.release)
		t.Fatal("request stuck behind stalled read")
	}
	for i := range dst {
		dst[i] = 0x55
	}
	close(r.release)
	if err := <-drained; err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(dst, bytes.Repeat([]byte{0x55}, len(dst))) {
		t.Fatal("reused target overwritten")
	}
	select {
	case out := <-tr.send:
		out.credit.Release()
	default:
	}
}

func TestRangeIntoBoundary(t *testing.T) {
	for _, size := range []int{2, 4} {
		target := &rangeTarget{data: make([]byte, 4)}
		p := &pendingObject{context: context.Background(), opcode: objectGetRange, sink: &observedSink{dst: target}}
		m := Message{Kind: Response, Opcode: objectGetRange}
		tr := &objectTransport{pending: map[ID]*pendingObject{m.ID: p}}
		ok, err := tr.readRangeInto(m, bytes.NewReader(make([]byte, size)), []byte{0}, 3)
		if !ok || !errors.Is(err, ErrProtocol) || target.direct || target.n != 0 {
			t.Fatal("invalid transfer accepted", size, err)
		}
	}
}

type rangeFSProbe struct{ FilesystemStore }

func (*rangeFSProbe) GetRange(context.Context, ObjectID, uint64, uint64) ([]byte, ObjectInfo, error) {
	panic("copied read")
}
func (*rangeFSProbe) GetRangeInto(_ context.Context, _ ObjectID, off uint64, dst []byte) (int, ObjectInfo, error) {
	if off != 19 {
		return 0, ObjectInfo{}, ErrRange
	}
	return copy(dst, "abc"), ObjectInfo{}, nil
}

func TestRangeIntoFilesystem(t *testing.T) {
	f := &Filesystem{store: &rangeFSProbe{}}
	dst := bytes.Repeat([]byte{1}, 5)
	seg := fsSegment{id: ObjectID{5}, offset: 17, length: 7}
	ctx := context.WithValue(context.Background(), fsSparsePageKey{}, true)
	if err := f.readSegment(ctx, seg, 0, dst, 2); err != nil || string(dst) != "abc\x00\x00" {
		t.Fatal(dst, err)
	}
	if err := f.readSegment(context.Background(), seg, 0, dst, 2); !errors.Is(err, ErrFSFormat) {
		t.Fatal("short nonsparse read accepted", err)
	}
}

func BenchmarkRangeInto(b *testing.B) {
	data := make([]byte, transferChunk)
	dst := make([]byte, len(data))
	m := Message{Kind: Response, ID: NewRequestID(), Opcode: objectGetRange}
	e := Encoder{}
	fixtureInfo(&e, 1, uint64(len(data)))
	e.U64(0)
	e.U64(uint64(len(data)))
	e.U64(uint64(len(data)))
	e.U8(0)
	e.U64(uint64(len(data)))
	e.Blob(data)
	m.Body = ResponseBody(206, e.B, "")
	wire := EncodeMessage(m)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, tc := range []struct {
		name string
		ctx  context.Context
	}{{"buffered", nil}, {"direct", context.Background()}, {"cancellable", ctx}} {
		b.Run(tc.name, func(b *testing.B) {
			target := &rangeTarget{data: dst}
			p := &pendingObject{context: tc.ctx, opcode: objectGetRange}
			if tc.ctx != nil {
				p.sink = &observedSink{dst: target}
			}
			tr := &objectTransport{pending: map[ID]*pendingObject{m.ID: p}}
			prefix := make([]byte, 128)
			reader := bytes.NewReader(wire)
			b.ReportAllocs()
			b.SetBytes(int64(len(data)))
			for b.Loop() {
				target.n, target.direct = 0, false
				reader.Reset(wire)
				got, err := tr.readReply(reader, prefix)
				if err != nil {
					b.Fatal(err)
				}
				if tc.ctx == nil {
					copy(dst, got.Body[len(got.Body)-len(data):])
				} else if !target.direct {
					b.Fatal("missed direct read")
				}
			}
		})
	}
}
