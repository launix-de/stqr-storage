// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"github.com/gorilla/websocket"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type countedSource struct {
	*bytes.Reader
	read uint64
}

func (s *countedSource) Read(p []byte) (int, error) {
	n, e := s.Reader.Read(p)
	s.read += uint64(n)
	return n, e
}
func TestDigestTrailerAndLegacyRoundTripNoTemporaryFiles(t *testing.T) {
	for _, tc := range []struct {
		name string
		caps uint64
	}{{"legacy", 0}, {"trailer", CapabilityDigestTrailer}, {"raw", CapabilityDigestTrailer | CapabilityRawTransfer}} {
		t.Run(tc.name, func(t *testing.T) {
			bad := filepath.Join(t.TempDir(), "not-a-directory")
			if e := os.WriteFile(bad, nil, 0600); e != nil {
				t.Fatal(e)
			}
			t.Setenv("TMPDIR", bad)
			peer, host := newWirePeer(t)
			peer.helloCaps.Store(tc.caps)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c, e := Dial(ctx, host.URL, "user", "credential", peer.bucket, "fs")
			if e != nil {
				t.Fatal(e)
			}
			defer c.Close()
			if _, err := c.Put(ctx, ObjectID{46}, []byte("tiny"), PutOptions{}); err != nil {
				t.Fatal(err)
			}
			if data, _, err := c.Get(ctx, ObjectID{46}); err != nil || string(data) != "tiny" {
				t.Fatal("inline", err)
			}
			data := bytes.Repeat([]byte("trailer-wire"), 200000)
			src := &countedSource{Reader: bytes.NewReader(data)}
			if _, e = c.PutFrom(ctx, ObjectID{47}, src, uint64(len(data)), PutOptions{}); e != nil {
				t.Fatal(e)
			}
			passes := uint64(2)
			if tc.caps&CapabilityDigestTrailer != 0 {
				passes = 1
			}
			if src.read != uint64(len(data))*passes {
				t.Fatalf("read %d bytes; want %d passes", src.read, passes)
			}
			var out bytes.Buffer
			if _, e = c.GetTo(ctx, ObjectID{47}, &out); e != nil {
				t.Fatal(e)
			}
			if !bytes.Equal(out.Bytes(), data) {
				t.Fatal("wrong streamed data")
			}
			peer.corruptRead.Store(true)
			if _, e = c.GetTo(ctx, ObjectID{47}, io.Discard); !errors.Is(e, ErrProtocol) {
				t.Fatalf("corrupt END digest accepted: %v", e)
			}
		})
	}
}
func TestReplaySourceRejectsOversizeOneShotBeforeConsumption(t *testing.T) {
	_, e := newReplaySource(context.Background(), failingReader{}, maxBufferedObject+1)
	if !errors.Is(e, ErrTooLarge) {
		t.Fatal(e)
	}
}

type pausedSink struct {
	entered, release chan struct{}
	once             sync.Once
}

func (s *pausedSink) Write(p []byte) (int, error) {
	s.once.Do(func() { close(s.entered) })
	<-s.release
	return len(p), nil
}
func TestStreamSlowSinkDoesNotBlockIndependentReply(t *testing.T) {
	peer, host := newWirePeer(t)
	peer.helloCaps.Store(CapabilityDigestTrailer)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	c, e := Dial(ctx, host.URL, "user", "credential", peer.bucket, "fs")
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	payload := bytes.Repeat([]byte("s"), 2*transferChunk)
	if _, e = c.Put(ctx, ObjectID{48}, payload, PutOptions{}); e != nil {
		t.Fatal(e)
	}
	sink := &pausedSink{entered: make(chan struct{}), release: make(chan struct{})}
	var released sync.Once
	release := func() { released.Do(func() { close(sink.release) }) }
	defer release()
	done := make(chan error, 1)
	go func() { _, e := c.GetTo(ctx, ObjectID{48}, sink); done <- e }()
	select {
	case <-sink.entered:
	case <-ctx.Done():
		t.Fatal("sink did not start")
	}
	statctx, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	if _, e = c.Stat(statctx, ObjectID{48}); e != nil {
		t.Fatalf("slow stream blocked unrelated STAT: %v", e)
	}
	select {
	case e := <-done:
		t.Fatalf("stream completed while sink blocked: %v", e)
	default:
	}
	release()
	select {
	case e := <-done:
		if e != nil {
			t.Fatalf("stream did not finish after releasing sink: %v", e)
		}
	case <-ctx.Done():
		t.Fatal("released sink remained blocked")
	}
}

type noticedSink struct {
	bytes.Buffer
	once    sync.Once
	written chan struct{}
}

func (w *noticedSink) Write(p []byte) (int, error) {
	n, e := w.Buffer.Write(p)
	w.once.Do(func() { close(w.written) })
	return n, e
}
func TestStreamDisconnectDoesNotReplayAlreadyDeliveredPrefix(t *testing.T) {
	written := make(chan struct{})
	var reads atomic.Int64
	host := newSignedTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, e := (&websocket.Upgrader{Subprotocols: []string{"stqr.v2"}}).Upgrade(w, r, nil)
		if e != nil {
			return
		}
		defer conn.Close()
		send := func(m Message) { _ = conn.WriteMessage(websocket.BinaryMessage, EncodeMessage(m)) }
		for {
			_, raw, e := conn.ReadMessage()
			if e != nil {
				return
			}
			m, e := DecodeMessage(raw)
			if e != nil {
				return
			}
			if m.Opcode == Hello {
				body := Encoder{}
				body.U16(2)
				body.U64(CapabilityDigestTrailer)
				body.ID(ID{1})
				body.ID(ID{2})
				body.U64(1)
				body.U64(1)
				send(Message{Kind: Response, Opcode: Hello, ID: m.ID, Body: ResponseBody(200, body.B, "")})
				continue
			}
			if m.Opcode != objectGet {
				return
			}
			reads.Add(1)
			begin := Encoder{}
			begin.ID(m.ID)
			begin.U64(2)
			begin.Bool(false)
			begin.Bool(false)
			send(Message{Kind: Push, Opcode: 13, ID: NewRequestID(), Body: begin.B})
			chunk := Encoder{}
			chunk.ID(m.ID)
			chunk.U64(0)
			chunk.U64(0)
			chunk.Blob([]byte("x"))
			send(Message{Kind: Push, Opcode: 5, ID: NewRequestID(), Body: chunk.B})
			select {
			case <-written:
			case <-time.After(2 * time.Second):
				return
			}
			return
		}
	}))
	defer host.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, e := Dial(ctx, host.URL, "user", "password", ID{7}, "fs")
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	sink := &noticedSink{written: written}
	_, e = c.GetTo(ctx, ObjectID{9}, sink)
	if e == nil || errors.Is(e, context.DeadlineExceeded) {
		t.Fatalf("partial read failure retried/hidden: %v", e)
	}
	if sink.String() != "x" || reads.Load() != 1 {
		t.Fatalf("replayed stream prefix: %q,requests%d", sink.String(), reads.Load())
	}
}

type interruptedSource struct{ *bytes.Reader }

func (s interruptedSource) Read(p []byte) (int, error) {
	at, _ := s.Reader.Seek(0, io.SeekCurrent)
	if at >= transferChunk {
		return 0, io.ErrClosedPipe
	}
	return s.Reader.Read(p)
}
func TestStreamUploadSourceFailureCancelsWithoutReplay(t *testing.T) {
	peer, host := newWirePeer(t)
	peer.helloCaps.Store(CapabilityDigestTrailer)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, e := Dial(ctx, host.URL, "user", "credential", peer.bucket, "fs")
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	id := NewRequestID()
	_, e = c.PutFrom(ctx, ObjectID{51}, interruptedSource{bytes.NewReader(make([]byte, 2*transferChunk))}, 2*transferChunk, PutOptions{RequestID: id})
	var unknown *UnknownOutcomeError
	if !errors.As(e, &unknown) || unknown.RequestID != id || !errors.Is(e, io.ErrClosedPipe) {
		t.Fatalf("source failure lost unknown outcome: %v", e)
	}
	for peer.cancels.Load() == 0 {
		select {
		case <-ctx.Done():
			t.Fatal("partial upload never cancelled")
		case <-time.After(time.Millisecond):
		}
	}
	if peer.commits.Load() != 0 || peer.nativeHeaders.Load() != 1 {
		t.Fatal("source failure published or replayed mutation")
	}
}
