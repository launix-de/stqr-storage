// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestIncomingTransferLocalSinkFailureIsNotRetried(t *testing.T) {
	testIncomingTransferLocalSinkFailure(t, false, false)
}
func TestIncomingTransferLocalSinkFailureKeepsWriteOutcomeUnknown(t *testing.T) {
	testIncomingTransferLocalSinkFailure(t, true, false)
}
func TestIncomingTransferLocalSinkFailureKeepsMaintenanceWriteUnknown(t *testing.T) {
	testIncomingTransferLocalSinkFailure(t, true, true)
}
func testIncomingTransferLocalSinkFailure(t *testing.T, pendingWrite, maintenance bool) {
	failure := &os.PathError{Op: "write", Path: "memory-sink", Err: syscall.ENOSPC}
	var requests, writes atomic.Int64
	writeSeen := make(chan struct{}, 1)
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{Subprotocols: []string{"stqr.v2"}}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			m, err := DecodeMessage(raw)
			if err != nil {
				t.Error(err)
				return
			}
			result := Encoder{}
			switch m.Opcode {
			case Hello:
				result.U16(2)
				result.U64(0)
				result.ID(ID{1})
				result.ID(ID{2})
				result.U64(1)
				result.U64(1)
				if err = conn.WriteMessage(websocket.BinaryMessage, EncodeMessage(Message{Kind: Response, Opcode: m.Opcode, ID: m.ID, Body: ResponseBody(200, result.B, "")})); err != nil {
					return
				}
			case objectPut:
				writes.Add(1)
				select {
				case writeSeen <- struct{}{}:
				default:
				}
				// Its missing confirmation must remain an unknown outcome.
			case objectGetRange:
				requests.Add(1)
				begin := Encoder{}
				begin.ID(m.ID)
				begin.U64(2 << 20)
				begin.B = append(begin.B, make([]byte, 32)...)
				begin.Bool(false)
				begin.Bool(false)
				if err = conn.WriteMessage(websocket.BinaryMessage, EncodeMessage(Message{Kind: Push, Opcode: 13, ID: NewRequestID(), Body: begin.B})); err != nil {
					return
				}
				chunk := Encoder{}
				chunk.ID(m.ID)
				chunk.U64(0)
				chunk.U64(0)
				chunk.Blob([]byte("x"))
				if err = conn.WriteMessage(websocket.BinaryMessage, EncodeMessage(Message{Kind: Push, Opcode: 5, ID: NewRequestID(), Body: chunk.B})); err != nil {
					return
				}

			case 7:
				// Cancellation after a failed local receive never authorizes replay.
			default:
				t.Errorf("unexpected opcode %x", m.Opcode)
				return
			}
		}
	}))
	defer host.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	c, err := Dial(ctx, host.URL, "user", "password", BucketID{7}, "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if maintenance {
		// Exercise the fixed-transport path of an already-owned local lease.
		c.mu.Lock()
		c.maintenance = c.transport
		c.mu.Unlock()
	}
	var writeDone chan error
	writeID := NewRequestID()
	if pendingWrite {
		writeDone = make(chan error, 1)
		go func() {
			_, e := c.Put(ctx, ObjectID{8}, []byte("write"), PutOptions{RequestID: writeID})
			writeDone <- e
		}()
		select {
		case <-writeSeen:
		case <-ctx.Done():
			t.Fatal("write did not reach peer")
		}
	}
	_, err = c.GetRangeTo(ctx, ObjectID{9}, 0, 2<<20, failingStreamWriter{failure})
	var pathErr *os.PathError
	if !errors.As(err, &pathErr) {
		t.Fatalf("local spool error was hidden or retried: %v", err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waited for deadline instead of reporting local storage failure: %v", err)
	}
	if pathErr.Op != "write" {
		t.Fatalf("unexpected local operation: %v", pathErr)
	}
	if n := requests.Load(); n != 1 {
		t.Fatalf("local spool failure replayed %d requests; want exactly one", n)
	}
	if pendingWrite {
		var e error
		select {
		case e = <-writeDone:
		case <-ctx.Done():
			t.Fatal("write outcome was hidden by retries")
		}
		var unknown *UnknownOutcomeError
		if !errors.As(e, &unknown) || unknown.RequestID != writeID || !errors.As(e, &pathErr) {
			t.Fatalf("unconfirmed write lost its request identity or local failure: %v", e)
		}
		if n := writes.Load(); n != 1 {
			t.Fatalf("local receive failure replayed write %d times", n)
		}
	}
}

type failingStreamWriter struct{ err error }

func (w failingStreamWriter) Write([]byte) (int, error) { return 0, w.err }
func TestIncomingTransferSinkIOErrorsKeepLocalOrigin(t *testing.T) {
	for _, cause := range []error{syscall.ENOSPC, io.ErrClosedPipe} {
		t.Run(cause.Error(), func(t *testing.T) {
			id := NewRequestID()
			transfer := &incomingTransfer{sink: failingStreamWriter{cause}, length: 1, hash: sha256.New()}
			body := Encoder{}
			body.ID(id)
			body.U64(0)
			body.U64(0)
			body.Blob([]byte("x"))
			transport := &objectTransport{pending: map[ID]*pendingObject{id: {opcode: objectGetRange, transfer: transfer}}}
			err := transport.streamMessage(Message{Kind: Push, Opcode: 5, Body: body.B})
			var local *incomingTransferError
			if !errors.As(err, &local) || !errors.Is(err, cause) {
				t.Fatalf("local sink failure lost provenance: %v", err)
			}
		})
	}
}
