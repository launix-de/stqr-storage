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
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestIncomingTransferLocalSpoolFailureIsNotRetried(t *testing.T) {
	testIncomingTransferLocalSpoolFailure(t, false, false)
}
func TestIncomingTransferLocalSpoolFailureKeepsWriteOutcomeUnknown(t *testing.T) {
	testIncomingTransferLocalSpoolFailure(t, true, false)
}
func TestIncomingTransferLocalSpoolFailureKeepsMaintenanceWriteUnknown(t *testing.T) {
	testIncomingTransferLocalSpoolFailure(t, true, true)
}
func testIncomingTransferLocalSpoolFailure(t *testing.T, pendingWrite, maintenance bool) {
	// A regular file cannot hold a spool file. This deterministically exercises
	// the local storage failure without filling a filesystem or using its quota.
	badTemp := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(badTemp, nil, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", badTemp)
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
	_, err = c.GetRangeTo(ctx, ObjectID{9}, 0, 2<<20, io.Discard)
	var pathErr *os.PathError
	if !errors.As(err, &pathErr) {
		t.Fatalf("local spool error was hidden or retried: %v", err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waited for deadline instead of reporting local storage failure: %v", err)
	}
	if pathErr.Op != "open" {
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

func TestIncomingTransferSpoolIOErrorsKeepLocalOrigin(t *testing.T) {
	for _, operation := range []string{"write", "seek"} {
		t.Run(operation, func(t *testing.T) {
			f, err := os.CreateTemp(t.TempDir(), "closed-spool-")
			if err != nil {
				t.Fatal(err)
			}
			if err = f.Close(); err != nil {
				t.Fatal(err)
			}
			id := NewRequestID()
			transfer := &incomingTransfer{file: f, hash: sha256.New()}
			body := Encoder{}
			body.ID(id)
			opcode := uint16(5)
			if operation == "write" {
				transfer.length = 1
				body.U64(0)
				body.U64(0)
				body.Blob([]byte("x"))
			} else {
				opcode = 6
				transfer.digest = sha256.Sum256(nil)
				body.U64(0)
				body.B = append(body.B, transfer.digest[:]...)
			}
			transport := &objectTransport{pending: map[ID]*pendingObject{id: {opcode: objectGetRange, transfer: transfer}}}
			err = transport.streamMessage(Message{Kind: Push, Opcode: opcode, Body: body.B})
			var local *incomingTransferError
			var pathErr *os.PathError
			if !errors.As(err, &local) || !errors.As(err, &pathErr) || pathErr.Op != operation || !errors.Is(err, os.ErrClosed) {
				t.Fatalf("local %s failure lost its origin/cause: %v", operation, err)
			}
		})
	}
}
