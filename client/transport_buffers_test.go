// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"
)

func TestContinuationReaderPreservesMessageBoundary(t *testing.T) {
	e := Encoder{}
	e.ID(NewRequestID())
	e.U64(transferChunk)
	e.U64(0)
	e.Blob(bytes.Repeat([]byte{7}, transferChunk))
	raw := EncodeMessage(Message{Kind: Continuation, Opcode: objectGet, ID: NewRequestID(), Body: e.B})
	for _, data := range [][]byte{raw[:50], raw[:len(raw)-1], raw, append(bytes.Clone(raw), 1)} {
		got, err := readReplyMessage(io.MultiReader(bytes.NewReader(data[:23]), bytes.NewReader(data[23:])))
		if err != nil || !bytes.Equal(EncodeMessage(got), data) {
			t.Fatal(len(data), err)
		}
	}
}

func TestPendingRequestsUseByteBudget(t *testing.T) {
	const count = 32
	for _, fs := range []bool{false, true} {
		before, _ := pendingMemory.Usage()
		tr := &objectTransport{pending: map[ID]*pendingObject{}, send: make(chan outboundObject, count), done: make(chan struct{})}
		ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), filesystemWaitKey{}, fs), 5*time.Second)
		done := make(chan error, count)
		for i := 0; i < count; i++ {
			go func() {
				_, err := tr.roundTrip(ctx, Message{Kind: Request, Opcode: objectStat, ID: NewRequestID(), Body: make([]byte, 80)}, false, nil)
				done <- err
			}()
		}
		for i := 0; i < count; i++ {
			select {
			case out := <-tr.send:
				out.credit.Release()
			case err := <-done:
				cancel()
				t.Fatal("request rejected before replies", fs, i, err)
			case <-ctx.Done():
				cancel()
				t.Fatal("requests serialized", fs, i)
			}
		}
		cancel()
		for i := 0; i < count; i++ {
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		}
		close(tr.send)
		for out := range tr.send {
			out.credit.Release()
		}
		if used, _ := pendingMemory.Usage(); used != before {
			t.Fatal("pending budget leaked", used, before)
		}
	}
}

func TestBufferedGetUsesInlineFrameCapacity(t *testing.T) {
	for _, opcode := range []uint16{objectGet, objectGetRange} {
		data := bytes.Repeat([]byte{7}, transferChunk)
		e := Encoder{}
		e.U64(uint64(len(data)))
		e.U32(0)
		e.ID(ID{})
		e.U16(1)
		if opcode == objectGetRange {
			e.U64(0)
			e.U64(uint64(len(data)))
			e.U64(uint64(len(data)))
		}
		e.U8(0)
		e.U64(uint64(len(data)))
		e.Blob(data)
		raw := EncodeMessage(Message{Opcode: opcode, Kind: Response, ID: NewRequestID(), Body: ResponseBody(200, e.B, "")})
		if n := replyCapacity(raw[:128]); n != len(raw)-128 {
			t.Fatal("incorrect hint", opcode, n)
		}
		msg, err := readReplyMessage(bytes.NewReader(raw))
		if err != nil || !bytes.Equal(EncodeMessage(msg), raw) {
			t.Fatal(opcode, err)
		}
	}
}

func replyCapacity(prefix []byte) int { _, n := replyLayout(prefix); return n }
func readReplyMessage(r io.Reader) (Message, error) {
	return (*objectTransport)(nil).readReply(r, make([]byte, 128))
}
