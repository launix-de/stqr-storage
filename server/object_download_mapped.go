// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"time"
	"unsafe"

	"github.com/gorilla/websocket"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/udpwire"
	"github.com/launix-de/stqr-storage/volume"
)

var errObjectResponseSent = errors.New("object response already sent")

// Native clients cap fragmented WebSocket messages at 64 frames. A segment can
// flush up to two frames plus a buffer boundary. 16 segments leave room for
// headers and final framing. More fragmented views capture that checked snapshot.
const maxMappedDownloadSegments = 16

// A 48 KiB fragment needs at most 13 pages plus packet and reply
// headers if each interior boundary starts on a page or continues
// the previous range. The first and last pages may be partial.
func mappedDownloadFits(view volume.ReadView, udp bool) bool {
	if !udp {
		return len(view.Segments) <= maxMappedDownloadSegments
	}
	if len(view.Segments) <= 2 {
		return true
	}
	var end uintptr
	for i, part := range view.Segments {
		// Even virtually contiguous spans consume separate iovecs.
		if i > 0 && i+1 < len(view.Segments) && part.Length < volume.PageSize {
			return false
		}
		start := uintptr(unsafe.Pointer(unsafe.SliceData(part.Data)))
		if i != 0 && start != end && (start|end)%volume.PageSize != 0 {
			return false
		}
		end = start + uintptr(part.Length)
	}
	return true
}

type borrowedWriteResult struct {
	transferred uint64
	sent        bool
	err         error
}

// Only the frame write is serialized. The request worker keeps the read
// view alive through completion, including cancellation during a write.
type borrowedWriteJob struct {
	ws     *wsSession
	ctx    context.Context
	header []byte
	view   volume.ReadView
	done   chan borrowedWriteResult
}

var udpZeros [64 << 10]byte
var frameCompletions = sync.Pool{New: func() any { return make(chan borrowedWriteResult, 1) }}

func (job borrowedWriteJob) run() borrowedWriteResult {
	ws, ctx := job.ws, job.ctx
	if err := ctx.Err(); err != nil {
		return borrowedWriteResult{err: err}
	}
	deadline := time.Now().Add(10 * time.Second)
	if end, ok := ctx.Deadline(); ok && end.Before(deadline) {
		deadline = end
	}
	ws.conn.SetWriteDeadline(deadline)
	stop := context.AfterFunc(ctx, ws.close)
	defer stop()

	writer, err := ws.conn.(*websocket.Conn).NextWriter(websocket.BinaryMessage)
	var n uint64
	if err == nil {
		n, err = writeMappedFrame(writer, job.header, job.view)
	}
	if err != nil {
		// Never append an error frame after partial success.
		ws.close()
	}
	return borrowedWriteResult{sent: true, transferred: n, err: err}
}

func (ws *wsSession) writeReadyView(ctx context.Context, header []byte, view volume.ReadView) borrowedWriteResult {
	// UDP has its own packet scheduler. Keep this worker and its pin
	// alive until completion without serializing unrelated responses.
	if udp, ok := ws.conn.(*udpwire.Session); ok {
		parts := make([][]byte, 1, 1+len(view.Segments))
		parts[0] = header
		for _, segment := range view.Segments {
			if segment.Data == nil {
				for n := segment.Length; n > 0; {
					count := min(n, uint64(len(udpZeros)))
					parts = append(parts, udpZeros[:count])
					n -= count
				}
			} else {
				parts = append(parts, segment.Data)
			}
		}
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		err := udp.WriteView(ctx, parts)
		if err != nil {
			ws.close()
			return borrowedWriteResult{sent: true, err: err}
		}
		return borrowedWriteResult{sent: true, transferred: view.Length}
	}
	done := frameCompletions.Get().(chan borrowedWriteResult)
	defer frameCompletions.Put(done)
	select {
	case <-ctx.Done():
		return borrowedWriteResult{err: ctx.Err()}
	case <-ws.done:
		return borrowedWriteResult{err: context.Canceled}
	case ws.borrowedWrites <- borrowedWriteJob{ws, ctx, header, view, done}:
		// Exactly one writer owns this job after admission. Always join it.
		return <-done
	}
}

func (ws *wsSession) directObjectDownload(ctx context.Context, m client.Message, p principal, op *objectMutation, length uint64, condition *volume.Options, runtime client.ID) (bool, int, *bucketReadPin, error) {
	// Skip already cancelled downloads.
	select {
	case <-ctx.Done():
		return false, 0, nil, ctx.Err()
	case <-ws.done:
		return false, 0, nil, context.Canceled
	default:
	}
	b := op.bucket
	// Match checked copies: local physical records remain authoritative even
	// when the bucket has clone dependents. Only missing inherited objects
	// defer to COW resolution after all local guards have unwound.
	pin, description, prior, err := b.pinLocalRead(ctx, p, op.object, op.offset, length, condition)
	if err != nil {
		if errors.Is(err, volume.ErrNotFound) && !prior.Deleted && len(description.ClonePeers) != 0 {
			return false, 0, nil, nil
		}
		return false, 0, nil, b.absenceError(op.object, prior, err)
	}
	info := pin.Info()
	n := pin.Length()
	if n > inlineObjectDownload {
		return false, 0, localBucketRead(pin), nil
	}
	// Budget the pin and possible coalescing for fragmented frames.
	credit, ok := ws.reserveMemory(n + objectDownloadHeader + (64 << 10))
	if !ok {
		return false, 0, localBucketRead(pin), nil
	}
	defer credit.Release()
	ws.server.ioPriority.users.Add(1)
	defer ws.server.ioPriority.users.Add(-1)
	status := 200
	if m.Opcode == 0x0101 {
		status = 206
	}
	var result borrowedWriteResult
	var captured, header []byte
	if !pin.Valid() {
		pin.Close()
		return false, 0, nil, fail(503, "object changed before download; retry")
	}
	err = pin.WithReadView(func(view volume.ReadView) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, udp := ws.conn.(*udpwire.Session); !mappedDownloadFits(view, udp) {
			// Keep the captured snapshot. Do not release the handle and
			// ask dispatch to read it a second time. One owned segment also
			// stays within the native WebSocket fragmentation bound.
			capture := bytes.NewBuffer(make([]byte, 0, int(view.Length)))
			if _, err := view.WriteTo(bucketContextWriter{ctx: ctx, w: capture}); err != nil {
				return err
			}
			captured = capture.Bytes()
		}
		e := client.Encoder{B: make([]byte, 0, objectDownloadHeader)}
		encodeObjectInfo(&e, info, runtime)
		if m.Opcode == 0x0101 {
			e.U64(op.offset)
			e.U64(view.Length)
			e.U64(info.Length)
		}
		e.U8(0)
		e.U64(view.Length)
		e.V(view.Length)
		body := ws.server.durabilityResponse(status, e.B, b.ID())
		header = client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: body})
		if captured != nil {
			return nil
		}
		result = ws.writeReadyView(ctx, header, view)
		return result.err
	})

	pin.Close() // Release the pin only after its consumer callback returns.
	if err == nil && captured != nil {
		// The captured view is now owned. Network backpressure no longer holds
		// the volume lock, and concurrent writes cannot alter this response.
		result = ws.writeReadyView(ctx, header, volume.ReadView{Length: uint64(len(captured)), Segments: []volume.ReadSegment{{Data: captured, Length: uint64(len(captured))}}})
	}
	b.recordTraffic(p, result.transferred, 0)
	b.recordRangeTraffic(p, op.object, result.transferred, 0)
	if result.err != nil {
		return result.sent, objectStatus(result.err), nil, result.err
	}
	return result.sent, status, nil, err
}

// The payload is passed straight to Write, without joining it to the header.
// On any error the caller closes the WebSocket; Close here would flush a partial
// frame as if it were complete. Each valid reply remains one WebSocket message.
func writeMappedFrame(writer io.WriteCloser, header []byte, view volume.ReadView) (uint64, error) {
	n, err := writer.Write(header)
	if err != nil {
		return 0, err
	}
	if n != len(header) {
		return 0, io.ErrShortWrite
	}
	count, err := view.WriteTo(writer)
	if err != nil {
		return uint64(count), err
	}
	return uint64(count), writer.Close()
}
