// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"hash"
	"io"
	"time"

	"github.com/gorilla/websocket"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/internal/transfer"
	"github.com/launix-de/stqr-storage/volume"
)

// Every frame is a separate writer job. Waiting for socket space holds no
// stripe or volume mutex, and unrelated replies can run between stream chunks.
// A job never queues a borrowed slice: the pin owns its lifetime throughout.
func (ws *wsSession) pinnedWriteJob(ctx context.Context, run func() borrowedWriteResult) error {
	job := borrowedWriteJob{run: run, done: make(chan borrowedWriteResult, 1)}
	select {
	case ws.borrowedWrites <- job:
	case <-ctx.Done():
		return ctx.Err()
	case <-ws.done:
		return context.Canceled
	}
	result := <-job.done
	return result.err
}

func (ws *wsSession) pinnedControlFrame(ctx context.Context, message client.Message) error {
	credit, ok := ws.reserveControlMemory(uint64(20 + len(message.Body)))
	if !ok {
		return fail(503, "download control memory is busy; retry")
	}
	defer credit.Release()
	return ws.pinnedWriteJob(ctx, func() borrowedWriteResult {
		if err := ctx.Err(); err != nil {
			return borrowedWriteResult{err: err}
		}
		_ = ws.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
		err := ws.conn.WriteMessage(websocket.BinaryMessage, client.EncodeMessage(message))
		if err != nil {
			ws.close()
		}
		return borrowedWriteResult{sent: true, err: err}
	})
}

func (ws *wsSession) sendPinnedObjectStream(ctx context.Context, id client.ID, read *bucketReadPin) ([32]byte, error) {
	var digest [32]byte
	trailer := ws.digestTrailerCap.Load()
	raw := ws.rawTransfer.Load()
	if !trailer && !raw {
		// Old peers require a known digest before BEGIN. Both passes use this
		// exact pin, never a second GET or an OS payload snapshot.
		h := sha256.New()
		if _, err := read.WriteTo(bucketContextWriter{ctx: ctx, w: h}); err != nil {
			return digest, err
		}
		copy(digest[:], h.Sum(nil))
	}
	e := client.Encoder{}
	e.ID(id)
	e.U64(read.length)
	if !trailer {
		e.B = append(e.B, digest[:]...)
	}
	e.Bool(false)
	e.Bool(false)
	if err := ws.pinnedControlFrame(ctx, client.Message{Kind: client.Push, Opcode: 13, ID: client.NewRequestID(), Body: e.B}); err != nil {
		return digest, err
	}
	h := transfer.New(raw || !trailer)
	for offset, part := uint64(0), uint64(0); offset < read.length; part++ {
		count := min(read.length-offset, ws.downloadChunkSize())
		e = client.Encoder{}
		e.ID(id)
		e.U64(part)
		e.U64(offset)
		e.V(count)
		header := client.EncodeMessage(client.Message{Kind: client.Push, Opcode: 5, ID: client.NewRequestID(), Body: e.B})
		if err := ws.sendPinnedChunk(ctx, read, offset, count, header, h); err != nil {
			return digest, err
		}
		offset += count
	}
	if trailer {
		digest = transfer.Finish(h)
	}
	e = client.Encoder{}
	e.ID(id)
	e.U64(read.length)
	e.B = append(e.B, digest[:]...)
	err := ws.pinnedControlFrame(ctx, client.Message{Kind: client.Push, Opcode: 6, ID: client.NewRequestID(), Body: e.B})
	return digest, err
}

func (ws *wsSession) sendPinnedChunk(ctx context.Context, read *bucketReadPin, offset, count uint64, header []byte, digest hash.Hash) error {
	// This finite reservation bounds exceptional partial-send capture and the
	// fallback frame. Most raw mmap sends allocate no payload buffer.
	credit, ok := ws.reserveMemory(3*count + uint64(len(header)) + (64 << 10))
	if !ok {
		return fail(503, "download memory budget is busy; retry")
	}
	defer credit.Release()
	var remote []byte
	if read.mapped == nil {
		// A remote COW reader can wait for another node. Finish that I/O before
		// entering this connection's writer so independent replies still run.
		remote = make([]byte, int(count))
		if _, err := io.ReadFull(io.NewSectionReader(read.reader, int64(offset), int64(count)), remote); err != nil {
			return err
		}
	}
	return ws.pinnedWriteJob(ctx, func() (result borrowedWriteResult) {
		if err := ctx.Err(); err != nil {
			return borrowedWriteResult{err: err}
		}
		output := ws.socketOutput()
		borrow := false
		if output != nil && read.mapped != nil {
			var err error
			borrow, err = output.beginBorrow(ctx, int64(count)+objectDownloadHeader)
			if err != nil {
				return borrowedWriteResult{err: err}
			}
			if borrow {
				defer func() {
					if err := output.finishBorrow(ctx); err != nil {
						ws.close()
						result.err = err
					}
				}()
			}
		}
		var captured []byte
		write := func(view volume.ReadView) error {
			_ = ws.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			writer, err := ws.conn.NextWriter(websocket.BinaryMessage)
			if err != nil {
				return err
			}
			result.sent = true
			_, err = writeMappedFrame(writer, header, view)
			return err
		}
		if read.mapped != nil {
			key := read.mapped.Key()
			guard := stripelock.RLock(stripelock.Object(key.Bucket, key.Object))
			if !read.mapped.Valid() {
				guard.Close()
				return borrowedWriteResult{err: fail(503, "object changed during download; retry")}
			}
			err := read.mapped.WithRangeView(read.mappedOffset+offset, count, func(view volume.ReadView) error {
				if !borrow || len(view.Segments) > maxMappedDownloadSegments {
					buffer := bytes.NewBuffer(make([]byte, 0, int(count)))
					_, err := view.WriteTo(transfer.Writer(buffer, digest))
					captured = buffer.Bytes()
					return err
				}
				if digest != nil {
					if _, err := view.WriteTo(digest); err != nil {
						return err
					}
				}
				return write(view)
			})
			guard.Close()
			if err != nil {
				if result.sent {
					ws.close()
				}
				result.err = err
				return result
			}
		} else {
			captured = remote
			if digest != nil {
				_, _ = digest.Write(remote)
			}
		}
		if captured != nil {
			// Waiting network writes are permitted only after releasing the
			// stripe. This buffer belongs to the reserved frame, not the volume.
			result.err = write(volume.ReadView{Length: count, Segments: []volume.ReadSegment{{Data: captured, Length: count}}})
			if result.err != nil {
				ws.close()
			}
		}
		return result
	})
}
