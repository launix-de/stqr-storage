// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"io"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/udpwire"
	"github.com/launix-de/stqr-storage/volume"
)

func (ws *wsSession) sendPinnedObjectStream(ctx context.Context, opcode uint16, id client.ID, read *bucketReadPin) error {
	for offset := uint64(0); offset < read.length; {
		count := min(read.length-offset, ws.downloadChunkSize())
		e := client.Encoder{}
		e.ID(id)
		e.U64(read.length)
		e.U64(offset)
		e.V(count)
		header := client.EncodeMessage(client.Message{Kind: client.Continuation, Opcode: opcode, ID: client.NewRequestID(), Body: e.B})
		if err := ws.sendPinnedChunk(ctx, read, offset, count, header); err != nil {
			return err
		}
		offset += count
	}
	return nil
}

func (ws *wsSession) sendPinnedChunk(ctx context.Context, read *bucketReadPin, offset, count uint64, header []byte) error {
	// Reserve for a remote payload or fragmented view, independent of socket capacity.
	credit, ok := ws.reserveMemory(count + uint64(len(header)) + (64 << 10))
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
	if read.mapped != nil {
		if !read.mapped.Valid() {
			return fail(503, "object changed during download; retry")
		}
		err := read.mapped.WithRangeView(read.mappedOffset+offset, count, func(view volume.ReadView) error {
			if _, udp := ws.conn.(*udpwire.Session); !mappedDownloadFits(view, udp) {
				buffer := bytes.NewBuffer(make([]byte, 0, int(count)))
				if _, err := view.WriteTo(bucketContextWriter{ctx: ctx, w: buffer}); err != nil {
					return err
				}
				remote = buffer.Bytes()
				return nil
			}
			return ws.writeReadyView(ctx, header, view).err
		})
		if err != nil || remote == nil {
			return err
		}
	}
	return ws.writeReadyView(ctx, header, volume.ReadView{Length: count, Segments: []volume.ReadSegment{{Data: remote, Length: count}}}).err
}
