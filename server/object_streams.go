// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"sync"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/volume"
)

const maxObjectStagingBytes = 1 << 30

// Negotiated separately because older durability peers accept only inline data.
const capabilityAcceptedStreams uint64 = 1 << 21

func objectUploadHeader(m client.Message) bool {
	accepted := m.Opcode == client.ObjectAccepted
	if m.Opcode == client.ObjectAccepted {
		if len(m.Body) < 82 {
			return false
		}
		inner := client.Decoder{B: m.Body[80:82]}
		m.Opcode = inner.U16()
	}
	if m.Opcode < 0x0102 || m.Opcode > 0x0104 {
		return false
	}
	d := client.Decoder{B: m.Body}
	d.Take(80) // bucket, object, map revision, owner epoch, runtime
	if accepted {
		d.Take(2)
	}
	if m.Opcode == 0x0103 {
		d.U64()
	}
	decodeObjectOptions(&d, m.ID)
	mode := d.U8()
	return d.Err == nil && (mode == 1 || mode == 2)
}

type serverObjectUpload struct {
	terminal   sync.Once
	op         *objectMutation
	payload    *volume.PayloadReservation
	credit     *memorybudget.Credit
	hash       hash.Hash
	next, part uint64
	finishing  bool // uploadMu; the commit goroutine owns the file while true
}

func (u *serverObjectUpload) close() {
	if u.payload != nil {
		_ = u.payload.Abort()
	}
	if u.credit != nil {
		u.credit.Release()
	}
}

// reservedObjectSource reads only the final, privately owned volume allocation.
// This wrapper is recognized by the generic mutation boundary and cannot cause
// a second staging copy. Its lifetime is the enclosing upload, including peers.
type reservedObjectSource struct{ *io.SectionReader }

func (ws *wsSession) beginObjectUpload(op *objectMutation, p principal) error {
	if err := ws.objectContext(op.message.ID).Err(); err != nil {
		return err
	}
	permission := BucketWrite
	if op.message.Opcode == 0x0104 {
		permission = BucketAppend
	}
	description, err := op.bucket.authorize(p, permission)
	if err != nil {
		return err
	}
	if mutationComparesContent(op.message.Opcode, op.options) {
		if _, err := op.bucket.authorize(p, BucketRead); err != nil {
			return err
		}
	}
	credit, ok := ws.reserveMemory(1024)
	if !ok {
		return fail(503, "upload metadata memory budget is busy")
	}
	u := &serverObjectUpload{op: op, hash: sha256.New(), credit: credit}
	installed := false
	defer func() {
		if !installed {
			u.close()
		}
	}()
	key := volume.Key{Bucket: op.bucket.ID(), Object: op.object}
	op.options.Accepted = op.accepted
	operation := volume.PayloadPut
	if op.message.Opcode == 0x0103 {
		operation = volume.PayloadPutRange
	}
	if op.message.Opcode == 0x0104 {
		operation = volume.PayloadAppend
	}
	u.payload, op.options, err = op.bucket.beginMutationPayload(ws.objectContext(op.message.ID), description, key, operation, op.offset, op.length, op.options, op.expected)
	if err != nil {
		if errors.Is(err, volume.ErrBusy) {
			return fail(503, "payload reservation is busy; retry")
		}
		return err
	}
	// Never hold the upload registry mutex during allocation, payload I/O,
	// compression, or waits. A concurrent cancellation is rechecked here.
	ws.uploadMu.Lock()
	defer ws.uploadMu.Unlock()
	if err := ws.objectContext(op.message.ID).Err(); err != nil {
		return err
	}
	if ws.uploads == nil {
		ws.uploads = map[client.ID]*serverObjectUpload{}
	}
	if ws.uploads[op.message.ID] != nil {
		return fail(409, "upload already pending")
	}
	ws.uploads[op.message.ID] = u
	if op.length > ^uint64(0)-ws.stagedBytes {
		delete(ws.uploads, op.message.ID)
		return fail(503, "upload accounting capacity exhausted; retry")
	}
	ws.stagedBytes += op.length
	installed = true
	return nil
}
func (ws *wsSession) discardUpload(id client.ID) bool {
	ws.uploadMu.Lock()
	defer ws.uploadMu.Unlock()
	if u := ws.uploads[id]; u != nil {
		if u.finishing {
			return false
		} // CANCEL cancels its context; owner closes it
		ws.discardUploadLocked(id, u)
		return true
	}
	return false
}

func (ws *wsSession) discardUploadLocked(id client.ID, u *serverObjectUpload) {
	ws.stagedBytes -= u.op.length
	u.close()
	ws.releaseObjectContext(id)
	delete(ws.uploads, id)
}

// Retire the exact transfer before exposing its terminal response. A retry may
// immediately reuse the request ID; a deferred old cleanup must not erase it.
func (ws *wsSession) completeUpload(u *serverObjectUpload) {
	ws.uploadMu.Lock()
	defer ws.uploadMu.Unlock()
	id := u.op.message.ID
	if ws.uploads[id] == u {
		ws.discardUploadLocked(id, u)
	}
}
func (ws *wsSession) sendMessage(m client.Message) error { return ws.sendMessageContext(ws.ctx, m) }
func (ws *wsSession) sendMessageContext(ctx context.Context, m client.Message) error {
	return ws.queueMessage(ctx, m)
}
func (ws *wsSession) finishUpload(u *serverObjectUpload, result []byte, status int, err error) error {
	var sendErr error
	u.terminal.Do(func() { sendErr = ws.finishUploadOnce(u, result, status, err) })
	return sendErr
}

// A rejected chunk cannot leave the original upload header unfinished: an
// explicit connection fence includes that header even though chunks are pushes.
// A commit already in progress owns its terminal outcome; do not manufacture a
// second result after publication may have happened.
func (ws *wsSession) rejectUploadMemory(parent client.ID) {
	ws.uploadMu.Lock()
	u := ws.uploads[parent]
	if u == nil || u.finishing {
		ws.uploadMu.Unlock()
		return
	}
	ws.discardUploadLocked(parent, u)
	ws.uploadMu.Unlock()
	if err := ws.finishUpload(u, nil, 503, fail(503, "upload chunk memory budget busy; retry")); err != nil {
		ws.close()
	}
}

func (ws *wsSession) finishUploadOnce(u *serverObjectUpload, result []byte, status int, err error) error {
	var redirect *objectRedirect
	var body []byte
	if errors.As(err, &redirect) {
		status = 301
		body = redirectResponse(redirect.patch)
	} else {
		detail := ""
		if err != nil {
			status = objectStatus(err)
			result = nil
			detail = err.Error()
		}
		if err == nil && u.op.accepted {
			body = ws.server.durabilityResponse(status, result, u.op.bucket.ID())
		} else {
			body = client.ResponseBody(status, result, detail)
		}
	}
	var sendErr error
	ws.completeConnectionMessageBeforeReply(u.op.message, status, body, func() {
		if u.op.message.Kind != client.Request && (!ws.connectionFenceCap.Load() || status < 300) {
			return
		}
		opcode := u.op.message.Opcode
		if u.op.accepted {
			opcode = client.ObjectAccepted
		}
		sendErr = ws.sendMessage(client.Message{Kind: client.Response, Opcode: opcode, ID: u.op.message.ID, Body: body})
	})
	return sendErr
}
func (ws *wsSession) objectTransfer(m client.Message, p principal, startCall func(func()) bool) error {
	d := client.Decoder{B: m.Body}
	id := d.ID()
	ws.uploadMu.Lock()
	u := ws.uploads[id]
	finishing := u != nil && u.finishing
	ws.uploadMu.Unlock()
	if m.Opcode == 7 {
		if d.Done() != nil {
			return fail(400, "invalid CANCEL")
		}
		if ws.discardUpload(id) && u != nil {
			u.terminal.Do(func() {
				ws.completeConnectionMessage(u.op.message, 499, client.ResponseBody(499, nil, "upload cancelled"))
			})
		}
		return nil
	}
	if u == nil || finishing {
		return nil
	} // Late chunks after cancellation cannot recreate a request.
	var err error
	if m.Opcode == 5 {
		part, offset := d.U64(), d.U64()
		data := d.Blob()
		if d.Done() != nil || part != u.part || offset != u.next || len(data) > 1<<20 || uint64(len(data)) > u.op.length-u.next {
			err = fail(400, "invalid upload chunk")
		} else {
			var n int
			n, err = u.payload.WriteAt(data, int64(offset))
			if err == nil && n != len(data) {
				err = io.ErrShortWrite
			}
			if err == nil {
				u.hash.Write(data)
				u.next += uint64(len(data))
				u.part++
			}
		}
		if err == nil {
			return nil
		}
	} else {
		length := d.U64()
		digest := d.Take(32)
		if d.Done() != nil || length != u.op.length || u.next != length || (!u.op.trailerDigest && !equalObjectBytes(digest, u.op.digest[:])) || !equalObjectBytes(u.hash.Sum(nil), digest) {
			err = fail(400, "upload length/digest mismatch")
		} else {
			copy(u.op.digest[:], digest)
			err = u.payload.Seal()
			if err == nil {
				runtime := client.ID{}
				if u.op.bucket.storageDescription().Policy.StorageStrategy == "ram" {
					runtime = ws.server.boot
					if ws.server.controller != nil {
						if patch, known := ws.server.routingPatch(u.op.bucket.ID(), u.op.object); known {
							runtime = patch.Entries[0].Runtime
						}
					}
				}
				ws.uploadMu.Lock()
				u.finishing = true
				ws.uploadMu.Unlock()
				if startCall(func() {
					defer ws.completeUpload(u)
					u.op.options = u.op.options.WithPayloadReservation(u.payload)
					source := &reservedObjectSource{io.NewSectionReader(u.payload, 0, int64(u.op.length))}
					result, status, commitErr := u.op.commit(ws.objectContext(id), p, source, runtime)
					ws.completeUpload(u)
					if ws.finishUpload(u, result, status, commitErr) != nil {
						ws.close()
					}
				}) {
					return nil
				}
				ws.uploadMu.Lock()
				u.finishing = false
				ws.uploadMu.Unlock()
				err = fail(503, "client request concurrency budget exhausted")
			}
		}
	}
	ws.discardUpload(id)
	return ws.finishUpload(u, nil, 0, err)
}
func equalObjectBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
func (ws *wsSession) sendObjectStream(id client.ID, src io.Reader, length uint64, digest [32]byte) error {
	ctx := ws.objectContext(id)
	e := client.Encoder{}
	e.ID(id)
	e.U64(length)
	trailer := ws.digestTrailerCap.Load()
	if !trailer {
		e.B = append(e.B, digest[:]...)
	}
	e.Bool(false)
	e.Bool(false)
	if err := ws.sendMessageContext(ctx, client.Message{Kind: client.Push, Opcode: 13, ID: client.NewRequestID(), Body: e.B}); err != nil {
		return err
	}
	buffer := make([]byte, 1<<20)
	hash := sha256.New()
	var offset, part uint64
	for offset < length {
		count := int(min(uint64(len(buffer)), length-offset))
		if _, err := io.ReadFull(src, buffer[:count]); err != nil {
			return err
		}
		if trailer {
			_, _ = hash.Write(buffer[:count])
		}
		e = client.Encoder{}
		e.ID(id)
		e.U64(part)
		e.U64(offset)
		e.Blob(buffer[:count])
		if err := ws.sendMessageContext(ctx, client.Message{Kind: client.Push, Opcode: 5, ID: client.NewRequestID(), Body: e.B}); err != nil {
			return err
		}
		offset += uint64(count)
		part++
	}
	if trailer {
		copy(digest[:], hash.Sum(nil))
	}
	e = client.Encoder{}
	e.ID(id)
	e.U64(length)
	e.B = append(e.B, digest[:]...)
	return ws.sendMessageContext(ctx, client.Message{Kind: client.Push, Opcode: 6, ID: client.NewRequestID(), Body: e.B})
}

func (ws *wsSession) streamTransferMode() uint8 {
	if ws != nil && ws.digestTrailerCap.Load() {
		return 2
	}
	return 1
}
