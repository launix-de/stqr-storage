// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"syscall"

	"github.com/launix-de/stqr-storage/client"

	"github.com/launix-de/stqr-storage/volume"
)

func objectStatus(err error) int {
	if errors.Is(err, client.ErrWouldBlock) || errors.Is(err, volume.ErrBusy) {
		return 503
	}
	var redirect *objectRedirect
	if errors.As(err, &redirect) {
		return redirect.status()
	}
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		return 507
	}
	if errors.Is(err, volume.ErrPrecondition) {
		return 412
	}
	if errors.Is(err, volume.ErrRequestID) {
		return 400
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return 503
	}
	if errors.Is(err, context.Canceled) {
		return 499
	}
	return statusOf(err)
}
func encodeObjectInfo(e *client.Encoder, info volume.Info, runtime client.ID) {
	e.U64(info.Length)
	e.U32(0)
	e.ID(runtime)
	e.U16(volume.FormatVersion)
}
func decodeObjectOptions(d *client.Decoder, id client.ID) volume.Options {
	opt := volume.Options{RequestID: volume.ID(id)}
	if d.Bool() {
		v := d.U64()
		opt.ExpectedLength = &v
	}
	opt.CreateOnly = d.Bool()
	if d.Bool() {
		opt.CompareOffset = d.U64()
		opt.Compare = d.Blob()
		if len(opt.Compare) > 1<<20 {
			d.Err = volume.ErrRange
		}
	}
	return opt
}

type objectMutation struct {
	message        client.Message
	bucket         *Bucket
	object         volume.ObjectID
	offset, length uint64
	options        volume.Options
	expected       []byte
	inline         []byte
	stream         bool
	accepted       bool
	wrapped        bool // Reply with ObjectAccepted only for an explicit wrapper.
}

func (s *Server) parseObject(m client.Message, ws *wsSession, p principal) (*objectMutation, *client.Decoder, error) {
	return s.parseObjectEnvelope(m, ws, p, false)
}

func (s *Server) parseObjectEnvelope(m client.Message, ws *wsSession, p principal, accepted bool) (*objectMutation, *client.Decoder, error) {
	d := &client.Decoder{B: m.Body}
	bucketID := volume.ID(d.ID())
	var oid volume.ObjectID
	copy(oid[:], d.Take(32))
	revision := d.U64()
	epoch := d.U64()
	runtime := d.ID()
	if accepted && d.U16() != m.Opcode {
		return nil, d, fail(400, "invalid accepted mutation opcode")
	}
	if d.Err != nil {
		return nil, d, fail(400, "invalid object reference")
	}
	var b *Bucket
	if ws != nil {
		if ws.authorization == nil || ws.authorization.bucket == nil {
			return nil, d, fail(400, "a bucket-bound connection is required")
		}
		if bucketID != ws.authorization.bucketID {
			return nil, d, ErrBucketForbidden
		}
		b = ws.authorization.bucket
	} else {
		var err error
		b, err = s.Bucket(bucketID)
		if err != nil {
			return nil, d, err
		}
	}
	description := b.storageDescription()
	bucketScoped := m.Opcode == client.BucketObjectList
	// No caller may enter the reserved metadata namespace through object RPCs.
	if bucketID == systemBucket {
		return nil, d, ErrBucketForbidden
	}
	if s.controller != nil {
		permission := BucketRead
		switch m.Opcode {
		case 0x0107, client.BucketObjectList:
			// Object identity and length are visible to log producers, not payload.
			permission = BucketRead | BucketAppend
		case 0x0102, 0x0103, 0x0105, 0x0108:
			permission = BucketWrite
		case 0x0104:
			permission = BucketAppend
		case 0x0106:
			permission = BucketDelete
		}
		if m.Opcode == 0x0108 {
			if _, err := b.authorize(p, BucketRead); err != nil {
				return nil, d, err
			}
		}
		if permission == BucketRead|BucketAppend {
			var metadataErr error
			_, permission, metadataErr = b.authorizeObjectMetadata(p)
			if metadataErr != nil {
				return nil, d, metadataErr
			}
		} else if _, err := b.authorize(p, permission); err != nil {
			return nil, d, err
		}
		if err := s.checkObjectOwner(bucketID, oid, (permission&BucketRead != 0 || m.Opcode == 0x0107) && m.Opcode != client.ObjectSubscribe && m.Opcode != client.ObjectInvalidate); err != nil && !bucketScoped {
			return nil, d, err
		}
		patch, known := s.routingPatch(bucketID, oid)
		if !bucketScoped && (!known || len(patch.Entries) == 0) {
			return nil, d, fail(503, "object placement unavailable")
		}
		if !bucketScoped && epoch != 0 && epoch != patch.Entries[0].OwnerEpoch {
			return nil, d, &objectRedirect{patch: patch}
		}
	} else if revision != 0 && !bucketScoped {
		s.mu.RLock()
		generation := s.cfg.Generation
		s.mu.RUnlock()
		if revision != generation {
			return nil, d, fail(503, "stale placement map")
		}
	}
	if !bucketScoped && s.controller == nil && epoch > 1 {
		return nil, d, fail(503, "unknown ownership epoch")
	}
	if bucketScoped {
		return &objectMutation{message: m, bucket: b, object: oid}, d, nil
	}
	if description.Policy.StorageStrategy == "ram" {
		currentRuntime := s.boot
		if s.controller != nil {
			patch, known := s.routingPatch(bucketID, oid)
			if !known || len(patch.Entries) == 0 {
				return nil, d, fail(503, "RAM placement unavailable")
			}
			currentRuntime = patch.Entries[0].Runtime
		}
		if runtime != (client.ID{}) && runtime != currentRuntime {
			return nil, d, fail(410, "RAM runtime reset")
		}
	} else if runtime != (client.ID{}) {
		return nil, d, fail(410, "bucket runtime changed")
	}
	return &objectMutation{message: m, bucket: b, object: oid}, d, nil
}
func (s *Server) executeObjects(m client.Message, ws *wsSession, p principal) ([]byte, int, error) {
	inputKey := messageMemoryKey(m)
	accepted := m.Opcode == client.ObjectAccepted
	if accepted {
		if len(m.Body) < 82 {
			return nil, 0, fail(400, "invalid accepted mutation")
		}
		inner := client.Decoder{B: m.Body[80:82]}
		m.Opcode = inner.U16()
		if m.Opcode < 0x102 || m.Opcode > 0x108 || m.Opcode == 0x107 {
			return nil, 0, fail(400, "accepted wrapper requires mutation")
		}
	}
	ctx := s.ctx
	if p.requestContext != nil {
		ctx = p.requestContext
	}
	if ws != nil {
		ctx = ws.objectContext(m.ID)
	}
	// Yield before admission, never while holding a range or volume lock.
	if !p.ClusterPeer && !p.cowInternal {
		s.mu.RLock()
		enabled := len(s.cfg.ClientPriorities) > 0
		priority := s.cfg.ClientPriorities[p.User.Name]
		s.mu.RUnlock()
		q := &s.ioPriority
		if enabled {
			switch priority {
			case "realtime":
				q.realtime.Add(1)
				defer q.realtime.Add(-1)
			case "background":
				if err := waitWhileBusy(ctx, func() bool { return q.realtime.Load() > 0 || q.normal.Load() > 0 }); err != nil {
					return nil, 0, err
				}
			default:
				q.normal.Add(1)
				defer q.normal.Add(-1)
				if q.realtime.Load() > 0 {
					if err := waitWhileBusy(ctx, func() bool { return q.realtime.Load() > 0 }); err != nil {
						return nil, 0, err
					}
				}
			}
		}
	}
	op, d, err := s.parseObjectEnvelope(m, ws, p, accepted)
	for err != nil {
		var wait *rangeSnapshotWait
		if !errors.As(err, &wait) {
			return nil, 0, err
		}
		if err = wait.wait(ctx); err != nil {
			return nil, 0, err
		}
		op, d, err = s.parseObjectEnvelope(m, ws, p, accepted)
	}
	op.accepted = accepted || ws != nil && ws.durabilityCap.Load()
	op.wrapped = accepted
	if m.Opcode == 0x0100 || m.Opcode == 0x0101 || m.Opcode == 0x0107 {
		ctx = bindObjectRequest(ctx, m)
	}
	runtime := client.ID{}
	if op.bucket.storageDescription().Policy.StorageStrategy == "ram" {
		runtime = s.boot
		if s.controller != nil {
			patch, known := s.routingPatch(op.bucket.ID(), op.object)
			if !known || len(patch.Entries) == 0 {
				return nil, 0, fail(503, "RAM placement unavailable")
			}
			runtime = patch.Entries[0].Runtime
		}
	}
	// Only buffers allocated and retained by our WebSocket reader can outlive
	// dispatch. HTTP, synthetic requests and caller-owned slices stay borrowed.
	var immutableFrame, casReplacement []byte
	if ws != nil && len(m.Body) >= volume.PageSize && (m.Opcode == 0x102 || m.Opcode == 0x103 || m.Opcode == 0x108) {
		ws.memory.mu.Lock()
		frame := ws.memory.input[inputKey]
		if frame != nil && len(frame.data) == len(m.Body) {
			immutableFrame = frame.data
			if frame.casReplacement != nil {
				casReplacement = frame.casReplacement
				immutableFrame = casReplacement
			}
		}
		ws.memory.mu.Unlock()
	}
	switch m.Opcode {
	case client.BucketObjectList:
		return s.executeObjectList(ctx, op, d, p, runtime)
	case 0x0100, 0x0101:
		length := uint64(math.MaxUint64)
		if m.Opcode == 0x0101 {
			op.offset = d.U64()
			length = d.U64()
			if length > math.MaxUint64-op.offset {
				return nil, 0, volume.ErrRange
			}
		}
		var condition *volume.Options
		if d.Bool() {
			condition = &volume.Options{}
			if d.Bool() {
				n := d.U64()
				condition.ExpectedLength = &n
			}
			condition.CompareOffset = d.U64()
			condition.Compare = d.Blob()
			if len(condition.Compare) > 1<<20 {
				d.Err = volume.ErrRange
			}
		}
		if d.Done() != nil {
			return nil, 0, fail(400, "invalid GET body")
		}
		var read *bucketReadPin
		if ws != nil && ws.borrowedWrites != nil && (m.Kind == client.Request || ws.connectionFenceCap.Load()) {
			var sent bool
			var status int
			sent, status, read, err = ws.directObjectDownload(ctx, m, p, op, length, condition, runtime)
			if sent {
				return nil, status, errObjectResponseSent
			}
			if err != nil {
				return nil, 0, err
			}
			if read == nil {
				// A local miss was already established under admission. Resolve
				// the clone graph outside the sole socket writer.
				read, err = op.bucket.pinInheritedRead(ctx, op.object, op.offset, length, condition)
			}
		} else {
			read, err = op.bucket.pinRead(ctx, p, op.object, op.offset, length, condition)
		}
		if err != nil {
			return nil, 0, err
		}
		defer read.Close()
		info, n := read.info, read.length
		if n > inlineObjectDownload && ws == nil {
			return nil, 0, fail(400, "large GET requires WebSocket streaming")
		}
		replyBytes := uint64(2 * objectDownloadHeader)
		if n <= inlineObjectDownload {
			replyBytes += n
		}
		if err := s.retainBufferedReply(ctx, ws, replyBytes); err != nil {
			return nil, 0, err
		}
		e := client.Encoder{B: make([]byte, 0, objectDownloadHeader)}
		encodeObjectInfo(&e, info, runtime)
		if m.Opcode == 0x0101 {
			e.U64(op.offset)
			e.U64(n)
			e.U64(info.Length)
		}
		if n <= inlineObjectDownload {
			snapshot := objectDownload{memory: make([]byte, objectDownloadHeader, int(n)+objectDownloadHeader)}
			copied, copyErr := read.WriteTo(bucketContextWriter{ctx: ctx, w: &snapshot})
			if copyErr != nil {
				return nil, 0, copyErr
			}
			op.bucket.recordTraffic(p, uint64(copied), 0)
			op.bucket.recordRangeTraffic(p, op.object, uint64(copied), 0)
			e.U8(0)
			e.U64(n)
			e.V(n)
			e.B = snapshot.inline(e.B)
		} else {
			sendErr := ws.sendPinnedObjectStream(ctx, m.Opcode, m.ID, read)
			if sendErr != nil {
				return nil, 0, sendErr
			}
			op.bucket.recordTraffic(p, n, 0)
			op.bucket.recordRangeTraffic(p, op.object, n, 0)
			encodeObjectTransfer(&e, client.StreamBody, n, nil)
		}
		status := 200
		if m.Opcode == 0x0101 {
			status = 206
		}
		return e.B, status, nil
	case 0x0107:
		if d.Done() != nil {
			return nil, 0, fail(400, "invalid STAT body")
		}
		info, err := op.bucket.Stat(ctx, p, op.object)
		if err != nil {
			return nil, 0, err
		}
		e := client.Encoder{}
		encodeObjectInfo(&e, info, runtime)
		return e.B, 200, nil
	case 0x0102, 0x0103, 0x0104:
		if m.Opcode == 0x0103 {
			op.offset = d.U64()
		}
		op.options = decodeObjectOptions(d, m.ID)
		mode := d.U8()
		op.length = d.U64()
		op.inline = d.Blob()
		op.stream = mode == client.StreamBody
		if d.Done() != nil || (mode != 0 && !op.stream) || op.length > math.MaxInt64 || op.length > math.MaxUint64-op.offset {
			return nil, 0, fail(400, "invalid mutation transfer")
		}
		if op.stream {
			if accepted && (ws == nil || !ws.acceptedStreamsCap.Load()) {
				return nil, 0, fail(501, "accepted streaming capability was not negotiated")
			}
			if op.length == 0 || len(op.inline) != 0 || ws == nil {
				return nil, 0, fail(400, "streaming upload requires WebSocket")
			}
			op.accepted = op.accepted && ws.acceptedStreamsCap.Load()
			if err = ws.beginObjectUpload(op, p); err != nil {
				return nil, 0, err
			}
			return nil, 0, errObjectStaged
		}
		if uint64(len(op.inline)) != op.length {
			return nil, 0, fail(400, "transfer length mismatch")
		}
		op.options = op.options.WithImmutableFrame(immutableFrame)
		return op.commit(ctx, p, bytes.NewBuffer(op.inline), runtime)
	case 0x0105:
		op.length = d.U64()
		op.options = decodeObjectOptions(d, m.ID)
	case 0x0106:
		op.options = decodeObjectOptions(d, m.ID)
	case 0x0108:
		scope := d.U8()
		op.offset = d.U64()
		op.options = decodeObjectOptions(d, m.ID)
		op.options.WholeObject = scope == 1
		op.options = op.options.WithImmutableFrame(immutableFrame)
		op.expected = d.Blob()
		if casReplacement != nil {
			if d.Done() != nil {
				return nil, 0, fail(400, "invalid CAS comparison")
			}
			d.B = casReplacement
		}
		op.inline = d.Blob()
		op.length = uint64(len(op.inline))
		if scope > 1 {
			d.Err = volume.ErrRange
		}
	default:
		return nil, 0, volume.ErrUnsupported
	}
	if d.Done() != nil {
		return nil, 0, fail(400, "invalid object operation body")
	}
	return op.commit(ctx, p, bytes.NewReader(op.inline), runtime)
}
func encodeObjectTransfer(e *client.Encoder, mode uint8, length uint64, data []byte) {
	e.U8(mode)
	e.U64(length)
	e.Blob(data)
}
func (op *objectMutation) commit(ctx context.Context, p principal, src io.Reader, runtime client.ID) ([]byte, int, error) {
	op.options.Accepted = op.accepted
	ctx = bindObjectRequest(ctx, op.message)
	var result volume.Result
	var err error
	switch op.message.Opcode {
	case 0x0102:
		result.Info, err = op.bucket.PutReader(ctx, p, op.object, src, op.length, op.options)
	case 0x0103:
		result.Info, err = op.bucket.PutRangeReader(ctx, p, op.object, op.offset, src, op.length, op.options)
	case 0x0104:
		result, err = op.bucket.AppendReader(ctx, p, op.object, src, op.length, op.options)
	case 0x0105:
		result.Info, err = op.bucket.Trunc(ctx, p, op.object, op.length, op.options)
	case 0x0106:
		err = op.bucket.Delete(ctx, p, op.object, op.options)
	case 0x0108:
		result.Info, err = op.bucket.CAS(ctx, p, op.object, op.offset, op.expected, op.inline, op.options)
	}
	if err != nil {
		return nil, 0, err
	}
	if op.message.Opcode == 0x0106 {
		return nil, 200, nil
	}
	e := client.Encoder{}
	encodeObjectInfo(&e, result.Info, runtime)
	if op.message.Opcode == 0x0103 {
		e.U64(op.offset)
		e.U64(op.length)
		e.U64(result.Info.Length)
	}
	if op.message.Opcode == 0x0104 {
		e.U64(result.Offset)
	}
	return e.B, 200, nil
}

var errObjectStaged = errors.New("object request staged until complete")

type objectBudgetWriter struct {
	dst       io.Writer
	remaining uint64
}

func (w *objectBudgetWriter) Write(data []byte) (int, error) {
	if uint64(len(data)) > w.remaining {
		return 0, fail(507, "snapshot staging budget exhausted")
	}
	n, err := w.dst.Write(data)
	w.remaining -= uint64(n)
	return n, err
}
