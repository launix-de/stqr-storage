// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding/json"
	"io"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// A retry may straddle a placement change. Preserve the prepared generation
// and receipt, but never execute the user's predicate on a follower.
func (h *replicaHeader) resolveResult(opcode uint16) {
	h.OwnerOperation = replicaOpcode(opcode)
	h.Options.Generation = h.Request.Result.Info.Generation
	h.Expected = nil
	h.Options.ExpectedLength, h.Options.Compare = nil, nil
	h.Options.CompareOffset, h.Options.CreateOnly, h.Options.WholeObject = 0, false, false
}

// Keep the legacy schema for snapshots, conditional options and old peers.
// Never drop predicates or quota constraints when selecting a wire format.
func encodeReplicaHeader(h replicaHeader, compact bool) []byte {
	o := h.Options
	if !compact || h.Snapshot != nil || h.Expected != nil || o.ExpectedLength != nil ||
		o.Compare != nil || o.CompareOffset != 0 || o.CreateOnly || o.WholeObject ||
		o.UseGuaranteed || o.GuaranteedAllowance != 0 || o.ImportShadow ||
		o.InFlightAllowance != 0 || o.RequestID != h.Request.ID {
		h.Schema = 1
		raw, _ := json.Marshal(h)
		return raw
	}
	e := client.Encoder{B: make([]byte, 0, 256)}
	e.U8(2)
	e.ID(client.ID(h.Volume))
	req := h.Request
	e.ID(client.ID(req.ID))
	e.ID(client.ID(req.Key.Bucket))
	e.B = append(e.B, req.Key.Object[:]...)
	e.B = append(e.B, req.Fingerprint[:]...)
	e.U64(req.Result.Info.Generation)
	e.U64(req.Result.Info.Length)
	e.U64(req.Result.Offset)
	e.U64(h.Binding.Epoch)
	e.U64(h.Binding.Sequence)
	e.B = append(e.B, h.Binding.SetHash[:]...)
	e.U8(h.OwnerOperation)
	e.U8(h.Opcode)
	e.Bool(h.Deferred)
	e.Bool(h.Inline)
	e.Bool(o.Accepted)
	e.Bool(req.Result.Info.Deleted)
	e.U64(o.Generation)
	e.U64(h.Offset)
	e.U64(h.Length)
	e.Bool(h.Base != nil)
	if h.Base != nil {
		e.U64(h.Base.Generation)
		e.U64(h.Base.Length)
		e.Bool(h.Base.Deleted)
	}
	return e.B
}

func decodeReplicaHeader(raw []byte, h *replicaHeader) error {
	if len(raw) == 0 || raw[0] != 2 {
		return json.Unmarshal(raw, h)
	}
	d := client.Decoder{B: raw[1:]}
	h.Schema = 1
	h.Volume = volume.ID(d.ID())
	req := &h.Request
	req.ID = volume.ID(d.ID())
	req.Key.Bucket = volume.ID(d.ID())
	copy(req.Key.Object[:], d.Take(len(req.Key.Object)))
	copy(req.Fingerprint[:], d.Take(len(req.Fingerprint)))
	req.Result.Info.Generation = d.U64()
	req.Result.Info.Length = d.U64()
	req.Result.Offset = d.U64()
	h.Binding.Epoch = d.U64()
	h.Binding.Sequence = d.U64()
	copy(h.Binding.SetHash[:], d.Take(len(h.Binding.SetHash)))
	h.OwnerOperation = d.U8()
	h.Opcode = d.U8()
	h.Deferred = d.Bool()
	h.Inline = d.Bool()
	h.Options.Accepted = d.Bool()
	req.Result.Info.Deleted = d.Bool()
	h.Options.RequestID = req.ID
	h.Options.Generation = d.U64()
	h.Offset = d.U64()
	h.Length = d.U64()
	if d.Bool() {
		h.Base = &volume.Info{Generation: d.U64(), Length: d.U64(), Deleted: d.Bool()}
	}
	return d.Done()
}

// Each RPC owns its outgoing frame. The writer may still be using it after
// cancellation, so neither retries nor another follower ever reuse the bytes.
type replicaFrame struct {
	context.Context
	wire []byte
}

// The duplex writer finishes consuming this view before the pin is released.
type mappedChunk struct {
	context.Context
	view volume.ReadView
}

func (r *replicaManager) sendDeferred(ctx context.Context, entry client.RangeEntry, h replicaHeader, src io.ReadSeeker, reserved bool) error {
	compact := r.supports(entry, client.CapabilityReplicaBinary)
	var data io.ReaderAt
	var chunk uint64
	if src != nil {
		var ok bool
		data, ok = src.(io.ReaderAt)
		if !ok {
			return client.ErrProtocol
		}
		chunk = min(h.Length, replicaInlineLimit/uint64(max(1, len(entry.Locations)-1)))
	}
	credit, ok := r.server.reserveOperationMemory(ctx, uint64(len(entry.Locations)-1)*(chunk+16384))
	if !ok {
		return client.ErrWouldBlock
	}
	defer credit.Release()
	return replicaPhase(entry.Locations, func(_ int, loc client.Location) error {
		header := h
		header.Volume = volume.ID(loc.Volume)
		raw := encodeReplicaHeader(header, compact)
		if !reserved {
			var e client.Encoder
			e.Blob(raw)
			body, err := r.call(ctx, loc.Node, peerReplicaPrepare, e.B)
			if err != nil {
				return err
			}
			if len(body) != 1 {
				return client.ErrProtocol
			}
			switch body[0] {
			case 2:
				return errReplicaBase
			case 1:
				if data == nil {
					return nil
				}
				mark, err := r.call(ctx, loc.Node, peerReplicaCommit, e.B)
				if err != nil {
					return err
				}
				return r.server.noteReplica(ctx, h.Request.Key.Bucket, loc, mark)
			case 0:
			default:
				return client.ErrProtocol
			}
		}
		if data == nil {
			return nil
		}
		// With one reserved follower we can borrow the pinned bytes directly.
		// Keep independent chunk pipelines for fanout across multiple sockets.
		if section, ok := data.(*io.SectionReader); ok && reserved && len(entry.Locations) == 2 && h.Length <= chunk && r.server.acceptedPeer(loc.Node) != nil {
			reader, off, _ := section.Outer()
			if pin, ok := reader.(*volume.PinnedRead); ok {
				sent := false
				var reply []byte
				err := pin.WithRangeView(uint64(off), h.Length, func(view volume.ReadView) error {
					if view.Length != h.Length {
						return io.ErrUnexpectedEOF
					}
					if len(view.Segments) > maxMappedDownloadSegments {
						return nil
					}
					var e client.Encoder
					e.Blob(raw)
					e.U64(0)
					e.V(view.Length)
					sent = true
					var err error
					reply, err = r.call(&mappedChunk{ctx, view}, loc.Node, peerReplicaChunk, e.B)
					return err
				})
				if err != nil {
					return err
				}
				if sent {
					return r.server.noteReplica(ctx, h.Request.Key.Bucket, loc, reply)
				}
			}
		}
		// A slow peer cannot hold up the next chunk on a different socket.
		for offset := uint64(0); offset < h.Length; {
			size := min(chunk, h.Length-offset)
			e := client.Encoder{B: make([]byte, 20, 20+len(raw)+28+int(size))}
			e.Blob(raw)
			e.U64(offset)
			e.V(size)
			at := len(e.B)
			frame := replicaFrame{ctx, e.B[:at+int(size)]}
			n, err := data.ReadAt(frame.wire[at:], int64(offset))
			if err != nil && err != io.EOF {
				return err
			}
			if n != int(size) {
				return io.ErrUnexpectedEOF
			}
			reply, err := r.call(&frame, loc.Node, peerReplicaChunk, frame.wire[20:])
			if err != nil {
				return err
			}
			offset += size
			if offset == h.Length {
				return r.server.noteReplica(ctx, h.Request.Key.Bucket, loc, reply)
			}
		}
		return client.ErrProtocol
	})
}
