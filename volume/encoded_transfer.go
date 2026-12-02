// SPDX-License-Identifier: GPL-3.0-only
package volume

// EncodedChunk is a portable compression chunk, without any backend addresses.
// Data is valid only during the source callback. Skip/Length select a logical
// slice of the decoded chunk; holes are represented by omitted intervals.
type EncodedChunk struct {
	Offset, Length, Skip uint64
	DecodedLength        uint32
	Codec                Compression
	RawCRC, EncodedCRC   uint32
	Data                 []byte
}
type EncodedSource func(yield func(EncodedChunk) error) error

// ExportEncoded preserves the stored representation, validating encoded CRCs
// without decompressing it. Source bytes remain pinned across the callback;
// neither the volume mutex nor an object stripe is held during consumer I/O.
func (h *Handle) ExportEncoded(k Key, yield func(EncodedChunk) error) (Info, error) {
	info, err := h.RecordInfo(k)
	if err != nil {
		return Info{}, err
	}
	if info.Deleted {
		return info, nil
	}
	pin, err := h.PinRead(k, 0, ^uint64(0))
	if err != nil {
		return Info{}, err
	}
	defer pin.Close()
	return pin.ExportEncoded(yield)
}

// ExportEncoded uses exactly this pin's immutable descriptor and data cut.
// Closing this pin waits for the callback; no volume/object lock is held.
func (pin *PinnedRead) ExportEncoded(yield func(EncodedChunk) error) (Info, error) {
	pin.mu.Lock()
	defer pin.mu.Unlock()
	if pin.closed {
		return Info{}, ErrClosed
	}
	v, o := pin.shadow, pin.object
	var err error
	for _, s := range o.Spans {
		if s.Codec == Raw && !s.Direct && (s.Skip > s.Stored || s.Length > s.Stored-s.Skip) {
			return Info{}, ErrCorrupt
		}
		emit := func(location, stored, decoded uint64, codec Compression, rawCRC, encodedCRC uint32, chunkStart uint64) error {
			start, stop := max(s.Skip, chunkStart), min(s.Skip+s.Length, chunkStart+decoded)
			if start >= stop {
				return nil
			}
			if stored == 0 || stored > BlockSize || decoded == 0 || decoded > BlockSize || !codec.valid() {
				return ErrCorrupt
			}
			credit, err := v.reserveControl(stored)
			if err != nil {
				return err
			}
			if credit != nil {
				defer credit.Release()
			}
			data := make([]byte, int(stored))
			if e := v.readBytes(data, location); e != nil {
				return e
			}
			if checksum(data) != encodedCRC {
				return ErrCorrupt
			}
			return yield(EncodedChunk{Offset: s.Offset + start - s.Skip, Length: stop - start, Skip: start - chunkStart, DecodedLength: uint32(decoded), Codec: codec, RawCRC: rawCRC, EncodedCRC: encodedCRC, Data: data})
		}
		if s.Direct {
			if err = emit(s.Location, s.Stored, s.Checksums>>32, s.Codec, s.CRC, uint32(s.Checksums), 0); err != nil {
				return Info{}, err
			}
			continue
		}
		first, last := s.Skip/BlockSize, (s.Skip+s.Length-1)/BlockSize
		for i := first; i <= last; i++ {
			if s.Codec == Raw {
				n := min(uint64(BlockSize), s.Stored-i*BlockSize)
				crc := s.CRC
				if s.Checksums != 0 {
					var b [4]byte
					if err = v.readBytes(b[:], s.Checksums+i*4); err != nil {
						return Info{}, err
					}
					crc = diskOrder.Uint32(b[:])
				}
				err = emit(s.Location+i*BlockSize, n, n, Raw, crc, crc, i*BlockSize)
			} else {
				var b [32]byte
				if err = v.readBytes(b[:], s.Location+8+i*32); err != nil {
					return Info{}, err
				}
				off, n := diskOrder.Uint64(b[:]), uint64(diskOrder.Uint32(b[8:]))
				if off > s.Stored || n > s.Stored-off {
					return Info{}, ErrCorrupt
				}
				err = emit(s.Location+off, n, uint64(diskOrder.Uint32(b[12:])), Compression(b[24]), diskOrder.Uint32(b[16:]), diskOrder.Uint32(b[20:]), i*BlockSize)
			}
			if err != nil {
				return Info{}, err
			}
		}
	}
	return o.Info, nil
}

// RestoreEncoded captures verified encoded chunks in one source pass, packs
// private native arenas, and publishes them without recompression or recopy.
// This trusted migration API requires ImportShadow and no request receipt.
func (h *Handle) RestoreEncoded(k Key, info Info, source EncodedSource, opts Options) error {
	if !opts.ImportShadow || opts.RequestID != (ID{}) || source == nil {
		return ErrRange
	}
	v, err := h.operationVolume(true)
	if err != nil {
		return err
	}
	reservation, err := v.BeginImport(k, info, opts, h.borrowedGuard())
	if err != nil {
		return err
	}
	defer reservation.Abort()
	reservation.requireShadow = true
	if err = source(func(c EncodedChunk) error { return reservation.addEncodedGuarded(c, h.borrowedGuard()) }); err != nil {
		return err
	}
	if err = reservation.Seal(); err != nil {
		return err
	}
	return h.restoreWithImport(k, info, nil, opts.WithImportReservation(reservation))
}
