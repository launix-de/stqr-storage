// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"github.com/pierrec/lz4/v4"
	"github.com/ulikunitz/xz"
	"io"
)

func compressBlock(c Compression, b []byte) ([]byte, error) {
	if len(b) > BlockSize || !c.valid() {
		return nil, ErrRange
	}
	if c == Raw {
		return append([]byte(nil), b...), nil
	}
	var out bytes.Buffer
	var w io.WriteCloser
	var e error
	switch c {
	case Gzip:
		w, e = gzip.NewWriterLevel(&out, gzip.BestSpeed)
	case LZ4:
		// The default LZ4 frame allocates multi-megabyte buffers even for a
		// one-byte object. Keep codec workspace inside the admitted envelope;
		// frame blocks remain self-describing and old readers accept this size.
		z := lz4.NewWriter(&out)
		e = z.Apply(lz4.BlockSizeOption(lz4.Block64Kb), lz4.ConcurrencyOption(1))
		w = z
	case XZ:
		// LZMA's matcher owns tables proportional to its dictionary, not the
		// input length. A fixed 1 MiB dictionary substantially exceeds a tiny
		// write's workspace credit. Bound those tables with the input size.
		dictionary := 1 << 12
		for dictionary < 1<<16 && dictionary*2 <= len(b)/16 {
			dictionary *= 2
		}
		w, e = (xz.WriterConfig{DictCap: dictionary}).NewWriter(&out)
	}
	if e != nil {
		return nil, e
	}
	if _, e = w.Write(b); e != nil {
		return nil, e
	}
	if e = w.Close(); e != nil {
		return nil, e
	}
	return out.Bytes(), nil
}
func decompressBlock(c Compression, b []byte, size uint32) ([]byte, error) {
	if size > BlockSize || len(b) > BlockSize*2 || !c.valid() {
		return nil, ErrCorrupt
	}
	if c == Raw {
		if len(b) != int(size) {
			return nil, ErrCorrupt
		}
		return b, nil
	}
	var r io.Reader
	var closeFn func() error
	var e error
	switch c {
	case Gzip:
		var z *gzip.Reader
		z, e = gzip.NewReader(bytes.NewReader(b))
		if e == nil {
			r = z
			closeFn = z.Close
		}
	case LZ4:
		r = lz4.NewReader(bytes.NewReader(b))
	case XZ:
		// ReaderConfig supplies a minimum dictionary, not a maximum. The
		// frame raises it when required, preserving existing 1 MiB frames.
		r, e = (xz.ReaderConfig{DictCap: 1 << 12, SingleStream: true}).NewReader(bytes.NewReader(b))
	}
	if e != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorrupt, e)
	}
	if closeFn != nil {
		defer closeFn()
	}
	out, e := io.ReadAll(io.LimitReader(r, int64(size)+1))
	if e != nil || len(out) != int(size) {
		return nil, fmt.Errorf("%w: compressed block length/checksum", ErrCorrupt)
	}
	return out, nil
}
