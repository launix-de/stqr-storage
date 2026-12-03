// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"io"
)

// conditionalS3Source reads a bounded chunk directly from the native upload
// object. Each range rechecks the full header+length; changed upload metadata
// invalidates the attempt instead of mixing concurrently replaced parts.
type conditionalS3Source struct {
	ctx            context.Context
	store          S3Store
	id             ObjectID
	condition      ReadCondition
	offset, length uint64
	position       int64
}
type fixedSliceWriter struct {
	data []byte
	used int
}

func (w *fixedSliceWriter) Write(p []byte) (int, error) {
	if len(p) > len(w.data)-w.used {
		return 0, ErrProtocol
	}
	n := copy(w.data[w.used:], p)
	w.used += n
	return n, nil
}
func (s *conditionalS3Source) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, ErrRange
	}
	if len(p) == 0 {
		return 0, nil
	}
	if uint64(off) >= s.length {
		return 0, io.EOF
	}
	want := min(uint64(len(p)), s.length-uint64(off))
	n := 0
	for uint64(n) < want {
		count := min(uint64(transferChunk), want-uint64(n))
		w := fixedSliceWriter{data: p[n : n+int(count)]}
		_, err := s.store.GetRangeToMatching(s.ctx, s.id, s.offset+uint64(off)+uint64(n), count, s.condition, &w)
		n += w.used
		if err != nil {
			return n, err
		}
		if w.used != int(count) {
			return n, io.ErrUnexpectedEOF
		}
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
func (s *conditionalS3Source) Read(p []byte) (int, error) {
	n, e := s.ReadAt(p, s.position)
	s.position += int64(n)
	return n, e
}
func (s *conditionalS3Source) Seek(off int64, whence int) (int64, error) {
	pos := off
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		pos += s.position
	case io.SeekEnd:
		pos += int64(s.length)
	default:
		return 0, ErrRange
	}
	if pos < 0 {
		return 0, ErrRange
	}
	s.position = pos
	return pos, nil
}
func (s *conditionalS3Source) Close() error { return nil }
func s3HeaderSource(raw []byte, body io.Reader, length uint64, ctx context.Context) (*chainedSource, error) {
	source, err := newReplaySource(ctx, body, length)
	if err != nil {
		return nil, err
	}
	chain := chainSources(io.NewSectionReader(bytes.NewReader(raw), 0, int64(len(raw))), io.NewSectionReader(source, 0, int64(length)))
	chain.closers = []io.Closer{source}
	return chain, nil
}
