// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"io"

	"github.com/launix-de/stqr-storage/client"
)

// Exact owned capacities are admitted before allocation, including the old+new
// peak during growth. Returned bytes retain their credit through consumer scope.
type s3MetadataBuffer struct {
	ctx     context.Context
	data    []byte
	release func()
	limit   int64
}

func (b *s3MetadataBuffer) Write(p []byte) (int, error) {
	if err := b.ctx.Err(); err != nil {
		return 0, err
	}
	if len(p) > int(^uint(0)>>1)-len(b.data) {
		return 0, client.ErrWouldBlock
	}
	n := len(b.data) + len(p)
	if b.limit > 0 && int64(n) > b.limit {
		return 0, client.ErrRange
	}
	if n > cap(b.data) {
		size := max(n, max(256, cap(b.data)*2))
		release, err := client.ReserveMetadataMemory(b.ctx, uint64(size)+64)
		if err != nil {
			return 0, err
		}
		next := make([]byte, len(b.data), size)
		copy(next, b.data)
		if b.release != nil {
			b.release()
		}
		b.release = release
		b.data = next
	}
	old := len(b.data)
	b.data = b.data[:n]
	copy(b.data[old:], p)
	return len(p), nil
}
func (b *s3MetadataBuffer) Close() {
	if b.release != nil {
		b.release()
		b.release = nil
	}
	b.data = nil
}
func s3ReadMetadataBody(ctx context.Context, src io.Reader, limit int64) ([]byte, func(), error) {
	b := &s3MetadataBuffer{ctx: ctx, limit: limit}
	// One bounded scratch slab, charged before allocation. Typical tiny XML
	// requests never reserve their protocol's maximum permitted body length.
	release, err := client.ReserveMetadataMemory(ctx, 4096)
	if err != nil {
		return nil, nil, err
	}
	defer release()
	scratch := make([]byte, 4096)
	n, err := io.CopyBuffer(b, io.LimitReader(src, limit+1), scratch)
	if err != nil {
		b.Close()
		return nil, nil, err
	}
	if n > limit {
		b.Close()
		return nil, nil, client.ErrRange
	}
	return b.data, b.Close, nil
}

// Check attribute amplification lexically before encoding/xml can allocate its
// Attr slice. Comments, CDATA and directives are skipped without interpreting
// their contents as elements. The real decoder still validates all XML syntax.
func s3XMLMarkupBound(raw []byte) error {
	for i := 0; i < len(raw); i++ {
		if raw[i] != '<' {
			continue
		}
		if bytes.HasPrefix(raw[i:], []byte("<!--")) {
			n := bytes.Index(raw[i+4:], []byte("-->"))
			if n < 0 {
				return client.ErrRange
			}
			i += 4 + n + 2
			continue
		}
		if bytes.HasPrefix(raw[i:], []byte("<![CDATA[")) {
			n := bytes.Index(raw[i+9:], []byte("]]>"))
			if n < 0 {
				return client.ErrRange
			}
			i += 9 + n + 2
			continue
		}
		if bytes.HasPrefix(raw[i:], []byte("<?")) {
			n := bytes.Index(raw[i+2:], []byte("?>"))
			if n < 0 {
				return client.ErrRange
			}
			i += 2 + n + 1
			continue
		}
		attributes, brackets := 0, 0
		var quote byte
		end := false
		declaration := i+1 < len(raw) && raw[i+1] == '!'
		for j := i + 1; j < len(raw); j++ {
			c := raw[j]
			if quote != 0 {
				if c == quote {
					quote = 0
				}
				continue
			}
			if c == '\'' || c == '"' {
				quote = c
				continue
			}
			if declaration {
				if c == '[' {
					brackets++
				}
				if c == ']' {
					brackets--
				}
			} else if c == '=' {
				attributes++
				if attributes > 64 {
					return client.ErrRange
				}
			}
			if c == '>' && brackets <= 0 {
				i = j
				end = true
				break
			}
		}
		if !end {
			return client.ErrRange
		}
	}
	return nil
}
