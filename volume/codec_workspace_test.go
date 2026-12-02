// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"io"
	"runtime"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/ulikunitz/xz"
)

// A cold tiny object must not allocate the libraries' multi-megabyte default
// dictionaries/frame buffers behind a one-megabyte working-memory admission.
func TestTinyCodecWorkspaceDoesNotAllocateMultiMegabyteDefaults(t *testing.T) {
	for _, codec := range []Compression{LZ4, XZ} {
		t.Run(codec.String(), func(t *testing.T) {
			runtime.GC()
			runtime.GC() // Empty both generations of library scratch pools.
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			encoded, err := compressBlock(codec, []byte("small storage payload"))
			runtime.ReadMemStats(&after)
			if err != nil {
				t.Fatal(err)
			}
			if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 1<<20 {
				t.Fatalf("tiny codec allocated %d bytes behind a 1 MiB workspace", allocated)
			}
			runtime.GC()
			runtime.GC()
			runtime.ReadMemStats(&before)
			decoded, err := decompressBlock(codec, encoded, uint32(len("small storage payload")))
			runtime.ReadMemStats(&after)
			if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 1<<20 {
				t.Fatalf("tiny codec read allocated %d bytes", allocated)
			}
			if err != nil || string(decoded) != "small storage payload" {
				t.Fatal("codec round trip", string(decoded), err)
			}
		})
	}
	// Prove the allocation oracle detects the original LZ4 default, even with
	// an io.Discard consumer that never allocates an encoded payload buffer.
	runtime.GC()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	legacy := lz4.NewWriter(io.Discard)
	if _, err := legacy.Write([]byte("small storage payload")); err != nil {
		t.Fatal(err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	if after.TotalAlloc-before.TotalAlloc <= 1<<20 {
		t.Fatal("allocation oracle missed the unbounded default-frame control")
	}
}

func TestBoundedCodecWorkspaceReadsPreviouslyWrittenFrames(t *testing.T) {
	payload := bytes.Repeat([]byte("self-describing frames remain readable\n"), 8192)
	for _, codec := range []Compression{LZ4, XZ} {
		t.Run(codec.String(), func(t *testing.T) {
			var legacy bytes.Buffer
			var writer io.WriteCloser
			if codec == LZ4 {
				writer = lz4.NewWriter(&legacy)
			} else {
				var err error
				writer, err = (xz.WriterConfig{DictCap: 1 << 20}).NewWriter(&legacy)
				if err != nil {
					t.Fatal(err)
				}
			}
			if _, err := writer.Write(payload); err != nil {
				t.Fatal(err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			for _, encoded := range [][]byte{legacy.Bytes(), mustEncodeBoundedCodec(t, codec, payload)} {
				decoded, err := decompressBlock(codec, encoded, uint32(len(payload)))
				if err != nil || !bytes.Equal(decoded, payload) {
					t.Fatal("legacy/new frame round trip", err)
				}
			}
		})
	}
}

func mustEncodeBoundedCodec(t *testing.T, codec Compression, payload []byte) []byte {
	t.Helper()
	encoded, err := compressBlock(codec, payload)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}
