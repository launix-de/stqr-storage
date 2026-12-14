// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"

	"github.com/launix-de/stqr-storage/volume"
)

// consume must neither retain the bytes nor reenter h. Only fragmented or
// sparse records need assembly for parsers requiring contiguous input.
func withMetadataBytes(h *volume.Handle, key volume.Key, consume func([]byte) error) error {
	_, err := h.WithReadView(key, 0, ^uint64(0), func(view volume.ReadView) error {
		if len(view.Segments) == 1 && view.Segments[0].Data != nil {
			return consume(view.Segments[0].Data)
		}
		buf := bytes.NewBuffer(make([]byte, 0, view.Length))
		if _, err := view.WriteTo(buf); err != nil {
			return err
		}
		return consume(buf.Bytes())
	})
	return err
}

func checkMetadataBytes(h *volume.Handle, key volume.Key, want []byte, mismatch error) error {
	return withMetadataBytes(h, key, func(data []byte) error {
		if !bytes.Equal(data, want) {
			return mismatch
		}
		return nil
	})
}
