// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

const rangeEncodedDescriptorSize = 37

func encodeRangeEncoded(e *client.Encoder, c volume.EncodedChunk) {
	e.U64(c.Offset)
	e.U64(c.Length)
	e.U64(c.Skip)
	e.U32(c.DecodedLength)
	e.U8(uint8(c.Codec))
	e.U32(c.RawCRC)
	e.U32(c.EncodedCRC)
}
func decodeRangeEncoded(d *client.Decoder) volume.EncodedChunk {
	return volume.EncodedChunk{Offset: d.U64(), Length: d.U64(), Skip: d.U64(), DecodedLength: d.U32(), Codec: volume.Compression(d.U8()), RawCRC: d.U32(), EncodedCRC: d.U32()}
}
