// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"math"

	"github.com/launix-de/stqr-storage/internal/transfer"
)

const (
	ObjectSubscribe               uint16 = 0x0110
	ObjectShare                   uint16 = 0x124
	ShareRelease                  uint16 = 0x125
	CapabilityShare               uint64 = 1 << 28
	ObjectInvalidate              uint16 = 0x0123
	ObjectUnsubscribe             uint16 = 0x0111
	ObjectUpdateMessage           uint16 = 0x0112
	SubscriptionMoved             uint16 = 0x0113
	SubscriptionAck               uint16 = 0x0114
	CapabilityObjectSubscriptions uint64 = 512
	CapabilityOrderedMutationPush uint64 = 1 << 22
)
const (
	UpdateReplace uint8 = iota
	UpdateRangeWrite
	UpdateAppend
	UpdateTruncate
	UpdateDelete
	UpdateResyncRequired
	UpdateInvalidated
)

// SubscribeOptions selects the same snapshot as Get/GetRange. A resume request
// may return a new complete snapshot when retained replay is unavailable.
type SubscribeOptions struct {
	ID             ID
	Ranged         bool
	Offset, Length uint64
	Resume         *uint64
}

type InvalidateOptions = SubscribeOptions

type ObjectUpdate struct {
	Subscription      ID
	Cursor            uint64
	Part, Parts       uint32
	Change            uint8
	Offset, NewLength uint64
	Data              []byte
}

func (u ObjectUpdate) valid() bool {
	return !(u.Subscription == (ID{}) || u.Cursor == 0 || u.Parts == 0 || u.Part >= u.Parts || u.Change > UpdateInvalidated || uint64(len(u.Data)) > math.MaxUint64-u.Offset || u.Change == UpdateInvalidated && len(u.Data) != 0)
}
func (u ObjectUpdate) MarshalBinary() ([]byte, error) {
	return u.MarshalTransfer(false)
}

// MarshalTransfer encodes according to the receiving session's HELLO.
func (u ObjectUpdate) MarshalTransfer(raw bool) ([]byte, error) {
	if !u.valid() {
		return nil, ErrProtocol
	}
	e := Encoder{}
	e.ID(u.Subscription)
	e.U64(u.Cursor)
	e.U32(u.Part)
	e.U32(u.Parts)
	e.U8(u.Change)
	e.U64(u.Offset)
	e.U64(u.NewLength)
	e.U8(0)
	e.U64(uint64(len(u.Data)))
	digest := transfer.Sum(u.Data, raw)
	e.B = append(e.B, digest[:]...)
	e.Blob(u.Data)
	return e.B, nil
}
func DecodeObjectUpdate(b []byte) (ObjectUpdate, error) { return decodeObjectUpdate(b, false) }

func decodeObjectUpdate(b []byte, raw bool) (ObjectUpdate, error) {
	d := Decoder{B: b}
	u := ObjectUpdate{Subscription: d.ID(), Cursor: d.U64(), Part: d.U32(), Parts: d.U32(), Change: d.U8(), Offset: d.U64(), NewLength: d.U64()}
	mode, total, digest, data := decodeTransfer(&d)
	if d.Done() != nil || mode != 0 || total != uint64(len(data)) || transfer.Sum(data, raw) != digest {
		return u, ErrProtocol
	}
	u.Data = data
	if !u.valid() {
		return u, ErrProtocol
	}
	return u, nil
}
