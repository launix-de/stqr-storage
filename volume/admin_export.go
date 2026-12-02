// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"encoding/json"
	"errors"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"io"
)

// Export streams bounded, per-object immutable snapshots. It deliberately does
// not promise a cross-object transaction: quiesce writers or export a COW copy
// when the application requires a single consistent multi-object cut.
func (v *Volume) Export(dst io.Writer) error {
	if dst == nil {
		return ErrRange
	}
	h, err := v.Open(false)
	if err != nil {
		return err
	}
	defer h.Close()
	state, err := v.acquirePublishedRead()
	if err != nil {
		return err
	}
	err = state.view.walkIndexBounds(indexKey{3}, indexKey{4}, func(indexEntry) error { return ErrBusy })
	state.release()
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(dst)
	if err = encoder.Encode(snapshotFrame{Kind: "STQR-SNAPSHOT-2"}); err != nil {
		return err
	}
	metadataCredit, err := v.exportLocalMetadata(encoder)
	if metadataCredit != nil {
		defer metadataCredit.Release()
	}
	if err != nil {
		return err
	}
	scratch, err := v.reserveControl(4 * (64 << 10))
	if err != nil {
		return err
	}
	if scratch != nil {
		defer scratch.Release()
	}
	buffer := make([]byte, 64<<10)
	var cursor *Key
	for {
		records, err := h.ScanObjects(cursor, 128)
		if err != nil {
			return err
		}
		if len(records) == 0 {
			break
		}
		for _, record := range records {
			frame, err := withPublishedObjectHandle(h, record.Key, func(_ *Volume, o *object) (snapshotFrame, error) {
				return snapshotFrame{Kind: "object", Key: record.Key, Info: o.Info, Segmented: o.Segmented, ImportShadow: o.importShadow}, nil
			})
			if errors.Is(err, ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if frame.Info.Deleted {
				if err = encoder.Encode(frame); err != nil {
					return err
				}
				if err = encoder.Encode(snapshotFrame{Kind: "end"}); err != nil {
					return err
				}
				continue
			}
			pin, err := v.PinRead(record.Key, 0, ^uint64(0), nil)
			if errors.Is(err, ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			err = func() error {
				defer pin.Close()
				frame.Info, frame.Segmented, frame.ImportShadow = pin.Info(), pin.object.Segmented, pin.object.importShadow
				if err := encoder.Encode(frame); err != nil {
					return err
				}
				for _, extent := range pin.Extents() {
					if extent.Zero {
						continue
					}
					for off := uint64(0); off < extent.Length; {
						n := min(uint64(len(buffer)), extent.Length-off)
						if _, err := pin.ReadAt(buffer[:n], int64(extent.Offset+off)); err != nil {
							return err
						}
						if err := encoder.Encode(snapshotFrame{Kind: "data", Offset: extent.Offset + off, Data: buffer[:n]}); err != nil {
							return err
						}
						off += n
					}
				}
				return encoder.Encode(snapshotFrame{Kind: "end"})
			}()
			if err != nil {
				return err
			}
		}
		key := records[len(records)-1].Key
		cursor = &key
	}
	var after *ID
	for {
		records, err := h.ScanRequestRecords(after, 128)
		if err != nil {
			return err
		}
		if len(records) == 0 {
			break
		}
		for _, record := range records {
			state, err := v.acquirePublishedRead()
			if err != nil {
				return err
			}
			d, found, err := state.view.loadDedupe(record.ID)
			state.release()
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			current := RequestRecord{ID: record.ID, Key: d.Key, Fingerprint: d.Fingerprint, Result: d.Result}
			if err = encoder.Encode(snapshotFrame{Kind: "request", Request: current, ImportShadow: d.importShadow}); err != nil {
				return err
			}
		}
		id := records[len(records)-1].ID
		after = &id
	}
	return encoder.Encode(snapshotFrame{Kind: "complete"})
}

func (v *Volume) exportLocalMetadata(encoder *json.Encoder) (*memorybudget.Credit, error) {
	state, err := v.acquirePublishedRead()
	if err != nil {
		return nil, err
	}
	credit, err := v.reserveControl(state.view.sb.LocalMetadataSize*4 + PageSize)
	if err != nil {
		state.release()
		return nil, err
	}
	data, _, err := state.view.localMetadataLocked()
	state.release()
	if err != nil {
		return credit, err
	}
	if len(data) == 0 {
		return credit, nil
	}
	return credit, encoder.Encode(snapshotFrame{Kind: "local-metadata", Data: data})
}
