// SPDX-License-Identifier: GPL-3.0-only
package server

const inlineObjectDownload = 1 << 20

// Enough space for ObjectInfo, optional range metadata and the inline transfer
// header. Keeping it before the payload lets the final response own the same
// buffer, rather than copying the snapshot again during protocol encoding.
const objectDownloadHeader = 128

// objectDownload is an inline-only owned response buffer. Larger replies use
// pinned object streams directly; crossing this bound never creates a file.
type objectDownload struct {
	memory    []byte // header reserve followed by payload
	streaming bool   // HTTP has no large-response chunk transport
}

func (d *objectDownload) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	used := max(0, len(d.memory)-objectDownloadHeader)
	if len(p) <= inlineObjectDownload-used {
		need := objectDownloadHeader + used + len(p)
		if cap(d.memory) < need {
			capacity := min(inlineObjectDownload+objectDownloadHeader, max(need, cap(d.memory)*2))
			memory := make([]byte, objectDownloadHeader+used, capacity)
			copy(memory, d.memory)
			d.memory = memory
		}
		d.memory = append(d.memory, p...)
		return len(p), nil
	}
	return 0, fail(400, "large responses require direct pinned streaming")
}

func (d *objectDownload) inline(header []byte) []byte {
	if len(d.memory) == 0 {
		return header
	}
	// Keep future protocol extensions correct if their header grows beyond the
	// current reserve. Existing messages fit without a second payload copy.
	if len(header) > objectDownloadHeader {
		return append(header, d.memory[objectDownloadHeader:]...)
	}
	out := d.memory[objectDownloadHeader-len(header):]
	copy(out, header)
	return out
}

// Close releases the owned inline buffer; no filesystem staging ever exists.
func (d *objectDownload) Close() { d.memory = nil }
