// SPDX-License-Identifier: GPL-3.0-only
package frames

import (
	"bytes"
	"io"
	"time"

	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

// Conn carries complete STQR messages with a single reader and writer.
type Conn interface {
	Close() error
	SetWriteDeadline(time.Time) error
	NextReader() (int, io.Reader, error)
	WriteMessage(int, []byte) error
}

// Owned carries an already assembled message and the reservation for its
// backing storage. The reader can adopt both after checking the envelope.
type Owned struct {
	*bytes.Buffer
	Credit *memorybudget.Credit
}
