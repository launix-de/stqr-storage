// SPDX-License-Identifier: GPL-3.0-only
package frames

import (
	"io"
	"time"
)

// Conn carries complete STQR messages with a single reader and writer.
type Conn interface {
	Close() error
	SetWriteDeadline(time.Time) error
	NextReader() (int, io.Reader, error)
	WriteMessage(int, []byte) error
}
