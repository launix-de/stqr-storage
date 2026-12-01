//go:build !linux

// SPDX-License-Identifier: GPL-3.0-only
package nbd

import (
	"context"
	"net"
)

// Portable transports observe peer closure through normal reads/writes. Server
// context cancellation still closes the connection and wakes buffer admission.
func watchPeerClose(context.Context, net.Conn, context.CancelFunc) func() { return func() {} }
