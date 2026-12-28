// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package server

import (
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

type linuxSocketOutput struct{ raw syscall.RawConn }

func newSocketOutputPort(conn net.Conn) socketOutputPort {
	// Raw writes are valid only on this exact plaintext TCP stream. In
	// particular, never bypass TLS or an opaque connection wrapper.
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		return nil
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return nil
	}
	return &linuxSocketOutput{raw: raw}
}

func (p *linuxSocketOutput) tryWrite(data []byte) (int, error) {
	n := 0
	var sendErr error
	// Control never enters Go's writable-poll wait. MSG_DONTWAIT makes this
	// property explicit even if another component changes descriptor flags.
	err := p.raw.Control(func(fd uintptr) {
		n, sendErr = unix.SendmsgN(int(fd), data, nil, nil, unix.MSG_DONTWAIT|unix.MSG_NOSIGNAL)
	})
	if err != nil {
		return 0, err
	}
	if sendErr == unix.EAGAIN || sendErr == unix.EWOULDBLOCK || sendErr == unix.EINTR {
		return max(n, 0), nil
	}
	return max(n, 0), sendErr
}
