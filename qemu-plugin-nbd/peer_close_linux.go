//go:build linux

// SPDX-License-Identifier: GPL-3.0-only
package nbd

import (
	"context"
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

// A reader waiting for buffer admission cannot observe EOF. Watch only socket
// shutdown/error events; never consume bytes or spin on ordinary readability.
// Control keeps the descriptor alive for each bounded poll, so close/reuse cannot
// make the watcher observe an unrelated descriptor.
func watchPeerClose(ctx context.Context, conn net.Conn, disconnected context.CancelFunc) func() {
	socket, ok := conn.(syscall.Conn)
	if !ok {
		return func() {}
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return func() {}
	}
	ctx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			closed := false
			var pollErr error
			controlErr := raw.Control(func(fd uintptr) {
				polls := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLRDHUP}}
				_, pollErr = unix.Poll(polls, 100)
				closed = polls[0].Revents&(unix.POLLHUP|unix.POLLRDHUP|unix.POLLERR|unix.POLLNVAL) != 0
			})
			if ctx.Err() != nil {
				return
			}
			if closed || controlErr != nil || pollErr != nil && pollErr != unix.EINTR {
				disconnected()
				return
			}
		}
	}()
	return func() { stop(); <-done }
}
