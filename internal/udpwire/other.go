// SPDX-License-Identifier: GPL-3.0-only
//go:build !linux

package udpwire

import (
	"net"
)

func Open(local, remote net.IP) (*Sender, string, error) { return nil, "", ErrClosed }

type sendState struct{}

func (s *Sender) submit(*net.UDPAddr, []*packet) (bool, error) { return false, ErrClosed }
func (s *Sender) receive(out chan<- event)                     { close(out) }

func routePayload(*net.UDPConn) int { return Payload }

func (in *packetReader) read(uintptr) bool { in.err = ErrClosed; return true }
