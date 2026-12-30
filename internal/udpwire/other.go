// SPDX-License-Identifier: GPL-3.0-only
//go:build !linux

package udpwire

import "net"

func Open(local, remote net.IP) (*Sender, string, error) { return nil, "", ErrClosed }

type submission struct {
	owner *message
	short bool
}

func (b *submission) release()                                        {}
func (s *Sender) submit(*net.UDPAddr, []*packet) (*submission, error) { return nil, ErrClosed }
func (s *Sender) receive(out chan<- event)                            { close(out) }
