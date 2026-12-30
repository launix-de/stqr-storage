// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package udpwire

import (
	"encoding/binary"
	"errors"
	"net"
	"runtime"
	"unsafe"

	"golang.org/x/sys/unix"
)

func Open(local, remote net.IP) (*Sender, string, error) {
	if local.To4() == nil || remote.To4() == nil {
		return nil, "", ErrWindow
	}
	c, err := socket(local)
	if err != nil {
		return nil, "", err
	}
	raw, err := c.SyscallConn()
	if err == nil {
		var opt error
		err = raw.Control(func(fd uintptr) { opt = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_ZEROCOPY, 1) })
		if err == nil {
			err = opt
		}
	}
	if err != nil {
		c.Close()
		return nil, "", err
	}
	s := &Sender{conn: c, raw: raw, ip: remote, jobs: make(chan *message), pulse: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
	offer := s.k.offer(c.LocalAddr().(*net.UDPAddr).Port)
	go s.run()
	return s, offer, nil
}

type submission struct {
	owner *message
	pins  runtime.Pinner
	short bool
}

func (b *submission) release() { b.pins.Unpin() }

// UDP_SEGMENT repeats a full packet header in each datagram. The iovecs
// point at the original read view, including across physical extent edges.
func (s *Sender) submit(peer *net.UDPAddr, batch []*packet) (*submission, error) {
	job := &submission{owner: batch[0].owner}
	parts := make([][]byte, 0, len(batch)*2+1)
	for _, p := range batch {
		parts = append(parts, p.header[:])
		parts = append(parts, p.parts...)
	}
	total := 0
	for _, part := range parts {
		job.pins.Pin(&part[0])
		total += len(part)
	}
	var control []byte
	if len(batch) > 1 {
		control = make([]byte, unix.CmsgSpace(2))
		h := (*unix.Cmsghdr)(unsafe.Pointer(&control[0]))
		h.Level = unix.SOL_UDP
		h.Type = unix.UDP_SEGMENT
		h.SetLen(unix.CmsgLen(2))
		*(*uint16)(unsafe.Pointer(&control[unix.CmsgLen(0)])) = prefix + Payload
	}
	dst := &unix.SockaddrInet4{Port: peer.Port, Addr: [4]byte(peer.IP.To4())}
	var n int
	var sendErr error
	err := s.raw.Write(func(fd uintptr) bool {
		n, sendErr = unix.SendmsgBuffers(int(fd), parts, control, dst, unix.MSG_ZEROCOPY|unix.MSG_DONTWAIT)
		return !errors.Is(sendErr, unix.EAGAIN)
	})
	if err == nil {
		err = sendErr
	}
	if err != nil {
		job.release()
		return nil, err
	}
	// Even an unexpected short submission must retain pins until completion.
	job.short = n != total
	return job, nil
}

func (s *Sender) receive(out chan<- event) {
	defer close(out)
	var ancillary [256]byte
	var input [reportSize + 1]byte
	for {
		var e event
		err := s.raw.Read(func(fd uintptr) bool {
			for {
				_, n, _, _, err := unix.Recvmsg(int(fd), nil, ancillary[:], unix.MSG_ERRQUEUE|unix.MSG_DONTWAIT)
				if err == nil {
					msgs, _ := unix.ParseSocketControlMessage(ancillary[:n])
					for _, m := range msgs {
						if m.Header.Level != unix.IPPROTO_IP || m.Header.Type != unix.IP_RECVERR || len(m.Data) < 16 || m.Data[4] != unix.SO_EE_ORIGIN_ZEROCOPY {
							continue
						}
						e.first = binary.NativeEndian.Uint32(m.Data[8:])
						e.last = binary.NativeEndian.Uint32(m.Data[12:])
						e.copied = m.Data[6]&unix.SO_EE_CODE_ZEROCOPY_COPIED != 0
						return true
					}
					continue
				}
				if err == unix.EINTR {
					continue
				}
				n, from, err := unix.Recvfrom(int(fd), input[:], unix.MSG_DONTWAIT)
				if err == unix.EAGAIN {
					return false
				}
				if err != nil {
					continue
				}
				src, ok := from.(*unix.SockaddrInet4)
				if !ok || n > reportSize {
					continue
				}
				e.from = &net.UDPAddr{IP: src.Addr[:], Port: src.Port}
				e.data = append([]byte(nil), input[:n]...)
				return true
			}
		})
		if err != nil {
			return
		}
		select {
		case out <- e:
		case <-s.done:
			return
		}
	}
}
