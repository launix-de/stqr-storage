// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package udpwire

import (
	"encoding/binary"
	"errors"
	"net"
	"runtime"
	"syscall"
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
	s.out.write = s.out.send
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

// The sender loop owns this reusable syscall descriptor. Only the data
// referenced by its vectors needs to survive until error-queue completion.
type sendState struct {
	addr    unix.RawSockaddrInet4
	control [4]uint64
	vectors []unix.Iovec
	msg     unix.Msghdr
	write   func(uintptr) bool
	n       uintptr
	errno   syscall.Errno
}

func (o *sendState) send(fd uintptr) bool {
	for {
		o.n, _, o.errno = syscall.Syscall(unix.SYS_SENDMSG, fd, uintptr(unsafe.Pointer(&o.msg)), unix.MSG_ZEROCOPY|unix.MSG_DONTWAIT)
		if o.errno != unix.EINTR {
			return o.errno != unix.EAGAIN
		}
	}
}

func (s *Sender) submit(peer *net.UDPAddr, batch []*packet) (*submission, error) {
	job := &submission{owner: batch[0].owner}
	o := &s.out
	count := len(batch)
	for _, p := range batch {
		count += len(p.parts)
	}
	if cap(o.vectors) < count {
		o.vectors = make([]unix.Iovec, max(16, count))
	}
	vec := o.vectors[:count]
	total, i := 0, 0
	add := func(part []byte) {
		job.pins.Pin(&part[0])
		vec[i].Base = &part[0]
		vec[i].SetLen(len(part))
		total += len(part)
		i++
	}
	for _, p := range batch {
		add(p.header[:])
		for _, part := range p.parts {
			add(part)
		}
	}
	o.addr.Family = unix.AF_INET
	o.addr.Addr = [4]byte(peer.IP.To4())
	order.PutUint16((*[2]byte)(unsafe.Pointer(&o.addr.Port))[:], uint16(peer.Port))
	o.msg = unix.Msghdr{Name: (*byte)(unsafe.Pointer(&o.addr)), Namelen: unix.SizeofSockaddrInet4, Iov: &vec[0]}
	o.msg.SetIovlen(count)
	if len(batch) > 1 {
		control := (*[32]byte)(unsafe.Pointer(&o.control))
		h := (*unix.Cmsghdr)(unsafe.Pointer(control))
		h.Level = unix.SOL_UDP
		h.Type = unix.UDP_SEGMENT
		h.SetLen(unix.CmsgLen(2))
		segment := uint16(prefix)
		for _, part := range batch[0].parts {
			segment += uint16(len(part))
		}
		binary.NativeEndian.PutUint16(control[unix.CmsgLen(0):], segment)
		o.msg.Control = &control[0]
		o.msg.SetControllen(unix.CmsgSpace(2))
	}
	err := s.raw.Write(o.write)
	clear(vec)
	if err == nil && o.errno != 0 {
		err = o.errno
	}
	if err != nil {
		job.release()
		return nil, err
	}
	job.short = o.n != uintptr(total)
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

// Leave room for IPv4, UDP and the message fragment header. Keep one
// submission below the scatter/gather limit even on high-MTU interfaces.
func routePayload(c *net.UDPConn) int {
	raw, err := c.SyscallConn()
	if err != nil {
		return Payload
	}
	mtu := 0
	raw.Control(func(fd uintptr) { mtu, _ = unix.GetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_MTU) })
	return max(Payload, min(maxPayload, mtu-20-8-prefix))
}

// The sole reader peeks at the routing prefix and scatters directly into
// the reassembly buffer. Control packets fit completely in the prefix.
// A connected socket needs no source address. Keep the two iovecs on
// the stack. The kernel consumes them synchronously before recvmsg returns.
func receiveInto(fd uintptr, header, dst []byte, flags uintptr) (int, error) {
	var vec [2]unix.Iovec
	vec[0].Base = &header[0]
	vec[0].SetLen(len(header))
	msg := unix.Msghdr{Iov: &vec[0]}
	msg.SetIovlen(1)
	if len(dst) > 0 {
		vec[1].Base = &dst[0]
		vec[1].SetLen(len(dst))
		msg.SetIovlen(2)
	}
	n, _, errno := syscall.Syscall(unix.SYS_RECVMSG, fd, uintptr(unsafe.Pointer(&msg)), flags|unix.MSG_DONTWAIT|unix.MSG_TRUNC)
	if errno != 0 {
		return 0, errno
	}
	return int(n), nil
}

func (in *packetReader) read(fd uintptr) bool {
	h, c, r := in.header[:], in.client, in.receiver
	n, err := receiveInto(fd, h, nil, unix.MSG_PEEK)
	in.n, in.m, in.err = n, nil, err
	if err != nil {
		return err != unix.EAGAIN
	}
	if n > prefix && n <= prefix+c.payload {
		f := Fragment{Seq: order.Uint64(h[tag:]), ID: [16]byte(h[24:40]), Offset: order.Uint32(h[40:]), Total: order.Uint32(h[44:])}
		if f.Total <= MaxReply && !r.Has(f.Seq) {
			fresh := r.pending[f.ID] == nil
			m, err := r.prepare(f, n-prefix, uint32(c.payload))
			if err == nil {
				dst := m.data[int(f.Offset) : int(f.Offset)+n-prefix]
				got, op := receiveInto(fd, in.actual[:], dst, 0)
				in.err = op
				if got == n && in.actual == in.header && c.k.valid(in.actual[:], dst) {
					in.f, in.m = f, m
				} else {
					if fresh {
						delete(r.pending, f.ID)
						m.release()
					}
					in.n = 0
				}
				return true
			}
			if !errors.Is(err, ErrWindow) {
				in.err = err
				return true
			}
		}
	}
	in.n, in.err = receiveInto(fd, h, nil, 0)
	if in.n > prefix {
		in.n = 0
	}
	return true
}
