// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package udpwire

import (
	"encoding/binary"
	"errors"
	"net"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

func Open(local, remote net.IP) (*Sender, string, error) {
	if local != nil && local.To4() == nil || remote.To4() == nil {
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
	s := &Sender{conn: c, raw: raw, ip: remote, jobs: make(chan *message), stop: make(chan struct{}), done: make(chan struct{})}
	s.out.write = s.out.send
	offer := s.k.offer(c.LocalAddr().(*net.UDPAddr).Port)
	go s.run()
	return s, offer, nil
}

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

func (s *Sender) submit(peer *net.UDPAddr, batch []*packet) (bool, error) {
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
	return o.n != uintptr(total), err
}

func (s *Sender) receive(out chan<- event) {
	defer close(out)
	var ancillary [256]byte
	completion := unix.Msghdr{Control: &ancillary[0]}
	var e event
	var src unix.RawSockaddrInet4
	v := unix.Iovec{Base: &e.data[0]}
	v.SetLen(len(e.data))
	msg := unix.Msghdr{Name: (*byte)(unsafe.Pointer(&src)), Iov: &v}
	msg.SetIovlen(1)
	read := func(fd uintptr) bool {
		for {
			// This socket only needs ancillary data from the error queue.
			// Reuse the descriptor and skip sockaddr and payload decoding.
			completion.SetControllen(len(ancillary))
			_, _, err := syscall.RawSyscall(unix.SYS_RECVMSG, fd, uintptr(unsafe.Pointer(&completion)), unix.MSG_ERRQUEUE|unix.MSG_DONTWAIT)
			if err == 0 {
				n := int(completion.Controllen)
				for control := ancillary[:n]; len(control) > 0; {
					h, data, rest, parseErr := unix.ParseOneSocketControlMessage(control)
					if parseErr != nil {
						break
					}
					control = rest
					if h.Level == unix.IPPROTO_IP && h.Type == unix.IP_RECVERR && len(data) >= 16 && data[4] == unix.SO_EE_ORIGIN_ZEROCOPY {
						e.first = binary.NativeEndian.Uint32(data[8:])
						e.last = binary.NativeEndian.Uint32(data[12:])
						return true
					}
				}
				continue
			}
			if err == unix.EINTR {
				continue
			}
			msg.Namelen = unix.SizeofSockaddrInet4
			size, _, errno := syscall.RawSyscall(unix.SYS_RECVMSG, fd, uintptr(unsafe.Pointer(&msg)), unix.MSG_DONTWAIT)
			if errno == unix.EAGAIN {
				return false
			}
			if errno != 0 || size > reportSize || msg.Namelen != unix.SizeofSockaddrInet4 || !s.ip.Equal(net.IP(src.Addr[:])) {
				continue
			}
			e.port = int(order.Uint16((*[2]byte)(unsafe.Pointer(&src.Port))[:]))
			if e.port == 0 {
				continue
			}
			e.n = int(size)
			return true
		}
	}
	for {
		e.port = 0
		if s.raw.Read(read) != nil {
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

// Control packets fit completely in the prefix. A data packet scatters
// into the header and an uncommitted region of the reassembly buffer.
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
	for {
		n, _, errno := syscall.Syscall(unix.SYS_RECVMSG, fd, uintptr(unsafe.Pointer(&msg)), flags|unix.MSG_DONTWAIT|unix.MSG_TRUNC)
		if errno == unix.EINTR {
			continue
		}
		if errno != 0 {
			return 0, errno
		}
		return int(n), nil
	}
}

func (in *packetReader) fragment() Fragment {
	h := in.header[:]
	return Fragment{Seq: order.Uint64(h[tag:]), ID: order.Uint64(h[24:]), Index: order.Uint64(h[32:]), Total: order.Uint64(h[40:])}
}

// The read loop is the only writer to incomplete frames. After a successful
// commit we can lend the next unseen full slot to recvmsg. Never lend a
// short tail: an unrelated full-size datagram would be truncated.
func (in *packetReader) read(fd uintptr) bool {
	if m := in.m; m != nil && m.left > 0 {
		i := in.f.Index + 1
		size := in.client.payload
		start := i * uint64(size)
		if start+uint64(size) <= uint64(len(m.data)) && m.seen[i/64]&(1<<(i%64)) == 0 {
			slot := m.data[start : start+uint64(size)]
			n, err := receiveInto(fd, in.header[:], slot, 0)
			if err == unix.EAGAIN {
				return false
			}
			in.n, in.err, in.m = n, err, nil
			if err != nil || n <= prefix {
				return true
			}
			f := in.fragment()
			if n > prefix+size || in.receiver.Has(f.Seq) || !in.client.k.valid(in.header[:], slot[:n-prefix]) {
				in.n = 0
				return true
			}
			// An interleaved or reordered fragment occupied our prediction.
			// Move only that fragment. Its temporary slot remains unseen.
			actual, dst, err := in.receiver.prepare(f, n-prefix, uint64(size))
			if err == nil {
				if &dst[0] != &slot[0] {
					copy(dst, slot)
				}
				in.f, in.m = f, actual
			} else {
				in.n = 0
				if err != ErrWindow {
					in.err = err
				}
			}
			return true
		}
	}
	return in.peek(fd)
}

func (in *packetReader) peek(fd uintptr) bool {
	h, c, r := in.header[:], in.client, in.receiver
	n, err := receiveInto(fd, h, nil, unix.MSG_PEEK)
	in.n, in.m, in.err = n, nil, err
	if err != nil {
		return err != unix.EAGAIN
	}
	if n > prefix && n <= prefix+c.payload {
		f := in.fragment()
		if !r.Has(f.Seq) {
			m, dst, err := r.prepare(f, n-prefix, uint64(c.payload))
			if err == nil {
				got, op := receiveInto(fd, in.actual[:], dst, 0)
				in.err = op
				if got == n && in.actual == in.header && c.k.valid(in.actual[:], dst) {
					in.f, in.m = f, m
				} else {
					if !m.committed {
						delete(r.pending, f.ID)
						m.credit.Release()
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
