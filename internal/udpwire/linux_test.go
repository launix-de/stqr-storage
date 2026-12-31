// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package udpwire

import (
	"bytes"
	"testing"

	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"golang.org/x/sys/unix"
)

// Drive the actual recvmsg path. An unexpected frame must never modify
// a committed slot, including when a duplicate arrives during prediction.
func TestFragmentReceiveInterleaved(t *testing.T) {
	fd, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_DGRAM|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd[0])
	defer unix.Close(fd[1])
	pool := memorybudget.New(1 << 20)
	var delivered []uint64
	r := Receiver{
		Reserve: func(n uint64) (*memorybudget.Credit, bool) { return pool.TryReserve(nil, n) },
		Deliver: func(id uint64, b []byte, credit *memorybudget.Credit) {
			defer credit.Release()
			delivered = append(delivered, id)
			for i, c := range b {
				if c != byte(id*10+uint64(i/Payload)) {
					t.Fatalf("frame %d byte %d modified", id, i)
				}
			}
		},
	}
	defer r.Close()
	c := Client{payload: Payload}
	in := packetReader{client: &c, receiver: &r}
	var tx key
	send := func(seq, id, index, total uint64, bad bool) {
		n := min(uint64(Payload), total-index*Payload)
		p := make([]byte, prefix, prefix+n)
		order.PutUint64(p[16:], seq)
		order.PutUint64(p[24:], id)
		order.PutUint64(p[32:], index)
		order.PutUint64(p[40:], total)
		b := bytes.Repeat([]byte{byte(id*10 + index)}, int(n))
		tx.sign(p, b)
		if bad {
			b[0] ^= 1
		}
		if _, err := unix.Write(fd[0], append(p, b...)); err != nil {
			t.Fatal(err)
		}
		if !in.read(uintptr(fd[1])) || in.err != nil {
			t.Fatal(in.err)
		}
		if in.m != nil {
			if bad {
				t.Fatal("corrupt packet committed")
			}
			if err := r.commit(in.f, in.m); err != nil {
				t.Fatal(err)
			}
		}
	}
	const size = 7*Payload + 3
	send(0, 1, 0, size, false)
	if in.read(uintptr(fd[1])) {
		t.Fatal("empty socket should yield")
	}
	send(1, 2, 0, 13, false)
	send(2, 1, 1, size, false)
	send(4, 1, 3, size, false)
	send(2, 1, 1, size, false)
	send(3, 1, 2, size, false)
	send(5, 1, 4, size, false)
	send(6, 1, 5, size, true)
	send(6, 1, 5, size, false)
	send(7, 1, 6, size, false)
	send(8, 1, 7, size, false)
	if len(delivered) != 2 || delivered[0] != 2 || delivered[1] != 1 || r.next != 9 {
		t.Fatal(delivered, r.next)
	}
	if n, _ := pool.Usage(); n != 0 {
		t.Fatal(n)
	}
}
