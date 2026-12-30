// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package udpwire

import (
	"bytes"
	"context"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestMappedSend(t *testing.T) {
	ip := net.IPv4(127, 0, 0, 1)
	s, offer, err := Open(ip, ip)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c, err := Join(ip, offer)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	p, err := unix.Mmap(-1, 0, 1<<20, unix.PROT_WRITE|unix.PROT_READ, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Munmap(p)
	for i := range p {
		p[i] = byte(i >> 5)
	}
	got := make(chan []byte, 1)
	go c.Run(&Receiver{Reserve: func(_ [16]byte, n int) ([]byte, func(), error) { return make([]byte, n), func() {}, nil }, Deliver: func(_ [16]byte, b []byte) { got <- b }})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for !s.Ready() {
		if ctx.Err() != nil {
			t.Fatal("handshake timeout")
		}
		runtime.Gosched()
	}
	if err := s.Send(ctx, [16]byte{1}, [][]byte{{4, 5}, p[:81], p[81:]}); err != nil {
		t.Fatal(err)
	}
	select {
	case data := <-got:
		if !bytes.Equal(data[:2], []byte{4, 5}) || !bytes.Equal(data[2:], p) {
			t.Fatal("payload")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	sent, completed, copied := s.Stats()
	if sent == 0 || sent != completed {
		t.Fatal(sent, completed)
	}
	t.Logf("submissions=%d completions=%d copied=%d", sent, completed, copied)
}

// Lose the first packet, two adjacent packets, and the final data packet.
// A marker must repair the tail without another request or a loss timer.
func TestSelectiveRepair(t *testing.T) {
	ip := net.IPv4(127, 0, 0, 1)
	s, offer, err := Open(ip, ip)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	proxy, err := socket(ip)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	server := s.conn.LocalAddr().(*net.UDPAddr)
	fields := strings.Split(offer, ":")
	fields[1] = strconv.Itoa(proxy.LocalAddr().(*net.UDPAddr).Port)
	c, err := Join(ip, strings.Join(fields, ":"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	client := c.LocalAddr().(*net.UDPAddr)
	var attempts [40]atomic.Int32
	go func() {
		var buf [2048]byte
		for {
			n, from, err := proxy.ReadFromUDP(buf[:])
			if err != nil {
				return
			}
			if from.Port == client.Port {
				proxy.WriteToUDP(buf[:n], server)
				continue
			}
			if n > prefix {
				seq := order.Uint64(buf[tag:])
				if seq >= 40 {
					return
				}
				count := attempts[seq].Add(1)
				if count == 1 && (seq == 0 || seq == 5 || seq == 6 || seq == 39) {
					continue
				}
				if seq == 9 {
					proxy.WriteToUDP(buf[:n], client)
				}
			}
			proxy.WriteToUDP(buf[:n], client)
		}
	}()
	data := bytes.Repeat([]byte{27}, 40*Payload)
	got := make(chan []byte, 2)
	go c.Run(&Receiver{Reserve: func(_ [16]byte, n int) ([]byte, func(), error) { return make([]byte, n), func() {}, nil }, Deliver: func(_ [16]byte, b []byte) { got <- b }})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for !s.Ready() {
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		runtime.Gosched()
	}
	if err := s.Send(ctx, [16]byte{3}, [][]byte{data}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !bytes.Equal(<-got, data) {
		t.Fatal("delivery")
	}
	for i := range attempts {
		if count := attempts[i].Load(); count != 1 && i != 0 && i != 5 && i != 6 && i != 39 {
			t.Fatalf("unnecessary retransmission %d (%d)", i, count)
		}
	}
}

func BenchmarkDatagrams(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
		join func(net.IP, string) (*Client, error)
	}{
		{"peer-4K", 4096, JoinPeer}, {"peer-1M", 1 << 20, JoinPeer}, {"native-1M", 1 << 20, Join},
	} {
		b.Run(tc.name, func(b *testing.B) {
			ip := net.IPv4(127, 0, 0, 1)
			s, offer, err := Open(ip, ip)
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			c, err := tc.join(ip, offer)
			if err != nil {
				b.Fatal(err)
			}
			defer c.Close()
			data := bytes.Repeat([]byte{22}, tc.size)
			go c.Run(&Receiver{Reserve: func(_ [16]byte, n int) ([]byte, func(), error) { return make([]byte, n), func() {}, nil }, Deliver: func(_ [16]byte, got []byte) {
				if !bytes.Equal(got, data) {
					b.Error("corrupt payload")
				}
			}})
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			for !s.Ready() {
				if ctx.Err() != nil {
					b.Fatal(ctx.Err())
				}
				runtime.Gosched()
			}
			parts := [][]byte{data}
			b.ReportAllocs()
			b.SetBytes(int64(tc.size))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := s.Send(ctx, [16]byte{7}, parts); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
