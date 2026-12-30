// SPDX-License-Identifier: GPL-3.0-only
package udpwire

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash"
	"net"
	"runtime"
	"strconv"
	"strings"
)

const Header = "Stqr-Udp-Get"
const Version = "zc1"
const (
	tag        = 16
	prefix     = tag + 32
	reportSize = tag + 32 + Slots/8
	maxPayload = 48 << 10
	MaxReply   = 16 << 20
)

var ErrClosed = errors.New("udp: session closed")
var order = binary.BigEndian
var dataDomain = []byte{1}

// Both sides serialize MAC operations on their session event loop.
type key struct {
	secret [32]byte
	mac    hash.Hash
	sum    [32]byte
}

// Each offer belongs to one authenticated plain WS session. The secret never
// travels over UDP. Different control lengths and a data domain byte separate
// the authenticated packet types.
func (k *key) sign(p []byte, parts ...[]byte) {
	if k.mac == nil {
		k.mac = hmac.New(sha256.New, k.secret[:])
	}
	mac := k.mac
	mac.Reset()
	if len(parts) > 0 {
		mac.Write(dataDomain)
	}
	mac.Write(p[tag:])
	for _, part := range parts {
		mac.Write(part)
	}
	copy(p, mac.Sum(k.sum[:0])[:tag])
}
func (k *key) valid(p []byte, parts ...[]byte) bool {
	if len(p) < tag {
		return false
	}
	var got [tag]byte
	copy(got[:], p)
	k.sign(p, parts...)
	return hmac.Equal(p[:tag], got[:])
}
func (k *key) offer(port int) string {
	rand.Read(k.secret[:])
	return Version + ":" + strconv.Itoa(port) + ":" + hex.EncodeToString(k.secret[:])
}
func socket(ip net.IP) (*net.UDPConn, error) {
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: ip})
	if err == nil {
		c.SetReadBuffer(4 << 20)
		c.SetWriteBuffer(4 << 20)
	}
	return c, err
}

// Listen for replies only from the TCP peer. Prove return routability by
// answering a fresh challenge from the offered UDP endpoint.
type Client struct {
	*net.UDPConn
	k       key
	payload int
}

func Join(peer net.IP, offer string) (*Client, error) {
	return join(peer, offer, false)
}
func JoinPeer(peer net.IP, offer string) (*Client, error) { return join(peer, offer, true) }
func join(peer net.IP, offer string, mtu bool) (*Client, error) {
	if runtime.GOOS != "linux" {
		return nil, ErrClosed
	}
	a := strings.Split(offer, ":")
	if len(a) != 3 || a[0] != Version || peer.To4() == nil {
		return nil, ErrWindow
	}
	port, err := strconv.Atoi(a[1])
	if err != nil || port < 1 || port > 65535 {
		return nil, ErrWindow
	}
	raw, err := hex.DecodeString(a[2])
	if err != nil || len(raw) != 32 {
		return nil, ErrWindow
	}
	k := key{secret: [32]byte(raw)}
	c, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: peer, Port: port})
	if err != nil {
		return nil, err
	}
	c.SetReadBuffer(4 << 20)
	hello := make([]byte, tag+1)
	payload := Payload
	if mtu {
		payload = routePayload(c)
		hello = order.AppendUint16(hello, uint16(payload))
	}
	k.sign(hello)
	if _, err = c.Write(hello); err != nil {
		c.Close()
		return nil, err
	}
	return &Client{c, k, payload}, nil
}

type packetReader struct {
	client         *Client
	receiver       *Receiver
	header, actual [prefix]byte
	n              int
	f              Fragment
	m              *partial
	err            error
}

func (c *Client) Run(r *Receiver) error {
	defer r.Close()
	raw, err := c.SyscallConn()
	if err != nil {
		return err
	}
	in := packetReader{client: c, receiver: r}
	read := in.read
	var counter, round uint64
	var since int
	for {
		if err = raw.Read(read); err != nil {
			return err
		}
		if in.err != nil {
			return in.err
		}
		n, f, m := in.n, in.f, in.m
		p := in.header[:min(n, prefix)]
		if n == 0 || (m == nil && !c.k.valid(p)) {
			continue
		}
		switch {
		case n == tag+17 && p[tag] == 1:
			p[tag] = 2
			c.k.sign(p)
			if _, err = c.Write(p); err != nil {
				return err
			}
			continue
		case n == tag+16:
			marker := order.Uint64(p[24:])
			if marker <= round {
				continue
			}
			round = marker
			if err = r.Announce(order.Uint64(p[tag:])); err != nil {
				return err
			}
		case m != nil:
			if err = r.commit(f, m, uint32(c.payload)); err != nil {
				return err
			}
			since++
			if since < 8 && f.Offset+uint32(n-prefix) < f.Total {
				continue
			}
		default:
			continue
		}
		counter++
		since = 0
		var reply [reportSize]byte
		order.PutUint64(reply[tag:], counter)
		order.PutUint64(reply[24:], r.next)
		order.PutUint64(reply[32:], r.high)
		for i, word := range r.seen {
			order.PutUint64(reply[40+i*8:], word)
		}
		order.PutUint64(reply[reportSize-8:], round)
		c.k.sign(reply[:])
		if _, err = c.Write(reply[:]); err != nil {
			return err
		}
	}
}
