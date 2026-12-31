// SPDX-License-Identifier: GPL-3.0-only
package udpwire

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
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

	"golang.org/x/crypto/poly1305"
)

const Version = "stqr3.3"
const (
	tag        = 16
	prefix     = tag + 32
	reportBase = tag + 32
	reportSize = reportBase + Slots/8
	maxPayload = 48 << 10
)

var ErrClosed = errors.New("udp: session closed")
var order = binary.BigEndian

// Both sides serialize MAC operations on their session event loop.
type key struct {
	secret  [32]byte
	mac     hash.Hash
	block   cipher.Block
	oneTime [32]byte
	sum     [32]byte
}

// Each offer carries a fresh directional secret over DTLS. Data uses
// Poly1305-AES with the packet number and message serial as nonce.
// Retransmission reuses the original immutable packet. Control messages
// have no such sequence space and use an independent HMAC key.
func (k *key) sign(p []byte, parts ...[]byte) {
	if len(parts) > 0 {
		if k.block == nil {
			material := k.derive(" data")
			k.block, _ = aes.NewCipher(material[:16])
			copy(k.oneTime[:16], material[16:])
		}
		k.block.Encrypt(k.oneTime[16:], p[tag:tag+16])
		mac := poly1305.New(&k.oneTime)
		mac.Write(p[tag:])
		for _, part := range parts {
			mac.Write(part)
		}
		mac.Sum(p[:0])
		return
	}
	if k.mac == nil {
		k.mac = hmac.New(sha256.New, k.derive(" control"))
	}
	k.mac.Reset()
	k.mac.Write(p[tag:])
	copy(p, k.mac.Sum(k.sum[:0])[:tag])
}
func (k *key) derive(label string) []byte {
	material, err := hkdf.Key(sha256.New, k.secret[:], nil, Version+label, 32)
	if err != nil {
		panic(err)
	}
	return material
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

// Listen for frames only from the authenticated DTLS peer. Prove return routability by
// answering a fresh challenge from the offered UDP endpoint.
type Client struct {
	*net.UDPConn
	k       key
	payload int
}

func Join(peer net.IP, offer string) (*Client, error) {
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
	payload := routePayload(c)
	hello = order.AppendUint16(hello, uint16(payload))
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
	var reply [reportSize]byte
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
			if err = r.commit(f, m); err != nil {
				return err
			}
			since++
			if since < 8 && m.left != 0 {
				continue
			}
		default:
			continue
		}
		counter++
		since = 0
		if _, err = c.Write(r.report(&reply, &c.k, counter, round)); err != nil {
			return err
		}
	}
}

// A cumulative ACK only needs the cursor. Append the sparse bitmap
// when some packets below the announced high-water mark are missing.
func (w *Window) report(buf *[reportSize]byte, k *key, counter, round uint64) []byte {
	order.PutUint64(buf[tag:], counter)
	order.PutUint64(buf[24:], w.next)
	order.PutUint64(buf[32:], w.high)
	p := buf[:reportBase]
	if w.next != w.high {
		p = buf[:]
		for i, word := range w.seen {
			order.PutUint64(p[40+i*8:], word)
		}
	}
	order.PutUint64(p[len(p)-8:], round)
	k.sign(p)
	return p
}
