// SPDX-License-Identifier: GPL-3.0-only
package nbd

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

const nbdOptionMagic uint64 = 0x49484156454f5054
const nbdReplyMagic uint64 = 0x3e889045565a9

func send(w io.Writer, values ...any) error {
	for _, v := range values {
		if err := binary.Write(w, binary.BigEndian, v); err != nil {
			return err
		}
	}
	return nil
}
func optionReply(c net.Conn, opt, kind uint32, body []byte) error {
	if err := send(c, nbdReplyMagic, opt, kind, uint32(len(body))); err != nil {
		return err
	}
	if len(body) == 0 {
		return nil
	}
	_, err := c.Write(body)
	return err
}
func nbdNegotiate(ctx context.Context, c net.Conn, catalog *Catalog, opt Options) (Metadata, error) {
	flags := uint16(1 | 4 | 8)
	if opt.ReadOnly {
		flags |= 2
	} else {
		flags |= 32 // NBD_FLAG_SEND_TRIM
	}
	if err := send(c, uint64(0x4e42444d41474943), nbdOptionMagic, uint16(3)); err != nil {
		return Metadata{}, err
	}
	var cf uint32
	if err := binary.Read(c, binary.BigEndian, &cf); err != nil {
		return Metadata{}, err
	}
	if cf&1 == 0 || cf&^uint32(3) != 0 {
		return Metadata{}, errors.New("unsupported client flags")
	}
	lookup := func(name string) (Metadata, error) {
		if name == "" {
			name = opt.DefaultExport
		}
		if name == "" {
			return Metadata{}, client.ErrNotFound
		}
		return catalog.Lookup(ctx, name)
	}
	for {
		var magic uint64
		var opcode, n uint32
		if err := binary.Read(c, binary.BigEndian, &magic); err != nil {
			return Metadata{}, err
		}
		if err := binary.Read(c, binary.BigEndian, &opcode); err != nil {
			return Metadata{}, err
		}
		if err := binary.Read(c, binary.BigEndian, &n); err != nil {
			return Metadata{}, err
		}
		if magic != nbdOptionMagic || n > 65536 {
			return Metadata{}, errors.New("invalid NBD option")
		}
		body := make([]byte, n)
		if _, err := io.ReadFull(c, body); err != nil {
			return Metadata{}, err
		}
		switch opcode {
		case 1:
			m, err := lookup(string(body))
			if err != nil {
				return m, err
			}
			err = send(c, m.Size, flags)
			if err == nil && cf&2 == 0 {
				_, err = c.Write(make([]byte, 124))
			}
			return m, err
		case 2:
			optionReply(c, opcode, 1, nil)
			return Metadata{}, io.EOF
		case 3:
			if len(body) != 0 {
				return Metadata{}, client.ErrProtocol
			}
			devices, err := catalog.List(ctx)
			if err != nil {
				return Metadata{}, err
			}
			for _, m := range devices {
				entry := binary.BigEndian.AppendUint32(nil, uint32(len(m.Name)))
				entry = append(entry, []byte(m.Name)...)
				entry = append(entry, []byte(" "+m.Manufacturer+" "+m.Model)...)
				if err = optionReply(c, opcode, 2, entry); err != nil {
					return Metadata{}, err
				}
			}
			if err = optionReply(c, opcode, 1, nil); err != nil {
				return Metadata{}, err
			}
		case 6, 7:
			if len(body) < 6 {
				return Metadata{}, client.ErrProtocol
			}
			nameLen := binary.BigEndian.Uint32(body)
			if nameLen > uint32(len(body)-6) {
				return Metadata{}, client.ErrProtocol
			}
			at := 4 + int(nameLen)
			count := int(binary.BigEndian.Uint16(body[at:]))
			if len(body) != at+2+2*count {
				return Metadata{}, client.ErrProtocol
			}
			m, err := lookup(string(body[4:at]))
			if err != nil {
				if !errors.Is(err, client.ErrNotFound) {
					return m, err
				}
				if err = optionReply(c, opcode, 0x80000006, nil); err != nil {
					return m, err
				}
				continue
			}
			export := binary.BigEndian.AppendUint16(nil, 0)
			export = binary.BigEndian.AppendUint64(export, m.Size)
			export = binary.BigEndian.AppendUint16(export, flags)
			if err = optionReply(c, opcode, 3, export); err != nil {
				return m, err
			}
			for _, item := range []struct {
				kind uint16
				text string
			}{{1, m.Name}, {2, m.Manufacturer + " " + m.Model + " " + m.Serial}} {
				data := binary.BigEndian.AppendUint16(nil, item.kind)
				data = append(data, []byte(item.text)...)
				if err = optionReply(c, opcode, 3, data); err != nil {
					return m, err
				}
			}
			blocks := binary.BigEndian.AppendUint16(nil, 3)
			for _, v := range []uint32{512, 4096, 1 << 20} {
				blocks = binary.BigEndian.AppendUint32(blocks, v)
			}
			if err = optionReply(c, opcode, 3, blocks); err != nil {
				return m, err
			}
			if err = optionReply(c, opcode, 1, nil); err != nil {
				return m, err
			}
			if opcode == 7 {
				return m, nil
			}
		default:
			if err := optionReply(c, opcode, 0x80000001, nil); err != nil {
				return Metadata{}, err
			}
		}
	}
}
func nbdSession(ctx context.Context, c net.Conn, catalog *Catalog, opt Options) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopPeerWatch := watchPeerClose(ctx, c, cancel)
	defer stopPeerWatch()
	stopped := make(chan struct{})
	defer close(stopped)
	go func() {
		select {
		case <-ctx.Done():
			c.Close()
		case <-stopped:
		}
	}()

	catalog.maintenance.RLock()
	defer catalog.maintenance.RUnlock()
	disk, err := nbdNegotiate(ctx, c, catalog, opt)
	if err != nil {
		return err
	}
	var workers sync.WaitGroup
	// Close transport before joining: workers may be writing replies to a client
	// which disconnected or stopped reading.
	defer func() { cancel(); c.Close(); workers.Wait() }()
	var replies sync.Mutex
	budget := newRequestBudget(opt)
	readonly := opt.ReadOnly
	// Only the socket reader owns this bounded list. A request leaves it
	// once its data is visible, before Sync and before sending the reply.
	type request struct {
		begin, end uint64
		write      bool
		done       chan struct{}
	}
	var pending []request
	c.SetDeadline(time.Time{})
	for {
		var req [28]byte
		if _, err := io.ReadFull(c, req[:]); err != nil {
			return err
		}
		if binary.BigEndian.Uint32(req[:]) != 0x25609513 {
			return errors.New("bad NBD request magic")
		}
		flags := binary.BigEndian.Uint16(req[4:])
		cmd := binary.BigEndian.Uint16(req[6:])
		handle := binary.BigEndian.Uint64(req[8:])
		off := binary.BigEndian.Uint64(req[16:])
		length := binary.BigEndian.Uint32(req[24:])
		if (cmd == 0 || cmd == 1) && length > 32<<20 {
			return errors.New("NBD request exceeds negotiated maximum")
		}
		if cmd == 2 {
			return nil
		}
		charge := uint64(0)
		if cmd == 0 || cmd == 1 {
			charge = uint64(length)
		}
		if err := budget.acquire(ctx, charge); err != nil {
			return err
		}
		var payload []byte
		if cmd == 0 || cmd == 1 {
			payload = make([]byte, length)
		}
		if cmd == 1 {
			if _, err := io.ReadFull(c, payload); err != nil {
				budget.release(charge)
				return err
			}
		}
		write := cmd == 1 || cmd == 4
		fence := cmd == 3 || write && flags&1 != 0
		end := off + uint64(length)
		var before []chan struct{}
		active := pending[:0]
		for _, prev := range pending {
			select {
			case <-prev.done:
				continue
			default:
			}
			active = append(active, prev)
			overlap := off < prev.end && prev.begin < end
			if fence && prev.write || overlap && (write || prev.write) {
				before = append(before, prev.done)
			}
		}
		pending = active
		var done chan struct{}
		if write || cmd == 0 {
			done = make(chan struct{})
			pending = append(pending, request{off, end, write, done})
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			defer budget.release(charge)
			code := uint32(0)
			var err error
			if flags&^uint16(1) != 0 {
				code = 22
			}
			if cmd == 0 || cmd == 1 || cmd == 4 {
				if off > disk.Size || uint64(length) > disk.Size-off || off%512 != 0 || length%512 != 0 {
					code = 22
				}
				if cmd == 4 && length == 0 {
					code = 22
				}
			}
			for _, prior := range before {
				select {
				case <-prior:
				case <-ctx.Done():
					return
				}
			}
			if code == 0 {
				switch {
				case write && readonly:
					code = 30
				case cmd == 0:
					err = catalog.ReadAt(ctx, disk, payload, off)
				case cmd == 1:
					err = catalog.WriteAt(ctx, disk, payload, off)
				case cmd == 3:
					if off != 0 || length != 0 {
						code = 22
					}
				case cmd == 4:
					err = catalog.Trim(ctx, disk, off, uint64(length))
				default:
					code = 22
				}
			}
			if done != nil {
				close(done)
			}
			if ctx.Err() != nil {
				return
			}
			// Even a failed multi-stripe FUA may have accepted a prefix.
			if code == 0 && fence {
				err = errors.Join(err, catalog.Sync(ctx))
			}
			if err != nil {
				code = 5
				if errors.Is(err, client.ErrFull) {
					code = 28
				}
			}
			replies.Lock()
			defer replies.Unlock()
			if err := send(c, uint32(0x67446698), code, handle); err != nil {
				cancel()
				return
			}
			if code == 0 && cmd == 0 {
				if _, err := c.Write(payload); err != nil {
					cancel()
					return
				}
			}
		}()
	}
}

// Options controls the Unix NBD endpoint. An empty export name is accepted only
// when DefaultExport is configured; named exports always select their own device.
type Options struct {
	DefaultExport  string
	ReadOnly       bool
	MaxConnections int
	// MaxInFlightRequests defaults to 16.
	MaxInFlightRequests int
	// MaxInFlightBytes bounds owned read/write buffers, including pending replies.
	// Values below the maximum request size (32 MiB) use 32 MiB.
	MaxInFlightBytes uint64
}

func Serve(ctx context.Context, path string, catalog *Catalog, opt Options) error {
	if opt.MaxConnections <= 0 {
		opt.MaxConnections = 64
	}
	l, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	defer l.Close()
	defer os.Remove(path)
	if err = os.Chmod(path, 0600); err != nil {
		return err
	}
	closeControl, err := serveResizeControl(path+".control", catalog, opt.ReadOnly)
	if err != nil {
		return err
	}
	defer closeControl()
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	go func() { <-ctx.Done(); l.Close() }()
	var workers sync.WaitGroup
	slots := make(chan struct{}, opt.MaxConnections)
	for {
		c, err := l.Accept()
		if err != nil {
			canceled := ctx.Err() != nil
			stop()
			workers.Wait()
			if canceled {
				return nil
			}
			return err
		}
		select {
		case slots <- struct{}{}:
		default:
			c.Close()
			continue
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			defer func() { <-slots }()
			defer c.Close()
			done := make(chan struct{})
			defer close(done)
			go func() {
				select {
				case <-ctx.Done():
					c.Close()
				case <-done:
				}
			}()
			c.SetDeadline(time.Now().Add(30 * time.Second))
			if err := nbdSession(ctx, c, catalog, opt); err != nil && !errors.Is(err, io.EOF) && ctx.Err() == nil {
				fmt.Fprintln(os.Stderr, "NBD session:", err)
			}
		}()
	}
}
