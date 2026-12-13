// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/launix-de/stqr-storage/client"
	nbd "github.com/launix-de/stqr-storage/qemu-plugin-nbd"
)

func run() (result error) {
	f := flag.NewFlagSet("stqr-nbd", flag.ContinueOnError)
	cfg := f.String("config", "stqr.yaml", "STQR YAML or private JSON credentials file")
	bucket := f.String("bucket", "", "name of the STQR bucket")
	bucketID := f.String("bucket-id", "", "32-digit hexadecimal bucket ID instead of -bucket")
	size := f.Uint64("size", 0, "new virtual disk size in bytes (positive multiple of 512)")
	socket := f.String("socket", "", "private Unix socket for serve or live resize")
	def := f.String("default-export", "", "disk to serve when an NBD client requests an empty name")
	ro := f.Bool("readonly", false, "serve disks read-only; create and resize are unavailable")
	vendor := f.String("manufacturer", "STQR", "manufacturer recorded when creating a disk")
	model := f.String("model", "Striped block device", "model recorded when creating a disk")
	serial := f.String("serial", "", "serial recorded when creating a disk (default: disk UUID)")
	limit := f.Int("max-connections", 64, "maximum simultaneous NBD connections when serving")
	connectTimeout := f.Duration("connect-timeout", 25*time.Second, "maximum time for the initial STQR connection")
	f.Usage = func() {
		fmt.Fprint(f.Output(), `stqr-nbd manages virtual disks stored in a STQR bucket. Each named disk is
an NBD export. The serve command makes them available on a local Unix socket
for QEMU or another NBD client.

Usage:
  stqr-nbd [-config FILE] (-bucket NAME | -bucket-id HEX32) -size BYTES create DEVICE
  stqr-nbd [-config FILE] (-bucket NAME | -bucket-id HEX32) list
  stqr-nbd [-config FILE] (-bucket NAME | -bucket-id HEX32) info DEVICE
  stqr-nbd [-config FILE] (-bucket NAME | -bucket-id HEX32) -size BYTES resize DEVICE
  stqr-nbd -socket PATH -size BYTES resize DEVICE
  stqr-nbd [-config FILE] (-bucket NAME | -bucket-id HEX32) -socket PATH serve

Commands:
  create DEVICE   Create a sparse disk; requires -size and write access.
  list            List the named disks in the bucket.
  info DEVICE     Show a disk's size and metadata.
  resize DEVICE   Grow a disk to -size bytes. With -socket, ask the running
                  exporter directly; no config file or bucket login is needed.
  serve           Serve all named disks on the private Unix socket.

Options (put them before the command):
`)
		f.PrintDefaults()
		fmt.Fprint(f.Output(), `
Examples:
  stqr-nbd -bucket vm-disks -size 10737418240 create rootfs
  stqr-nbd -bucket vm-disks list
  stqr-nbd -bucket vm-disks -socket /run/stqr-nbd.sock serve
  stqr-nbd -socket /run/stqr-nbd.sock -size 21474836480 resize rootfs

Create the bucket and grant access first. Disk sizes are bytes and must be
positive multiples of 512. Resize can grow a disk, but cannot shrink it;
reconnect NBD clients to see the new size. Create, list, info and resize
print JSON. See qemu-plugin-nbd/README.md for the full storage guide.
`)
	}
	if e := f.Parse(os.Args[1:]); e != nil {
		return e
	}
	args := f.Args()
	if len(args) < 1 {
		f.Usage()
		return fmt.Errorf("command required")
	}
	if args[0] == "resize" {
		if *ro || len(args) != 2 || *size == 0 {
			return fmt.Errorf("resize needs a device name, --size and writable connection")
		}
		if *socket != "" {
			m, err := nbd.ResizeExport(context.Background(), *socket, args[1], *size)
			if err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(m)
		}
	}
	if *connectTimeout <= 0 {
		return fmt.Errorf("--connect-timeout must be positive")
	}
	c, e := nbd.LoadConfig(*cfg)
	if e != nil {
		return e
	}
	ctx := context.Background()
	connectCtx, cancelConnect := context.WithTimeout(ctx, *connectTimeout)
	defer cancelConnect()
	var id client.ID
	if *bucketID != "" {
		var raw []byte
		raw, e = hex.DecodeString(*bucketID)
		if e == nil && len(raw) != len(id) {
			e = fmt.Errorf("bucket ID must have 32 hexadecimal digits")
		}
		copy(id[:], raw)
	}
	if e != nil {
		return e
	}
	var b *nbd.Bucket
	if *bucketID != "" {
		b, e = nbd.Open(connectCtx, c.URL, c.Username, c.Password, id, *ro)
	} else {
		b, e = nbd.OpenBucket(connectCtx, c.URL, c.Username, c.Password, *bucket, *ro)
	}
	if e != nil {
		return e
	}
	cancelConnect()
	defer func() { result = errors.Join(result, b.Close()) }()
	switch args[0] {
	case "resize":
		m, err := b.Lookup(ctx, args[1])
		if err != nil {
			return err
		}
		m, err = b.Resize(ctx, m, *size)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(m)
	case "create":
		if *ro || len(args) != 2 {
			return fmt.Errorf("create needs a device name and writable connection")
		}
		m, e := b.Create(ctx, nbd.Metadata{Name: args[1], Size: *size, Manufacturer: *vendor, Model: *model, Serial: *serial})
		if e != nil {
			return e
		}
		return json.NewEncoder(os.Stdout).Encode(m)
	case "list":
		m, e := b.List(ctx)
		if e != nil {
			return e
		}
		return json.NewEncoder(os.Stdout).Encode(m)
	case "info":
		if len(args) != 2 {
			return fmt.Errorf("device name required")
		}
		m, e := b.Lookup(ctx, args[1])
		if e != nil {
			return e
		}
		return json.NewEncoder(os.Stdout).Encode(m)
	case "serve":
		if *socket == "" {
			return fmt.Errorf("--socket required")
		}
		return nbd.Serve(ctx, *socket, b.Catalog, nbd.Options{DefaultExport: *def, ReadOnly: *ro, MaxConnections: *limit})
	}
	return fmt.Errorf("unknown command")
}
func main() {
	if e := run(); e != nil && !errors.Is(e, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "stqr-nbd:", e)
		os.Exit(1)
	}
}
