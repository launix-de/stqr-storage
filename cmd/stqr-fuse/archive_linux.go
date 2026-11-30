//go:build linux

// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/launix-de/stqr-storage/client"
	nbd "github.com/launix-de/stqr-storage/qemu-plugin-nbd"
)

func archiveMode(o options) string {
	if o.exportTar != "" {
		return "export-tar"
	}
	if o.importTar != "" {
		return "import-tar"
	}
	if o.exportRaw != "" {
		return "export-raw"
	}
	if o.importRaw != "" {
		return "import-raw"
	}
	return ""
}

type archiveDevice struct {
	catalog  *nbd.Catalog
	metadata nbd.Metadata
}

func (d archiveDevice) ReadAt(ctx context.Context, p []byte, off uint64) error {
	return d.catalog.ReadAt(ctx, d.metadata, p, off)
}
func (d archiveDevice) WriteAt(ctx context.Context, p []byte, off uint64) error {
	return d.catalog.WriteAt(ctx, d.metadata, p, off)
}

// Exports replace the explicitly selected output only after complete success.
// Stdout may contain a partial archive on error and is never closed by us.
func archiveOutput(name string, write func(io.Writer) error) (err error) {
	if name == "-" {
		return write(os.Stdout)
	}
	tmp, err := os.CreateTemp(filepath.Dir(name), ".stqr-export-*")
	if err != nil {
		return err
	}
	defer func() { tmp.Close(); os.Remove(tmp.Name()) }()
	if err = write(tmp); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), name)
}
func runArchive(ctx context.Context, o options, log io.Writer) error {
	format := "fs"
	if o.importRaw != "" || o.exportRaw != "" {
		format = "bd"
	}
	startup, cancel := context.WithTimeout(ctx, o.connectTimeout)
	defer cancel()
	selector := o.bucket
	if selector == "" {
		selector = o.readonlyBucket
	}
	uri, user, password := o.uri, o.username, o.password
	if o.bucket == "" {
		uri, user, password = o.readonlyURI, o.readonlyUsername, o.readonlyPassword
	}
	conn, err := client.DialBucket(startup, uri, user, password, selector, format)
	if err != nil {
		return fmt.Errorf("connect archive bucket: %w", err)
	}
	defer conn.Close()
	var source io.Reader
	var input *os.File
	inputName := o.importTar
	if o.importRaw != "" {
		inputName = o.importRaw
	}
	if inputName != "" {
		if inputName == "-" {
			source = os.Stdin
		} else {
			input, err = os.Open(inputName)
			if err != nil {
				return err
			}
			defer input.Close()
			source = input
		}
	}
	if format == "bd" {
		if err = conn.BeginObjectLease(startup, o.exportRaw != ""); err != nil {
			return err
		}
		catalog := nbd.NewCatalog(conn)
		if err = catalog.CheckFormat(startup); err != nil {
			return err
		}
		metadata, e := catalog.Lookup(startup, o.device)
		size := o.rawSize
		if input != nil {
			stat, se := input.Stat()
			if se != nil {
				return se
			}
			if stat.Mode().IsRegular() {
				if stat.Size() < 0 {
					return client.ErrRange
				}
				if size != 0 && size != uint64(stat.Size()) {
					return errors.New("raw-size differs from input file length")
				}
				size = uint64(stat.Size())
			}
		}
		if errors.Is(e, client.ErrNotFound) && o.importRaw != "" {
			if size == 0 {
				return errors.New("new raw device requires a nonzero --raw-size or regular input file")
			}
			metadata, e = catalog.Create(startup, nbd.Metadata{Name: o.device, Size: size})
		}
		if e != nil {
			return e
		}
		if o.importRaw != "" && size == 0 {
			return errors.New("raw import from stdin/device requires --raw-size")
		}
		if o.importRaw != "" && size != metadata.Size {
			return errors.New("raw input size must equal the existing device size")
		}
		cancel() // Only connecting/opening uses the startup deadline.
		device := archiveDevice{catalog, metadata}
		if o.exportRaw != "" {
			return archiveOutput(o.exportRaw, func(w io.Writer) error { return client.ExportBlockDeviceRaw(ctx, device, metadata.Size, w) })
		}
		if err = client.ImportBlockDeviceRaw(ctx, device, metadata.Size, source); err != nil {
			return err
		}
	} else {
		var view client.FilesystemView
		var plain *client.Filesystem
		if o.bucket != "" && o.readonlyBucket != "" {
			lower, e := client.DialBucket(startup, o.readonlyURI, o.readonlyUsername, o.readonlyPassword, o.readonlyBucket, "fs")
			if e != nil {
				return e
			}
			defer lower.Close()
			if lower.BucketID() == conn.BucketID() {
				return errors.New("upper and readonly buckets must be different")
			}
			view, err = client.OpenOverlayFilesystem(startup, lower, conn, client.OverlayOptions{ReadOnly: true, LowerBucketID: lower.BucketID(), Whitelist: o.whitelist})
		} else {
			plain, err = client.OpenFilesystem(startup, conn, client.FSOptions{ReadOnly: o.exportTar != ""})
			view = plain
		}
		if err != nil {
			return err
		}
		cancel()
		if o.exportTar != "" {
			return archiveOutput(o.exportTar, func(w io.Writer) error { return client.ExportFilesystemTar(ctx, view, w) })
		}
		result, e := client.ExtractFilesystemTar(ctx, plain, source, client.FSArchiveImportOptions{Incremental: o.incremental})
		if e != nil {
			return e
		}
		fmt.Fprintf(log, "stqr-fuse: extracted %d entries; skipped %d; wrote %d payload bytes\n", result.Written, result.Skipped, result.Bytes)
	}
	if o.archiveSync {
		return conn.Sync(ctx)
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	fmt.Fprintln(log, "stqr-fuse: import completed (request --sync for confirmed persistence)")
	return nil
}
