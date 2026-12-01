// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package main

import (
	"context"
	"fmt"
	"io"
	"os"

	"github.com/launix-de/stqr-storage/client"
)

func runFSLog(ctx, startup context.Context, opt options, out io.Writer) error {
	uri, username, password, bucket := opt.uri, opt.username, opt.password, opt.bucket
	readonly := bucket == ""
	if readonly {
		uri, username, password, bucket = opt.readonlyURI, opt.readonlyUsername, opt.readonlyPassword, opt.readonlyBucket
	}
	conn, err := client.DialBucket(startup, uri, username, password, bucket, client.FSLogFormat)
	if err != nil {
		return fmt.Errorf("connect fs-log: %w", err)
	}
	defer conn.Close()
	filesystem, err := client.OpenFSLog(startup, conn, client.FSLogOptions{ReadOnly: readonly, UID: uint32(os.Getuid()), GID: uint32(os.Getgid())})
	if err != nil {
		return fmt.Errorf("open fs-log: %w", err)
	}
	mounted, err := client.MountFSLog(filesystem, opt.mountpoint, client.FSMountOptions{ReadOnly: readonly, Debug: opt.debug, AllowOther: opt.allowOther})
	if err != nil {
		return fmt.Errorf("mount fs-log: %w", err)
	}
	fmt.Fprintln(out, "stqr-fuse: mounted", opt.mountpoint)
	done := make(chan struct{})
	go func() { mounted.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		if err = mounted.Unmount(); err != nil {
			fmt.Fprintln(out, "stqr-fuse: unmount:", err, "(still serving; unmount externally)")
		}
		<-done
		return nil
	}
}
