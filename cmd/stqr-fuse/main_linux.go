// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

// stqr-fuse mounts one remote STQR bucket. It runs in the foreground.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

type options struct {
	format                                             string
	uri, username, password, mountpoint                string
	bucket                                             string
	readonlyBucket                                     string
	fsckUppers                                         []string
	readonlyURI, readonlyUsername, readonlyPassword    string
	whitelist                                          []string
	allowOther                                         bool
	debug                                              bool
	fsck                                               bool
	exportTar, importTar, exportRaw, importRaw, device string
	rawSize                                            uint64
	incremental, archiveSync                           bool
	passwordStdin                                      bool
	passwordFile                                       string
	connectTimeout                                     time.Duration
	metadataCacheBytes                                 uint64
}

func parseOptions(args []string, out io.Writer) (options, error) {
	var opt options
	var bucket, readonlyBucket, whitelist string
	flags := flag.NewFlagSet("stqr-fuse", flag.ContinueOnError)
	flags.SetOutput(out)
	flags.StringVar(&opt.format, "format", "fs", "client filesystem format: fs or fs-log (flat object files)")
	flags.StringVar(&opt.uri, "uri", "", "STQR node URI (http://host:7419 or ws://host:7419/api/ws)")
	flags.StringVar(&opt.username, "username", "", "STQR username")
	flags.StringVar(&opt.password, "password", "", "STQR password")
	flags.StringVar(&opt.passwordFile, "password-file", "", "read the password from FILE (one line; avoids command-line secrets)")
	flags.BoolVar(&opt.passwordStdin, "password-stdin", false, "read the STQR password from one line on standard input")
	flags.StringVar(&bucket, "bucket", "", "bucket name or ID (32 hexadecimal characters)")
	flags.StringVar(&readonlyBucket, "readonly-bucket", "", "readonly bucket name or ID; with --bucket, use it as the native overlay lower")
	flags.StringVar(&opt.readonlyURI, "readonly-uri", "", "readonly node URI (defaults to --uri)")
	flags.StringVar(&opt.readonlyUsername, "readonly-username", "", "readonly username (defaults to --username)")
	flags.StringVar(&opt.readonlyPassword, "readonly-password", "", "readonly password (defaults to --password)")
	flags.StringVar(&whitelist, "whitelist", "", "overlay writable paths, e.g. conf.json,fop-files/; persisted in the upper")
	flags.BoolVar(&opt.allowOther, "allow-other", false, "allow other local UIDs (e.g. PHP workers); normal file permissions still apply")
	flags.StringVar(&opt.exportTar, "export-tar", "", "export the native filesystem to a tar FILE, or - for stdout")
	flags.StringVar(&opt.importTar, "import-tar", "", "extract tar FILE (or - for stdin) into the native filesystem; absent paths are retained")
	flags.BoolVar(&opt.incremental, "incremental", true, "tar extraction: skip unchanged files and preserve newer destinations")
	flags.StringVar(&opt.exportRaw, "export-raw", "", "export --device NAME to raw FILE, or - for stdout")
	flags.StringVar(&opt.importRaw, "import-raw", "", "import raw FILE (or - for stdin) into --device NAME")
	flags.StringVar(&opt.device, "device", "", "named native block device for raw transfer")
	flags.Uint64Var(&opt.rawSize, "raw-size", 0, "raw import size in bytes (required for stdin; otherwise inferred from a regular input file)")
	flags.BoolVar(&opt.archiveSync, "sync", false, "explicitly request remote persistence once after successful archive import")
	flags.BoolVar(&opt.debug, "debug", false, "enable FUSE protocol logging")
	flags.BoolVar(&opt.fsck, "fsck", false, "validate the filesystem, delete unreachable bucket objects, then exit; all mounts must be closed")
	flags.Func("fsck-upper", "overlay upper bucket referencing this lower; repeat for every upper", func(value string) error {
		opt.fsckUppers = append(opt.fsckUppers, value)
		return nil
	})
	flags.Uint64Var(&opt.metadataCacheBytes, "metadata-cache-bytes", 32<<20, "subscription-backed metadata cache budget per bucket in bytes; 0 disables caching")
	flags.DurationVar(&opt.connectTimeout, "connect-timeout", 30*time.Second, "connection and filesystem initialization timeout")
	flags.Usage = func() {
		fmt.Fprint(out, `stqr-fuse mounts a STQR filesystem bucket on Linux. It can also check a
filesystem or import/export tar and raw disk images without mounting.

Usage:
  stqr-fuse --uri URI --username USER --password-file FILE --bucket BUCKET MOUNTPOINT
  stqr-fuse --uri URI --username USER --password-file FILE --readonly-bucket BUCKET MOUNTPOINT
  stqr-fuse --uri URI --username USER --password-file FILE --readonly-bucket LOWER --bucket UPPER MOUNTPOINT
  stqr-fuse --uri URI --username USER --password-file FILE --bucket BUCKET --fsck
  stqr-fuse --uri URI --username USER --password-file FILE --bucket BUCKET --export-tar FILE

Use --password, --password-stdin or --password-file for the credential. The
password file contains one line; this tool does not read stqr.yaml or another
config file. URI is the STQR server address, for example http://localhost:7419.

Mount modes:
  --bucket alone           Read/write filesystem; initializes a missing root.
  --readonly-bucket alone  Read-only filesystem.
  Both                     Read-only lower plus writable overlay upper.
  --format=fs-log          Flat object files in one bucket; no overlay/archive.

Options:
`)
		var defaults bytes.Buffer
		flags.SetOutput(&defaults)
		flags.PrintDefaults()
		flags.SetOutput(out)
		fmt.Fprint(out, strings.ReplaceAll(defaults.String(), "  -", "  --"))
		fmt.Fprint(out, `
Examples:
  stqr-fuse --uri http://localhost:7419 --username alice --password-file /run/stqr.pass --bucket alice-files /mnt/alice
  stqr-fuse --uri http://localhost:7419 --username alice --password-file /run/stqr.pass --readonly-bucket template --bucket alice-upper /mnt/alice
  stqr-fuse --uri http://localhost:7419 --username alice --password-file /run/stqr.pass --bucket alice-files --export-tar backup.tar

Requires Linux FUSE (/dev/fuse), an existing mountpoint directory for mounts,
a reachable STQR node, and appropriate bucket grants. Build with make fuse.
Archive actions and --fsck do not need a mountpoint. Raw transfer additionally
needs --device NAME. See cmd/stqr-fuse/README.md for archive and sync behavior.
`)
	}
	if err := flags.Parse(args); err != nil {
		return opt, err
	}
	if opt.format != "fs" && opt.format != client.FSLogFormat {
		return opt, errors.New("format must be fs or fs-log")
	}
	if opt.format == client.FSLogFormat && (bucket != "" && readonlyBucket != "" || whitelist != "" || opt.fsck || archiveMode(opt) != "") {
		return opt, errors.New("fs-log requires one bucket and a mountpoint; overlays, fsck and archive operations use fs")
	}
	if (archiveMode(opt) == "" && !opt.fsck && flags.NArg() != 1 || archiveMode(opt) == "" && opt.fsck && flags.NArg() > 1 || archiveMode(opt) != "" && flags.NArg() != 0) || opt.uri == "" || opt.username == "" || opt.password == "" && !opt.passwordStdin && opt.passwordFile == "" {
		return opt, errors.New("URI, username, password and bucket name or ID are required; supply one mountpoint unless using --fsck (see --help)")
	}
	sources := 0
	if opt.password != "" {
		sources++
	}
	if opt.passwordStdin {
		sources++
	}
	if opt.passwordFile != "" {
		sources++
	}
	if sources > 1 {
		return opt, errors.New("use exactly one of --password, --password-stdin or --password-file")
	}
	actions := 0
	for _, value := range []string{opt.exportTar, opt.importTar, opt.exportRaw, opt.importRaw} {
		if value != "" {
			actions++
		}
	}
	if actions > 1 || actions > 0 && opt.fsck {
		return opt, errors.New("choose one archive action or --fsck")
	}
	if opt.archiveSync && opt.importTar == "" && opt.importRaw == "" {
		return opt, errors.New("--sync requires an import action")
	}
	if opt.rawSize != 0 && opt.importRaw == "" {
		return opt, errors.New("--raw-size requires --import-raw")
	}
	if (opt.device != "" || opt.rawSize != 0) && opt.importRaw == "" && opt.exportRaw == "" {
		return opt, errors.New("--device and --raw-size require raw transfer")
	}
	if (opt.importRaw != "" || opt.exportRaw != "") && (opt.device == "" || bucket == "" || readonlyBucket != "") {
		return opt, errors.New("raw transfer requires --bucket and --device without an overlay")
	}
	if opt.importTar != "" && (bucket == "" || readonlyBucket != "") {
		return opt, errors.New("tar extraction requires one writable --bucket")
	}
	if opt.passwordStdin && (opt.importTar == "-" || opt.importRaw == "-") {
		return opt, errors.New("stdin cannot contain both the password and archive; use --password-file")
	}
	validateSelector := func(raw string) error {
		if raw == "" {
			return nil
		}
		if len(raw) > 260 || strings.ContainsAny(raw, "\r\n\x00") {
			return errors.New("invalid bucket name or ID")
		}
		b, err := hex.DecodeString(raw)
		if err == nil && len(b) == 16 && bytes.Equal(b, make([]byte, 16)) {
			return errors.New("bucket IDs must be nonzero")
		}
		return nil
	}
	var err error
	if err = validateSelector(bucket); err != nil {
		return opt, err
	}
	if err = validateSelector(readonlyBucket); err != nil {
		return opt, err
	}
	opt.bucket, opt.readonlyBucket = bucket, readonlyBucket
	if bucket == "" && readonlyBucket == "" {
		return opt, errors.New("--bucket or --readonly-bucket is required")
	}
	if bucket == "" && opt.fsck {
		return opt, errors.New("--fsck requires a writable --bucket")
	}
	if len(opt.fsckUppers) > 0 && (!opt.fsck || readonlyBucket != "") {
		return opt, errors.New("--fsck-upper requires --fsck on a lower --bucket without --readonly-bucket")
	}
	for _, upper := range opt.fsckUppers {
		if upper == "" || upper == bucket {
			return opt, errors.New("--fsck-upper must name a different bucket")
		}
		if err := validateSelector(upper); err != nil {
			return opt, err
		}
	}
	whitelistSet := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "whitelist" {
			whitelistSet = true
		}
	})
	if whitelistSet {
		if bucket == "" || readonlyBucket == "" {
			return opt, errors.New("--whitelist requires both buckets")
		}
		opt.whitelist, err = client.ParseFilesystemWhitelist(whitelist)
		if err != nil {
			return opt, err
		}
	}
	if readonlyBucket == "" && (opt.readonlyURI != "" || opt.readonlyUsername != "" || opt.readonlyPassword != "") {
		return opt, errors.New("readonly connection overrides require --readonly-bucket")
	}
	if opt.readonlyURI == "" {
		opt.readonlyURI = opt.uri
	}
	if opt.readonlyUsername == "" {
		opt.readonlyUsername = opt.username
	}
	if opt.readonlyPassword == "" {
		opt.readonlyPassword = opt.password
	}
	if opt.connectTimeout <= 0 {
		return opt, errors.New("connect-timeout must be positive")
	}
	opt.mountpoint = flags.Arg(0)
	return opt, nil
}

func run(ctx context.Context, opt options, out io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if archiveMode(opt) != "" {
		return runArchive(ctx, opt, out)
	}
	if !opt.fsck {
		stat, err := os.Stat(opt.mountpoint)
		if err != nil {
			return fmt.Errorf("mountpoint: %w", err)
		}
		if !stat.IsDir() {
			return errors.New("mountpoint must be a directory")
		}
	}
	startup, cancel := context.WithTimeout(ctx, opt.connectTimeout)
	defer cancel()
	if opt.format == client.FSLogFormat {
		return runFSLog(ctx, startup, opt, out)
	}
	var conn, lower *client.Client
	var err error
	var lowerID client.BucketID
	if opt.bucket != "" {
		conn, err = client.DialBucket(startup, opt.uri, opt.username, opt.password, opt.bucket, "fs")
		if err != nil {
			return fmt.Errorf("connect upper: %w", err)
		}
		defer conn.Close()
	}
	if opt.readonlyBucket != "" {
		lower, err = client.DialBucket(startup, opt.readonlyURI, opt.readonlyUsername, opt.readonlyPassword, opt.readonlyBucket, "fs")
		if err != nil {
			return fmt.Errorf("connect readonly: %w", err)
		}
		defer lower.Close()
		lowerID = lower.BucketID()
		if conn != nil && conn.BucketID() == lowerID {
			return errors.New("upper and readonly buckets must be different")
		}
	}
	if opt.fsck {
		cancel() // Startup timeout must not limit a full bucket traversal.
		var result client.FSCheckResult
		var uppers []*client.Client
		for _, bucket := range opt.fsckUppers {
			dialCtx, dialCancel := context.WithTimeout(ctx, opt.connectTimeout)
			upper, dialErr := client.DialBucket(dialCtx, opt.uri, opt.username, opt.password, bucket, "fs")
			dialCancel()
			if dialErr != nil {
				return fmt.Errorf("connect fsck upper %s: %w", bucket, dialErr)
			}
			defer upper.Close()
			uppers = append(uppers, upper)
		}
		if lower != nil {
			if opt.whitelist != nil {
				if _, err = client.OpenOverlayFilesystem(ctx, lower, conn, client.OverlayOptions{LowerBucketID: lowerID, Whitelist: opt.whitelist}); err != nil {
					return err
				}
			}
			result, err = conn.CheckOverlayFilesystem(ctx, lower, lowerID)
		} else {
			result, err = conn.CheckFilesystem(ctx, uppers...)
		}
		if err != nil {
			return fmt.Errorf("fsck: %w (confirmed deleted: %d objects, %d payload bytes)", err, result.Deleted, result.DeletedBytes)
		}
		fmt.Fprintf(out, "stqr-fuse: fsck OK; scanned %d objects, reachable %d, deleted %d (%d payload bytes); removed %d whiteouts, pruned %d directory records\n", result.Scanned, result.Reachable, result.Deleted, result.DeletedBytes, result.WhiteoutsRemoved, result.DirectoriesPruned)
		return nil
	}
	var upperStore, lowerStore client.FilesystemStore = conn, lower
	{
		if conn != nil {
			cache := client.NewInvalidationStore(conn, opt.metadataCacheBytes)
			cache.EnableAcceptedWrites()
			defer cache.Close()
			upperStore = cache
		}
		if lower != nil {
			cache := client.NewInvalidationStore(lower, opt.metadataCacheBytes)
			defer cache.Close()
			lowerStore = cache
		}
	}
	var filesystem client.FilesystemView
	if conn != nil && lower != nil {
		filesystem, err = client.OpenOverlayFilesystem(startup, lowerStore, upperStore, client.OverlayOptions{LowerBucketID: lowerID, Whitelist: opt.whitelist})
	} else {
		store := upperStore
		readonly := false
		if lower != nil {
			store = lowerStore
			readonly = true
		}
		filesystem, err = client.OpenFilesystem(startup, store, client.FSOptions{ReadOnly: readonly, UID: uint32(os.Getuid()), GID: uint32(os.Getgid())})
	}
	if err != nil {
		return fmt.Errorf("open filesystem: %w", err)
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	writeBuffer := client.NewFileWriteBuffer(filesystem.WriteAt)
	mounted, err := client.MountFilesystem(filesystem, opt.mountpoint, client.FSMountOptions{Context: ctx, WriteBuffer: writeBuffer, Debug: opt.debug, ReadOnly: conn == nil, AllowOther: opt.allowOther})
	if err != nil {
		return fmt.Errorf("mount: %w", err)
	}
	fmt.Fprintln(out, "stqr-fuse: mounted", opt.mountpoint)
	done := make(chan struct{})
	finish := func() error {
		var sync func(context.Context) error
		if conn != nil {
			sync = conn.Sync
		}
		return drainFilesystemWrites(ctx, writeBuffer, sync)
	}
	go func() { mounted.Wait(); close(done) }()
	select {
	case <-done: // Includes external fusermount -u.
		return finish()
	case <-ctx.Done():
		if err = mounted.Unmount(); err != nil {
			// Keep serving a busy mount; closing the bucket connection here would
			// break open files. The operator can retry with fusermount -u.
			fmt.Fprintln(out, "stqr-fuse: unmount:", err, "(still serving; unmount externally)")
		}
		<-done
		return finish()
	}
}

// Shutdown uses a live bounded context after callbacks have stopped. Always
// fence accepted publications, including when a different inode failed to drain.
func drainFilesystemWrites(ctx context.Context, buffer *client.FileWriteBuffer, sync func(context.Context) error) error {
	buffer.StopBackground()
	live, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	err := buffer.FlushAll(live)
	if sync != nil {
		err = errors.Join(err, sync(live))
	}
	return err
}

func main() {
	opt, err := parseOptions(os.Args[1:], os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "stqr-fuse:", err)
		os.Exit(2)
	}
	if opt.passwordFile != "" || opt.passwordStdin {
		var source io.Reader = os.Stdin
		if opt.passwordFile != "" {
			f, e := os.Open(opt.passwordFile)
			if e != nil {
				fmt.Fprintln(os.Stderr, "stqr-fuse: cannot open password file:", e)
				os.Exit(2)
			}
			defer f.Close()
			source = f
		}
		opt.password, err = readPassword(source)
		if err != nil {
			fmt.Fprintln(os.Stderr, "stqr-fuse:", err)
			os.Exit(2)
		}
		if opt.readonlyPassword == "" {
			opt.readonlyPassword = opt.password
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err = run(ctx, opt, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "stqr-fuse:", err)
		os.Exit(1)
	}
}

// Both credential sources use one bounded line and preserve password spaces.
// Errors never include file contents or the supplied password.
func readPassword(source io.Reader) (string, error) {
	line, err := bufio.NewReaderSize(io.LimitReader(source, 4098), 4098).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) || len(line) > 4096 {
		return "", errors.New("cannot read bounded password line")
	}
	password := strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if password == "" {
		return "", errors.New("empty password")
	}
	return password, nil
}
