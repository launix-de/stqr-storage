// SPDX-License-Identifier: GPL-3.0-only
// stqr-bootctl is the bounded streaming storage bridge used by the boot tools.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/launix-de/stqr-storage/client"
	nbd "github.com/launix-de/stqr-storage/qemu-plugin-nbd"
)

type config struct {
	URI      string `json:"uri"`
	Username string `json:"username"`
	Password string `json:"password"`
}
type artifact struct {
	ID     client.ObjectID `json:"id"`
	Size   uint64          `json:"size"`
	SHA256 string          `json:"sha256"`
}
type manifest struct {
	Schema     int                 `json:"schema"`
	RootBucket client.ID           `json:"root_bucket,omitempty"`
	Files      map[string]artifact `json:"files"`
}

var manifestID = client.ObjectID(sha256.Sum256([]byte("STQR networkboot manifest v1")))
var names = []string{"rootfs.tar", "disk.qcow2", "vmlinuz", "initrd.img", "release.json"}

type apiError struct {
	Status uint64
	Detail string
}

func (e *apiError) Error() string { return fmt.Sprintf("STQR status %d: %s", e.Status, e.Detail) }
func request(ctx context.Context, c config, op uint16, body []byte) ([]byte, error) {
	return requestWithID(ctx, c, op, body, client.NewRequestID())
}
func requestWithID(ctx context.Context, c config, op uint16, body []byte, id client.ID) ([]byte, error) {
	m := client.Message{Kind: client.Request, Opcode: op, ID: id, Body: body}
	encoded := client.EncodeMessage(m)
	h := http.Client{Timeout: 24 * time.Hour, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if op == client.BucketInfoGet {
		h.Timeout = 30 * time.Second
	}
	var r *http.Response
	waiting := false
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var connected atomic.Bool
		trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true) }}
		attempt := httptrace.WithClientTrace(ctx, trace)
		req, err := http.NewRequestWithContext(attempt, "POST", strings.TrimRight(c.URI, "/")+"/api/message", bytes.NewReader(encoded))
		if err != nil {
			return nil, err
		}
		auth, err := client.AuthenticationHeaders(attempt, c.URI, c.Username, c.Password)
		if err != nil {
			// A refused TCP dial for the challenge proves the mutation was not
			// submitted. Keep its operation ID and wait for the node to start.
			var dial *net.OpError
			if connected.Load() || !errors.As(err, &dial) || dial.Op != "dial" || !errors.Is(err, syscall.ECONNREFUSED) {
				return nil, err
			}
			if !waiting {
				fmt.Fprintln(os.Stderr, "stqr-bootctl: waiting for STQR node to accept connections")
				waiting = true
			}
			timer := time.NewTimer(250 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
				continue
			}
		}
		req.Header = auth
		req.Header.Set("Content-Type", "application/octet-stream")
		r, err = h.Do(req)
		if err == nil {
			break
		}
		// Only a refused INITIAL TCP dial proves this message was not sent.
		// Never retry an acquired connection, an HTTP/protocol failure, or a
		// post-send disconnect: those may have provisioned boot resources.
		var dial *net.OpError
		if connected.Load() || !errors.As(err, &dial) || dial.Op != "dial" || !errors.Is(err, syscall.ECONNREFUSED) {
			return nil, err
		}
		if !waiting {
			fmt.Fprintln(os.Stderr, "stqr-bootctl: waiting for STQR node to accept connections")
			waiting = true
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	defer r.Body.Close()
	b, err := io.ReadAll(io.LimitReader(r.Body, client.MaxMessage+1))
	if err != nil {
		return nil, err
	}
	if len(b) > client.MaxMessage {
		return nil, client.ErrProtocol
	}
	reply, err := client.DecodeMessage(b)
	if err != nil {
		return nil, fmt.Errorf("invalid response (HTTP %d): %w", r.StatusCode, err)
	}
	if reply.ID != m.ID || reply.Opcode != op || reply.Kind != client.Response {
		return nil, client.ErrProtocol
	}
	d := client.Decoder{B: reply.Body}
	status := d.V()
	headers := d.Blob()
	if d.Err != nil {
		return nil, d.Err
	}
	if status >= 300 {
		detail := "request rejected"
		hd := client.Decoder{B: headers}
		for n := hd.V(); n > 0 && hd.Err == nil; n-- {
			key := hd.V()
			value := hd.Blob()
			if key == 3 {
				text := client.Decoder{B: value}
				detail = text.Text()
			}
		}
		return nil, &apiError{status, detail}
	}
	return d.B, nil
}
func resolve(ctx context.Context, c config, name string) (client.ID, error) {
	e := client.Encoder{}
	e.Text(name)
	b, err := request(ctx, c, client.BucketInfoGet, e.B)
	if err != nil {
		return client.ID{}, err
	}
	d := client.Decoder{B: b}
	id := d.ID()
	if d.Err != nil || id == (client.ID{}) {
		return id, client.ErrProtocol
	}
	return id, nil
}
func create(ctx context.Context, c config, name string) (client.ID, error) {
	id := client.NewRequestID()
	return createID(ctx, c, name, id)
}
func createID(ctx context.Context, c config, name string, id client.ID) (client.ID, error) {
	return createIDWithQuota(ctx, c, name, id, 0)
}
func createIDWithQuota(ctx context.Context, c config, name string, id client.ID, quota uint64) (client.ID, error) {
	e := client.Encoder{}
	e.ID(id)
	e.U64(1)
	e.Text(name)
	e.U8(0)
	e.U8(0)
	e.U8(0)
	e.U8(0)
	e.U16(1)
	e.U16(0)
	e.U16(0)
	e.Bool(false)
	e.U16(0)
	e.U64(0)
	e.U8(0)
	e.U64(0)
	e.Bool(quota == 0)
	e.U64(quota)
	e.U32(150000)
	_, err := control(ctx, c, client.BucketCreate, e.B)
	return id, err
}
func loadConfig(path string) (config, error) {
	if path == "-" {
		var c config
		decoder := json.NewDecoder(io.LimitReader(os.Stdin, 65537))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&c); err != nil {
			return c, err
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			return c, errors.New("stdin credentials must contain exactly one JSON object")
		}
		if c.URI == "" || c.Username == "" || c.Password == "" {
			return c, errors.New("uri, username and password required")
		}
		return c, nil
	}
	c, err := nbd.LoadConfig(path)
	return config{URI: c.URL, Username: c.Username, Password: c.Password}, err
}

// Boot administration signs each one-use server challenge locally. The control
// endpoint remains loopback-only because the boot tool also handles cluster
// administration and should not be exposed to the boot LAN.
func requireLocalControlEndpoint(endpoint string) error {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "http" || u.User != nil || u.Hostname() == "" || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" {
		return errors.New("boot administration requires a local HTTP control endpoint")
	}
	addr, err := netip.ParseAddr(u.Hostname())
	if err == nil && addr.IsLoopback() {
		return nil
	}
	return errors.New("boot administration requires a loopback STQR endpoint; use a local encrypted tunnel for a remote node")
}
func connect(ctx context.Context, c config, name string) (*client.Client, error) {
	return client.DialBucket(ctx, c.URI, c.Username, c.Password, name, "bd")
}

// Published images are native filesystem buckets. The installation disk lives
// in a different temporary BD bucket; boot artifacts use reserved object IDs in
// the filesystem bucket and must be protected by filesystem-aware collection.
func connectImage(ctx context.Context, c config, name string, createMissing bool) (*client.Client, error) {
	conn, err := client.DialBucket(ctx, c.URI, c.Username, c.Password, name, "fs")
	if err == nil || !createMissing || !errors.Is(err, client.ErrNotFound) {
		return conn, err
	}
	if _, e := parseBootID(name); e == nil {
		return nil, err
	}
	if _, e := create(ctx, c, name); e != nil {
		return nil, e
	}
	return client.DialBucket(ctx, c.URI, c.Username, c.Password, name, "fs")
}

func publish(ctx context.Context, c config, bucket, dir string) error {
	release, err := lockPublication(dir)
	if err != nil {
		return err
	}
	defer release()

	conn, err := connectImage(ctx, c, bucket, true)
	if err != nil {
		return err
	}
	defer conn.Close()
	old, _, err := conn.Get(ctx, manifestID)
	manifestAbsent := errors.Is(err, client.ErrNotFound)
	if err != nil && !errors.Is(err, client.ErrNotFound) {
		return err
	}

	for _, name := range []string{"rootfs.tar", "vmlinuz", "initrd.img", "release.json"} {
		if info, err := os.Stat(filepath.Join(dir, name)); err != nil {
			return err
		} else if !info.Mode().IsRegular() {
			return fmt.Errorf("artifact %s is not a regular file", name)
		}
	}
	m := manifest{Schema: 2, Files: map[string]artifact{}}
	m.RootBucket, err = publishNativeRoot(ctx, c, dir, conn.BucketID())
	if err != nil {
		return err
	}
	for _, name := range names {
		if name == "disk.qcow2" || (name == "rootfs.tar" && m.Schema == 2) {
			continue
		}
		f, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		h := sha256.New()
		n, err := io.Copy(h, f)
		if err != nil {
			f.Close()
			return err
		}
		if _, err = f.Seek(0, 0); err != nil {
			f.Close()
			return err
		}
		digest := h.Sum(nil)
		var id client.ObjectID
		copy(id[:], digest)
		fmt.Fprintf(os.Stderr, "Publishing %s (%d bytes)\n", name, n)
		_, err = uploadArtifact(ctx, conn, id, f, uint64(n), artifactTransferBytes)
		f.Close()
		if err != nil {
			return err
		}
		m.Files[name] = artifact{id, uint64(n), hex.EncodeToString(digest)}
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	opt := client.CASOptions{Scope: client.CASObject, MutationOptions: client.MutationOptions{RequestID: client.NewRequestID()}}
	if manifestAbsent {
		opt.Absent = true
	}
	if bytes.Equal(old, raw) {
		return nil
	}
	if _, err = conn.CAS(ctx, manifestID, 0, old, raw, opt); err != nil {
		return err
	}
	return conn.Sync(ctx)
}

// Updating a boot artifact leaves the filesystem root and the other artifact
// objects untouched. The manifest CAS publishes the new content-addressed
// object only after its complete upload; a concurrent publisher gets a CAS
// conflict instead of silently replacing its release.
func updateImageArtifact(ctx context.Context, c config, bucket, name, path string) error {
	if name != "initrd.img" && name != "vmlinuz" && name != "release.json" {
		return errors.New("only published boot artifacts may be updated")
	}
	conn, err := connectImage(ctx, c, bucket, false)
	if err != nil {
		return err
	}
	defer conn.Close()
	old, _, err := conn.Get(ctx, manifestID)
	if err != nil {
		return err
	}
	var m manifest
	if err = json.Unmarshal(old, &m); err != nil || m.Schema != 2 || m.RootBucket != conn.BucketID() || m.Files == nil {
		return client.ErrProtocol
	}
	if _, ok := m.Files[name]; !ok {
		return fmt.Errorf("missing published artifact %s", name)
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("boot artifact must be a regular file")
	}
	h := sha256.New()
	if _, err = io.Copy(h, f); err != nil {
		return err
	}
	if _, err = f.Seek(0, 0); err != nil {
		return err
	}
	digest := h.Sum(nil)
	var id client.ObjectID
	copy(id[:], digest)
	if _, err = uploadArtifact(ctx, conn, id, f, uint64(info.Size()), artifactTransferBytes); err != nil {
		return err
	}
	m.Files[name] = artifact{id, uint64(info.Size()), hex.EncodeToString(digest)}
	next, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if !bytes.Equal(old, next) {
		opt := client.CASOptions{Scope: client.CASObject, MutationOptions: client.MutationOptions{RequestID: client.NewRequestID()}}
		if _, err = conn.CAS(ctx, manifestID, 0, old, next, opt); err != nil {
			return err
		}
	}
	return conn.Sync(ctx)
}

func fetch(ctx context.Context, c config, bucket, dir string) error {
	conn, err := connectImage(ctx, c, bucket, false)
	if err != nil {
		return err
	}
	defer conn.Close()
	raw, _, err := conn.Get(ctx, manifestID)
	if err != nil {
		return err
	}
	var m manifest
	if err = json.Unmarshal(raw, &m); err != nil || m.Schema != 2 || m.RootBucket != conn.BucketID() {
		return client.ErrProtocol
	}

	if err = os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	for _, name := range names {
		if name == "disk.qcow2" || (name == "rootfs.tar" && m.Schema == 2) {
			continue
		}
		a, ok := m.Files[name]
		if !ok {
			return fmt.Errorf("missing artifact %s", name)
		}
		f, err := os.CreateTemp(dir, ".download-*")
		if err != nil {
			return err
		}
		h := sha256.New()
		info, err := copyArtifact(ctx, conn, a.ID, a.Size, artifactTransferBytes, io.MultiWriter(f, h))
		closeErr := f.Close()
		if err == nil {
			err = closeErr
		}
		if err == nil && (info.Length != a.Size || hex.EncodeToString(h.Sum(nil)) != a.SHA256) {
			err = errors.New("artifact checksum mismatch")
		}
		if err == nil {
			err = os.Rename(f.Name(), filepath.Join(dir, name))
		}
		if err != nil {
			os.Remove(f.Name())
			return err
		}
	}
	return os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0600)
}
func run() error {
	flags := flag.NewFlagSet("stqr-bootctl", flag.ContinueOnError)
	encrypted := flags.Bool("encrypted", false, "encrypt newly created user-home buckets")
	cfg := flags.String("config", "stqr.yaml", "STQR YAML or private JSON credentials file")
	size := flags.Uint64("size", 32<<30, "virtual disk bytes")
	socket := flags.String("socket", "", "NBD Unix socket")
	device := flags.String("device", "disk.raw", "named block device/default export")
	ro := flags.Bool("readonly", false, "readonly NBD export")
	record := flags.String("session-record", "", "private boot-session recovery record")
	imageName := flags.String("image-name", "", "image label used for private session bucket names")
	mac := flags.String("mac", "", "canonical PXE MAC for a reusable session")
	secret := flags.String("secret-file", "", "private 32-byte reuse secret file")
	flags.Usage = func() {
		fmt.Fprint(flags.Output(), `stqr-bootctl performs the bucket, image and session operations used by the
networkboot scripts. For normal use, start with prepare-system, serve,
test-boot or edit-image; this command exposes their lower-level steps.

Usage:
  stqr-bootctl [-config FILE] [OPTIONS] COMMAND ARGUMENTS

Bucket commands:
  create NAME                 Create a bucket and print its ID.
  resolve NAME                Print a bucket's ID.
  rename BUCKET NEW_NAME      Rename a bucket.
  clear BUCKET                Empty a bucket.
  clone SOURCE DEST           Clone into an existing empty bucket.
  delete BUCKET               Delete a bucket.

Published image commands:
  clone-image SOURCE NEW      Make a new image from an existing one.
  check-image BUCKET          Verify an image and print its bucket ID.
  manifest BUCKET             Print the image manifest.
  publish BUCKET DIRECTORY    Publish prepared boot artifacts.
  fetch BUCKET DIRECTORY      Download the boot artifacts.
  fetch-native BUCKET DIRECTORY  Download artifacts for the native gateway.
  update-artifact BUCKET NAME FILE  Replace initrd.img, vmlinuz or release.json.
  gc BUCKET                   Check filesystem objects and collect orphans.

Installation disk commands:
  init-disk BUCKET            Create the named NBD disk (-device, -size).
  check-install-disk BUCKET   Check the disk before resuming installation.
  nbd BUCKET                  Serve its disk on a private Unix socket (-socket).

Session and login commands (used by the gateway and guest login):
  clone-session-create ROOT_BUCKET | clone-session-delete USER_ID CLONE_ID IMAGE_ID
  boot-session-create ROOT_BUCKET | boot-session-delete USER_ID UPPER_ID LOWER_ID
  edit-session-create IMAGE | edit-session-delete USER_ID IMAGE_ID IMAGE_ID
  reuse-session-create IMAGE | user-home USER_ID | prepare-logins OUTPUT_JSON

Options (put them before COMMAND):
`)
		flags.PrintDefaults()
		fmt.Fprint(flags.Output(), `
Configuration (--config; default ./stqr.yaml):
  Use an existing STQR node YAML, or a private credentials JSON file such as
  {"uri":"http://127.0.0.1:7419","username":"boot-admin","password":"..."}.
  Most commands require a local STQR control endpoint and administrator access.

Examples (run from the repository root after make networkboot):
  networkboot/bin/stqr-bootctl --config stqr.yaml create ubuntu-bd
  networkboot/bin/stqr-bootctl --config stqr.yaml --size 34359738368 init-disk ubuntu-bd
  networkboot/bin/stqr-bootctl --config stqr.yaml --socket /run/disk.sock nbd ubuntu-bd
  networkboot/bin/stqr-bootctl --config stqr.yaml check-image ubuntu

The Python networkboot scripts call this tool, the NBD exporter and the
native boot helpers. See networkboot/README.md for the complete workflow.
`)
	}
	if err := flags.Parse(os.Args[1:]); err != nil {
		return err
	}
	args := flags.Args()
	if len(args) < 2 {
		flags.Usage()
		return errors.New("command and bucket required")
	}
	c, err := loadConfig(*cfg)
	if err != nil {
		return err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	cmd, name := args[0], args[1]
	if cmd != "user-home" {
		if *encrypted {
			return errors.New("--encrypted requires user-home")
		}
		if err := requireLocalControlEndpoint(c.URI); err != nil {
			return err
		}
	}
	switch cmd {
	case "user-home":
		home, err := userHome(ctx, c, name, *encrypted)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(home)
	case "prepare-logins":
		return prepareLogins(c, name)
	case "boot-session-create", "boot-session-delete", "edit-session-create", "edit-session-delete", "clone-session-create", "clone-session-delete":
		limit := 2 * time.Minute
		if cmd == "clone-session-create" {
			// The gateway polls this single allocation until it completes.
			limit = 15 * time.Minute
		}
		ctx, cancel := context.WithTimeout(ctx, limit)
		defer cancel()
		return nativeCommand(ctx, c, cmd, args[1:], *size, *record, *imageName)
	case "reuse-session-create":
		if *mac == "" || *secret == "" || *record == "" || len(args) != 2 {
			return errors.New("reuse requires --mac, --secret-file, --session-record and image bucket")
		}
		key, err := readReuseSecret(*secret)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		s, err := reuseImageSession(ctx, c, name, *imageName, *mac, *size, key, *record)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(s)
	case "clone-image":
		if len(args) != 3 {
			return errors.New("clone-image requires source and new destination names")
		}
		return cloneImage(ctx, c, name, args[2])
	case "check-image":
		conn, err := connectImage(ctx, c, name, false)
		if err != nil {
			return err
		}
		defer conn.Close()
		if err = validateImage(ctx, conn); err != nil {
			return err
		}
		fmt.Println(conn.BucketID().String())
		return nil
	case "manifest":
		conn, err := connectImage(ctx, c, name, false)
		if err != nil {
			return err
		}
		defer conn.Close()
		raw, _, err := conn.Get(ctx, manifestID)
		if err != nil {
			return err
		}
		fmt.Println(string(raw))
		return nil
	case "create":
		id, err := create(ctx, c, name)
		if err == nil {
			fmt.Println(id.String())
		}
		return err
	case "resolve":
		id, err := resolve(ctx, c, name)
		if err == nil {
			fmt.Println(id.String())
		}
		return err
	case "rename":
		if len(args) != 3 {
			return errors.New("rename requires existing bucket and new name")
		}
		id, err := parseBootID(name)
		if err != nil {
			id, err = resolve(ctx, c, name)
		}
		if err != nil {
			return err
		}
		e := client.Encoder{}
		e.ID(id)
		e.Text(args[2])
		_, err = control(ctx, c, client.BucketRename, e.B)
		return err
	case "delete":
		id, err := parseBootID(name)
		if err != nil {
			id, err = resolve(ctx, c, name)
		}
		if err != nil {
			return err
		}
		e := client.Encoder{}
		e.ID(id)
		_, err = control(ctx, c, client.BucketDelete, e.B)
		return err
	case "clear", "clone":
		src, err := parseBootID(name)
		if err != nil {
			src, err = resolve(ctx, c, name)
		}
		if err != nil {
			return err
		}
		e := client.Encoder{}
		e.ID(src)
		op := client.BucketClear
		if cmd == "clone" {
			if len(args) != 3 {
				return errors.New("clone requires existing empty destination")
			}
			dst, err := resolve(ctx, c, args[2])
			if err != nil {
				return err
			}
			e.ID(dst)
			op = client.BucketClone
		}
		_, err = control(ctx, c, op, e.B)
		return err
	case "publish", "fetch", "fetch-native":
		if len(args) != 3 {
			return errors.New("directory required")
		}
		if cmd == "publish" {
			return publish(ctx, c, name, args[2])
		}
		return fetch(ctx, c, name, args[2])
	case "update-artifact":
		if len(args) != 4 {
			return errors.New("artifact name and file required")
		}
		return updateImageArtifact(ctx, c, name, args[2], args[3])
	case "gc":
		conn, err := connectImage(ctx, c, name, false)
		if err != nil {
			return err
		}
		defer conn.Close()
		raw, _, err := conn.Get(ctx, manifestID)
		if err != nil {
			return err
		}
		var m manifest
		if err = json.Unmarshal(raw, &m); err != nil || m.Schema != 2 || m.RootBucket != conn.BucketID() {
			return client.ErrProtocol
		}
		roots := []client.ObjectID{manifestID}
		for _, name := range names {
			if name == "disk.qcow2" || (name == "rootfs.tar" && m.Schema == 2) {
				continue
			}
			a, ok := m.Files[name]
			if !ok {
				return client.ErrProtocol
			}
			info, err := conn.Stat(ctx, a.ID)
			if err != nil {
				return err
			}
			if info.Length != a.Size {
				return client.ErrProtocol
			}
			roots = append(roots, a.ID)
		}
		if _, err := conn.Stat(ctx, importStateID); err == nil {
			roots = append(roots, importStateID)
		} else if !errors.Is(err, client.ErrNotFound) {
			return err
		}
		result, err := conn.CheckFilesystemWithOpaqueRoots(ctx, roots)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	case "init-disk", "check-install-disk", "nbd":
		id, err := parseBootID(name)
		if err != nil {
			id, err = resolve(ctx, c, name)
		}
		if err != nil {
			return err
		}
		b, err := nbd.Open(ctx, c.URI, c.Username, c.Password, id, *ro)
		if err != nil {
			return err
		}
		defer b.Close()
		if cmd == "check-install-disk" {
			if _, err := b.Client.Stat(ctx, manifestID); err == nil {
				return errors.New("image is already published; use edit-image instead")
			} else if !errors.Is(err, client.ErrNotFound) {
				return err
			}
			m, err := b.Lookup(ctx, *device)
			if err != nil {
				return err
			}
			if m.Size != *size {
				return fmt.Errorf("existing disk is %d bytes; requested %d bytes", m.Size, *size)
			}
			return nil
		}
		if cmd == "init-disk" {
			if *ro {
				return errors.New("readonly connection")
			}
			_, err = b.Create(ctx, nbd.Metadata{Name: *device, Size: *size})
			return err
		}
		if *socket == "" {
			return errors.New("--socket required")
		}
		return nbd.Serve(ctx, *socket, b.Catalog, nbd.Options{DefaultExport: *device, ReadOnly: *ro})
	}
	return errors.New("unknown command")
}
func main() {
	if err := run(); err != nil {
		if errors.Is(err, errStorageUnavailable) || errors.Is(err, errSessionActive) {
			os.Exit(75) // Temporary deferral; no credentials or repeated stderr.
		}
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "stqr-bootctl:", err)
		os.Exit(1)
	}
}
