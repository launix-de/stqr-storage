// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// BlockDevice is a UI-independent discovery result. SizeBytes is always bytes;
// Type is file/disk/partition/lvm/block, Class is hdd/ssd (when detected).
// Exported JSON-tagged fields can be marshalled by the later dashboard API.
type BlockDevice struct {
	Path          string   `json:"path"`
	SizeBytes     uint64   `json:"size_bytes"`
	Type          string   `json:"type"`
	Class         string   `json:"class"`
	ClassDetected bool     `json:"class_detected"`
	Aliases       []string `json:"aliases,omitempty"`
}

// ListBlockdevices returns unmounted, unclaimed block devices (including
// partitions and device-mapper/LVM), plus unclaimed regular files in VOLUMES_DIR.
// The optional directory overrides VOLUMES_DIR for callers/tests. Missing volume
// directories are empty, not errors. Enumeration is advisory: New rechecks the
// actual target and obtains its exclusive lock, closing the discovery/open race.
func ListBlockdevices(directory ...string) ([]BlockDevice, error) {
	out, done, err := ListBlockdevicesContext(context.Background(), nil, directory...)
	done()
	return out, err
}

// ListBlockdevicesContext precharges discovery collections before allocation.
// reserve must be nonblocking and return an idempotent release function. The
// returned cleanup owns result credits until the consumer finishes; all producer
// credits and every error/cancellation are cleaned internally. No device-count
// cap is imposed. Nil reserve retains the ordinary caller-owned API contract.
func ListBlockdevicesContext(ctx context.Context, reserve func(uint64) (func(), error), directory ...string) (out []BlockDevice, cleanup func(), err error) {
	cleanup = func() {}
	if ctx == nil {
		return nil, cleanup, ErrRange
	}
	producer := &discoveryMemory{ctx: ctx, reserve: reserve}
	defer producer.close()
	results := &discoveryMemory{ctx: ctx, reserve: reserve}
	defer func() {
		if err != nil {
			results.close()
			out = nil
		} else {
			cleanup = results.close
		}
	}()
	out, err = listBlockdevices(producer, directory...)
	if err == nil {
		err = producer.err
	}
	if err == nil {
		err = results.chargeResults(out)
	}
	if err == nil {
		err = results.check()
	}
	return
}

func listBlockdevices(memory *discoveryMemory, directory ...string) ([]BlockDevice, error) {
	if len(directory) > 1 {
		return nil, ErrRange
	}
	dir := os.Getenv("VOLUMES_DIR")
	if dir == "" {
		dir = "volumes"
	}
	if len(directory) == 1 {
		dir = directory[0]
	}
	if !memory.charge(uint64(len(dir))*2 + 4096) {
		return nil, memory.err
	}
	abs, e := filepath.Abs(dir)
	if e != nil {
		return nil, e
	}
	dir = abs
	devices, e := listSystemDevicesMemory(memory)
	if e != nil {
		return nil, e
	}
	files, e := discoveryReadDir(dir, memory)
	if os.IsNotExist(e) {
		return devices, nil
	}
	if e != nil {
		return nil, e
	}
	for _, f := range files {
		if !f.Type().IsRegular() {
			continue
		}
		path := discoveryJoin(memory, dir, f.Name())
		if !memory.charge(256) {
			return nil, memory.err
		}
		st, e := f.Info()
		if e != nil {
			return nil, e
		}
		if st.Size() < 0 || !probeUnclaimed(path) {
			continue
		}
		child := memory.child()
		mounted := backingFileMountedMemory(path, child)
		child.close()
		if child.err != nil {
			return nil, child.err
		}
		if mounted {
			continue
		}
		if !memory.charge(3 * 128) {
			return nil, memory.err
		}
		devices = append(devices, BlockDevice{Path: path, SizeBytes: uint64(st.Size()), Type: "file", Class: "hdd", ClassDetected: false})
	}
	sortDevices(devices)
	return devices, nil
}

// Discovery keeps separate producer/result ownership. Small syscall buffers are
// bounded scratch; variable file/directory/map/result storage is charged first.
type discoveryMemory struct {
	ctx      context.Context
	reserve  func(uint64) (func(), error)
	releases []func()
	err      error
	once     sync.Once
}

func (m *discoveryMemory) child() *discoveryMemory {
	if m == nil {
		return nil
	}
	return &discoveryMemory{ctx: m.ctx, reserve: m.reserve}
}
func (m *discoveryMemory) check() error {
	if m == nil {
		return nil
	}
	if m.err == nil {
		m.err = m.ctx.Err()
	}
	return m.err
}
func (m *discoveryMemory) temporary(n uint64) (func(), error) {
	if m == nil {
		return func() {}, nil
	}
	if err := m.check(); err != nil {
		return nil, err
	}
	if m.reserve == nil {
		return func() {}, nil
	}
	if n > ^uint64(0)-64 {
		m.err = ErrRange
		return nil, m.err
	}
	release, err := m.reserve(n + 64)
	if err != nil {
		if release != nil {
			release()
		}
		m.err = err
		return nil, err
	}
	if release == nil {
		release = func() {}
	}
	return release, nil
}
func (m *discoveryMemory) charge(n uint64) bool {
	if m == nil {
		return true
	}
	release, err := m.temporary(n)
	if err != nil {
		return false
	}
	if m.reserve != nil {
		m.releases = append(m.releases, release)
	}
	return true
}
func (m *discoveryMemory) close() {
	if m == nil {
		return
	}
	m.once.Do(func() {
		for i := len(m.releases) - 1; i >= 0; i-- {
			m.releases[i]()
		}
		m.releases = nil
	})
}
func (m *discoveryMemory) chargeResults(out []BlockDevice) error {
	if !m.charge(uint64(cap(out)) * 128) {
		return m.err
	}
	for _, d := range out {
		n := len(d.Path) + len(d.Type) + len(d.Class) + cap(d.Aliases)*16
		for _, a := range d.Aliases {
			n += len(a)
		}
		if !m.charge(uint64(n)) {
			return m.err
		}
	}
	return nil
}
func (m *discoveryMemory) chargeDevice(d BlockDevice) bool {
	n := 3*128 + len(d.Path) + len(d.Type) + len(d.Class) + cap(d.Aliases)*16
	for _, a := range d.Aliases {
		n += len(a)
	}
	return m.charge(uint64(n))
}
func discoveryJoin(m *discoveryMemory, parts ...string) string {
	n := len(parts)
	for _, p := range parts {
		n += len(p)
	}
	if !m.charge(uint64(n * 2)) {
		return ""
	}
	return filepath.Join(parts...)
}
func discoveryReadDir(path string, m *discoveryMemory) ([]os.DirEntry, error) {
	if m == nil || m.reserve == nil {
		if err := m.check(); err != nil {
			return nil, err
		}
		return os.ReadDir(path)
	}
	// os.File.ReadDir's Linux directory buffer is 8KiB. One entry at a time
	// bounds transient name/DirEntry storage independently of candidate count.
	release, err := m.temporary(8192 + 1024)
	if err != nil {
		return nil, err
	}
	defer release()
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []os.DirEntry
	for {
		if err = m.check(); err != nil {
			return nil, err
		}
		entries, e := f.ReadDir(1)
		for _, entry := range entries {
			if !m.charge(uint64(3*16 + 160 + len(entry.Name()))) {
				return nil, m.err
			}
			out = append(out, entry)
		}
		if e == io.EOF {
			break
		}
		if e != nil {
			return nil, e
		}
	}
	return out, nil
}
func discoveryReadFile(path string, m *discoveryMemory) ([]byte, error) {
	if m == nil || m.reserve == nil {
		if err := m.check(); err != nil {
			return nil, err
		}
		return os.ReadFile(path)
	}
	release, err := m.temporary(4096 + 256)
	if err != nil {
		return nil, err
	}
	defer release()
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buffer := make([]byte, 4096)
	var out []byte
	for {
		if err = m.check(); err != nil {
			return nil, err
		}
		n, e := f.Read(buffer)
		if n > 0 {
			if !m.charge(uint64(n * 3)) {
				return nil, m.err
			}
			out = append(out, buffer[:n]...)
		}
		if e == io.EOF {
			return out, nil
		}
		if e != nil {
			return nil, e
		}
		if n == 0 {
			return nil, io.ErrNoProgress
		}
	}
}
func discoveryText(path string, m *discoveryMemory) (string, error) {
	b, err := discoveryReadFile(path, m)
	if err != nil {
		return "", err
	}
	if !m.charge(uint64(len(b))) {
		return "", m.err
	}
	return string(b), nil
}
func discoveryLines(path string, m *discoveryMemory, fn func(string) error) error {
	release, err := m.temporary(4096 + 256)
	if err != nil {
		return err
	}
	defer release()
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	buffer := make([]byte, 4096)
	var line []byte
	current := m.child()
	defer func() { current.close() }()
	finish := func() error {
		if !current.charge(uint64(len(line))) {
			return current.err
		}
		err := fn(string(line))
		current.close()
		current = m.child()
		line = nil
		return err
	}
	for {
		if err = m.check(); err != nil {
			return err
		}
		n, e := f.Read(buffer)
		for part := buffer[:n]; len(part) > 0; {
			stop := bytes.IndexByte(part, '\n')
			take := len(part)
			if stop >= 0 {
				take = stop
			}
			if !current.charge(uint64(take) * 3) {
				return current.err
			}
			line = append(line, part[:take]...)
			if stop < 0 {
				break
			}
			if err = finish(); err != nil {
				return err
			}
			part = part[stop+1:]
		}
		if e == io.EOF {
			if len(line) > 0 {
				return finish()
			}
			return nil
		}
		if e != nil {
			return e
		}
		if n == 0 {
			return io.ErrNoProgress
		}
	}
}

// fixedFields avoids a variable strings.Fields slice for untrusted proc lines.
func discoveryFields(line string) (fields [6]string, count int) {
	for i := 0; i < len(line); {
		for i < len(line) && (line[i] == ' ' || line[i] == '\t' || line[i] == '\r') {
			i++
		}
		if i == len(line) {
			break
		}
		start := i
		for i < len(line) && line[i] != ' ' && line[i] != '\t' && line[i] != '\r' {
			i++
		}
		if count < len(fields) {
			fields[count] = line[start:i]
		}
		count++
	}
	return
}
