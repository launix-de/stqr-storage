// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package volume

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
)

type linuxDevicePaths struct{ sys, dev, mapper, mountinfo, swaps string }

func systemDevicePaths() linuxDevicePaths {
	return linuxDevicePaths{"/sys/class/block", "/dev", "/dev/mapper", "/proc/self/mountinfo", "/proc/swaps"}
}
func sortDevices(d []BlockDevice) {
	sort.Slice(d, func(i, j int) bool { return d[i].Path < d[j].Path })
}
func deviceID(path string) (string, error) {
	st, e := os.Stat(path)
	if e != nil {
		return "", e
	}
	raw, ok := st.Sys().(*syscall.Stat_t)
	if !ok || st.Mode()&os.ModeDevice == 0 || st.Mode()&os.ModeCharDevice != 0 {
		return "", ErrUnsupported
	}
	r := uint64(raw.Rdev)
	major := ((r >> 8) & 0xfff) | ((r >> 32) & 0xfffff000)
	minor := (r & 0xff) | ((r >> 12) & 0xffffff00)
	return fmt.Sprintf("%d:%d", major, minor), nil
}
func mountIDs(path string, memory ...*discoveryMemory) (map[string]bool, error) {
	m := firstDiscoveryMemory(memory)
	if !m.charge(64) {
		return nil, m.err
	}
	ids := map[string]bool{}
	err := discoveryLines(path, m, func(line string) error {
		x, n := discoveryFields(line)
		if n < 6 || !strings.Contains(x[2], ":") {
			return ErrCorrupt
		}
		if !ids[x[2]] {
			if !m.charge(uint64(128 + len(x[2]))) {
				return m.err
			}
			ids[strings.Clone(x[2])] = true
		}
		return nil
	})
	return ids, err
}
func firstDiscoveryMemory(in []*discoveryMemory) *discoveryMemory {
	if len(in) == 0 {
		return nil
	}
	return in[0]
}
func readTrim(path string, memory ...*discoveryMemory) string {
	m := firstDiscoveryMemory(memory)
	b, e := discoveryText(path, m)
	if e != nil {
		return ""
	}
	return strings.TrimSpace(b)
}
func blockedDevice(p linuxDevicePaths, name string, mounted map[string]bool, seen map[string]bool, memory ...*discoveryMemory) bool {
	m := firstDiscoveryMemory(memory)
	if seen[name] {
		return false
	}
	if !m.charge(uint64(128 + len(name))) {
		return true
	}
	seen[name] = true
	base := discoveryJoin(m, p.sys, name)
	if id := readTrim(discoveryJoin(m, base, "dev"), m); id != "" && mounted[id] {
		return true
	}
	holders, e := discoveryReadDir(discoveryJoin(m, base, "holders"), m)
	if e != nil && !os.IsNotExist(e) {
		return true
	}
	if len(holders) > 0 {
		return true
	} // claimed as an LVM/DM/RAID input, even if its consumer is not mounted
	// A whole disk cannot be used while one of its partitions is mounted/claimed.
	children, e := discoveryReadDir(base, m)
	if e != nil {
		return true
	}
	for _, c := range children {
		child := discoveryJoin(m, base, c.Name())
		if readTrim(discoveryJoin(m, child, "partition"), m) != "" {
			id := readTrim(discoveryJoin(m, child, "dev"), m)
			if mounted[id] {
				return true
			}
			hs, e := discoveryReadDir(discoveryJoin(m, child, "holders"), m)
			if e != nil && !os.IsNotExist(e) {
				return true
			}
			if len(hs) > 0 {
				return true
			}
		}
	}
	return false
}
func activeSwapIDs(path string, memory ...*discoveryMemory) map[string]bool {
	m := firstDiscoveryMemory(memory)
	if !m.charge(64) {
		return nil
	}
	out := map[string]bool{}
	first := true
	_ = discoveryLines(path, m, func(line string) error {
		if first {
			first = false
			return nil
		}
		x, n := discoveryFields(line)
		if n > 0 {
			if id, e := deviceID(x[0]); e == nil {
				if !out[id] {
					if !m.charge(uint64(128 + len(id))) {
						return m.err
					}
					out[id] = true
				}
			}
		}
		return nil
	})
	return out
}
func availableDevicePaths(p linuxDevicePaths, memory ...*discoveryMemory) ([]BlockDevice, error) {
	m := firstDiscoveryMemory(memory)
	mounted, e := mountIDs(p.mountinfo, m)
	if e != nil {
		return nil, e
	}
	for id := range activeSwapIDs(p.swaps, m) {
		if !mounted[id] && !m.charge(uint64(128+len(id))) {
			return nil, m.err
		}
		mounted[id] = true
	}
	names, e := discoveryReadDir(p.sys, m)
	if e != nil {
		return nil, e
	}
	if !m.charge(64) {
		return nil, m.err
	}
	aliases := map[string][]string{}
	if ds, e := discoveryReadDir(p.mapper, m); e == nil {
		for _, d := range ds {
			child := m.child()
			path := discoveryJoin(child, p.mapper, d.Name())
			real, e := discoveryEvalSymlinks(path, child)
			if e == nil {
				if !m.charge(uint64(128 + 3*16 + len(path) + len(real))) {
					return nil, m.err
				}
				aliases[filepath.Base(real)] = append(aliases[filepath.Base(real)], path)
			}
			child.close()
			if child != nil && child.err != nil {
				return nil, child.err
			}
		}
	}
	var out []BlockDevice
	for _, entry := range names {
		child := m.child()
		device, include, err := discoverDevice(p, entry.Name(), mounted, aliases, child)
		if err == nil && include && !m.chargeDevice(device) {
			err = m.err
		}
		child.close()
		if err == nil && child != nil {
			err = child.err
		}
		if err != nil {
			return nil, err
		}
		if include {
			out = append(out, device)
		}
	}
	if err := m.check(); err != nil {
		return nil, err
	}
	sortDevices(out)
	return out, nil
}
func discoverDevice(p linuxDevicePaths, name string, mounted map[string]bool, aliases map[string][]string, m *discoveryMemory) (BlockDevice, bool, error) {
	base := discoveryJoin(m, p.sys, name)
	if readTrim(discoveryJoin(m, base, "ro"), m) == "1" || blockedDevice(p, name, mounted, map[string]bool{}, m) {
		return BlockDevice{}, false, nil
	}
	sector, e := strconv.ParseUint(readTrim(discoveryJoin(m, base, "size"), m), 10, 64)
	if e != nil || sector == 0 || sector > ^uint64(0)/512 {
		return BlockDevice{}, false, nil
	}
	path := discoveryJoin(m, p.dev, name)
	if _, e = os.Stat(path); e != nil {
		return BlockDevice{}, false, nil
	}
	if !probeUnclaimed(path) {
		return BlockDevice{}, false, nil
	}
	kind := "disk"
	if readTrim(discoveryJoin(m, base, "partition"), m) != "" {
		kind = "partition"
	}
	if strings.HasPrefix(name, "dm-") {
		kind = "device-mapper"
		if strings.HasPrefix(readTrim(discoveryJoin(m, base, "dm/uuid"), m), "LVM-") {
			kind = "lvm"
		}
	}
	if strings.HasPrefix(name, "loop") || strings.HasPrefix(name, "md") {
		kind = "block"
	}
	class, detected := rotationalClass(p.sys, name, map[string]bool{}, m)
	a := aliases[name]
	sort.Strings(a)
	if len(a) > 0 {
		if !m.charge(uint64(3*16 + len(path))) {
			return BlockDevice{}, false, m.err
		}
		a = append(a, path)
		path = a[0]
		a = a[1:]
	}
	return BlockDevice{Path: path, SizeBytes: sector * 512, Type: kind, Class: class, ClassDetected: detected, Aliases: a}, true, nil
}
func rotationalClass(sys, name string, seen map[string]bool, memory ...*discoveryMemory) (string, bool) {
	m := firstDiscoveryMemory(memory)
	if seen[name] {
		return "hdd", false
	}
	if !m.charge(uint64(128 + len(name))) {
		return "hdd", false
	}
	seen[name] = true
	defer delete(seen, name)
	base := discoveryJoin(m, sys, name)
	switch readTrim(discoveryJoin(m, base, "queue/rotational"), m) {
	case "0":
		return "ssd", true
	case "1":
		return "hdd", true
	}
	if readTrim(discoveryJoin(m, base, "partition"), m) != "" {
		real, e := discoveryEvalSymlinks(base, m)
		if e == nil {
			parent := filepath.Base(filepath.Dir(real))
			if parent != name {
				if c, ok := rotationalClass(sys, parent, seen, m); ok {
					return c, true
				}
			}
		}
	}
	slaves, e := discoveryReadDir(discoveryJoin(m, base, "slaves"), m)
	if e == nil && len(slaves) > 0 {
		allSSD := true
		for _, s := range slaves {
			c, ok := rotationalClass(sys, s.Name(), seen, m)
			if !ok {
				return "hdd", false
			}
			if c != "ssd" {
				allSSD = false
			}
		}
		if allSSD {
			return "ssd", true
		}
		return "hdd", true
	}
	return "hdd", false
}
func listSystemDevices() ([]BlockDevice, error) { return availableDevicePaths(systemDevicePaths()) }
func listSystemDevicesMemory(m *discoveryMemory) ([]BlockDevice, error) {
	return availableDevicePaths(systemDevicePaths(), m)
}
func probeUnclaimed(path string) bool {
	f, e := os.OpenFile(path, os.O_RDWR|syscall.O_NONBLOCK, 0)
	if e != nil {
		return false
	}
	defer f.Close()
	if e = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		return false
	}
	return syscall.Flock(int(f.Fd()), syscall.LOCK_UN) == nil
}
func checkDeviceAvailable(f *os.File) error {
	st, e := f.Stat()
	if e != nil {
		return e
	}
	if st.Mode().IsRegular() {
		if backingFileMounted(f.Name()) {
			return ErrBusy
		}
		return nil
	}
	id, e := deviceID(f.Name())
	if e != nil {
		return e
	}
	p := systemDevicePaths()
	ids, e := mountIDs(p.mountinfo)
	if e != nil {
		return e
	}
	for k := range activeSwapIDs(p.swaps) {
		ids[k] = true
	}
	real, e := filepath.EvalSymlinks(filepath.Join("/sys/dev/block", id))
	if e != nil {
		return e
	}
	if blockedDevice(p, filepath.Base(real), ids, map[string]bool{}) {
		return ErrBusy
	}
	return nil
}

// backingFileMounted also rejects active swap files and files claimed by a
// configured loop device, even when no filesystem is currently mounted on it.
func backingFileMounted(path string) bool { return backingFileMountedMemory(path, nil) }
func backingFileMountedMemory(path string, m *discoveryMemory) bool {
	p := systemDevicePaths()
	st, e := os.Stat(path)
	if e != nil {
		return true
	}
	claimed := false
	first := true
	err := discoveryLines(p.swaps, m, func(line string) error {
		if first {
			first = false
			return nil
		}
		fields, n := discoveryFields(line)
		if n > 0 {
			other, e := os.Stat(fields[0])
			if e == nil && os.SameFile(st, other) {
				claimed = true
			}
		}
		return nil
	})
	if err != nil || claimed {
		return true
	}
	names, e := discoveryReadDir(p.sys, m)
	if e != nil {
		return true
	}
	for _, n := range names {
		if !strings.HasPrefix(n.Name(), "loop") {
			continue
		}
		file := readTrim(discoveryJoin(m, p.sys, n.Name(), "loop/backing_file"), m)
		if file == "" {
			continue
		}
		other, e := os.Stat(file)
		if e == nil && os.SameFile(st, other) {
			return true
		}
	}
	return false
}

// Resolve one component at a time: os.Readlink/EvalSymlinks otherwise grow
// hidden buffers before the request can admit their variable allocation.
func discoveryEvalSymlinks(path string, m *discoveryMemory) (string, error) {
	if m == nil || m.reserve == nil {
		return filepath.EvalSymlinks(path)
	}
	if !m.charge(uint64(len(path)*2 + strings.Count(path, string(filepath.Separator))*16 + 64)) {
		return "", m.err
	}
	current := string(filepath.Separator)
	pending := strings.Split(filepath.Clean(path), string(filepath.Separator))
	links := 0
	for len(pending) > 0 {
		if err := m.check(); err != nil {
			return "", err
		}
		part := pending[0]
		pending = pending[1:]
		if part == "" || part == "." {
			continue
		}
		if part == ".." {
			current = filepath.Dir(current)
			continue
		}
		next := discoveryJoin(m, current, part)
		if m.err != nil {
			return "", m.err
		}
		st, err := os.Lstat(next)
		if err != nil {
			return "", err
		}
		if st.Mode()&os.ModeSymlink == 0 {
			current = next
			continue
		}
		links++
		if links > 40 {
			return "", syscall.ELOOP
		}
		release, err := m.temporary(4096 + 128)
		if err != nil {
			return "", err
		}
		buffer := make([]byte, 4096)
		n, err := syscall.Readlink(next, buffer)
		if err != nil {
			release()
			return "", err
		}
		if n == len(buffer) {
			release()
			return "", syscall.ENAMETOOLONG
		}
		if !m.charge(uint64(n + 3*(bytes.Count(buffer[:n], []byte{byte(filepath.Separator)})+len(pending)+1)*16 + 128)) {
			release()
			return "", m.err
		}
		target := string(buffer[:n])
		release()
		components := strings.Split(target, string(filepath.Separator))
		pending = append(components, pending...)
		if filepath.IsAbs(target) {
			current = string(filepath.Separator)
		}
	}
	return filepath.Clean(current), nil
}
