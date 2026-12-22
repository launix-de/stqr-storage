// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package server

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

func localMedium(path string) string {
	info, err := os.Stat(path)
	if err != nil {
		return ""
	}
	st := info.Sys().(*syscall.Stat_t)
	dev := uint64(st.Dev)
	if info.Mode()&os.ModeDevice != 0 {
		dev = uint64(st.Rdev)
	}
	major := ((dev >> 8) & 0xfff) | ((dev >> 32) & 0xfffff000)
	minor := (dev & 0xff) | ((dev >> 12) & 0xffffff00)
	return backingMedium(fmt.Sprintf("/sys/dev/block/%d:%d", major, minor), 8)
}

// Follow single-device mapper stacks and fold partitions onto their disk.
// Ambiguous RAID fanout or unavailable sysfs gives no independence evidence.
func backingMedium(path string, depth int) string {
	if depth == 0 {
		return ""
	}
	base, err := filepath.EvalSymlinks(path)
	if err != nil {
		return ""
	}
	if _, err = os.Stat(filepath.Join(base, "partition")); err == nil {
		base = filepath.Dir(base)
	}
	dir := filepath.Join(base, "slaves")
	f, err := os.Open(dir)
	if err != nil {
		return ""
	}
	defer f.Close()
	names, err := f.Readdirnames(2)
	if len(names) == 0 && err == io.EOF {
		return base
	}
	if len(names) != 1 || err != nil {
		return ""
	}
	return backingMedium(filepath.Join(dir, names[0]), depth-1)
}
