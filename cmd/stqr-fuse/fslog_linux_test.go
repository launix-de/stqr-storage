// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package main

import (
	"io"
	"testing"
)

func TestFSLogOptions(t *testing.T) {
	base := []string{"--uri=http://localhost:7419", "--username=logger", "--password-file=/run/secret"}
	for _, selector := range []string{"--bucket=logs", "--readonly-bucket=logs"} {
		args := append(append([]string{}, base...), "--format=fs-log", selector, "/mnt/logs")
		opt, err := parseOptions(args, io.Discard)
		if err != nil || opt.format != "fs-log" {
			t.Fatal(opt, err)
		}
	}
	for _, tail := range [][]string{
		{"--format=bogus", "--bucket=logs", "/mnt/logs"},
		{"--format=fs-log", "--bucket=logs", "--readonly-bucket=base", "/mnt/logs"},
		{"--format=fs-log", "--bucket=logs", "--fsck"},
		{"--format=fs-log", "--bucket=logs", "--export-tar=out.tar"},
	} {
		if _, err := parseOptions(append(append([]string{}, base...), tail...), io.Discard); err == nil {
			t.Fatal("invalid format combination accepted", tail)
		}
	}
	opt, err := parseOptions(append(append([]string{}, base...), "--bucket=regular", "/mnt/fs"), io.Discard)
	if err != nil || opt.format != "fs" {
		t.Fatal("normal filesystem default changed", opt, err)
	}
}
