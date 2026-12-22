// SPDX-License-Identifier: GPL-3.0-only
//go:build !linux

package server

func localMedium(string) string { return "" }
