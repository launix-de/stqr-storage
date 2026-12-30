// SPDX-License-Identifier: GPL-3.0-only
//go:build !amd64 || purego

package rangepool

func swap(l *lane, s *extent, old, next extent) bool { return fallback(l, s, old, next) }
