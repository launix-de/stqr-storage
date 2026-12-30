// SPDX-License-Identifier: GPL-3.0-only
//go:build amd64 && !purego

package rangepool

import "golang.org/x/sys/cpu"

func swap(l *lane, s *extent, old, next extent) bool {
	if cpu.X86.HasCX16 {
		return cas128(s, old.off, old.n, next.off, next.n)
	}
	return fallback(l, s, old, next)
}

//go:noescape
func cas128(s *extent, off, n, start, length uint64) bool
