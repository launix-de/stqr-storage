// SPDX-License-Identifier: GPL-3.0-only
//go:build !amd64 || purego || race

package wsframe

const vector = false

func maskBlocks(dst, src *byte, n int, word uint64) { panic("unreachable") }
