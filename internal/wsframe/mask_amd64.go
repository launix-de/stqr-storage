// SPDX-License-Identifier: GPL-3.0-only
//go:build amd64 && !purego && !race

package wsframe

import "golang.org/x/sys/cpu"

var vector = cpu.X86.HasAVX2

//go:noescape
func maskBlocks(dst, src *byte, n int, word uint64)
