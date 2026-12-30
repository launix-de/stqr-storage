// SPDX-License-Identifier: GPL-3.0-only
//go:build amd64 && !purego

package volume

import "golang.org/x/sys/cpu"

var useCompactSIMD = cpu.X86.HasAVX2 && cpu.X86.HasPOPCNT

//go:noescape
func compactRank(p *[224]byte, q uint64) int

//go:noescape
func adjacentExceptions(p *[34]byte) uint32
