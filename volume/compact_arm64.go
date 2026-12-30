// SPDX-License-Identifier: GPL-3.0-only
//go:build arm64 && !purego

package volume

const useCompactSIMD = true

//go:noescape
func compactRank(p *[224]byte, q uint64) int

//go:noescape
func adjacentExceptions(p *[34]byte) uint32
