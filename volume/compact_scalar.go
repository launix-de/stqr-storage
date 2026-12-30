// SPDX-License-Identifier: GPL-3.0-only
//go:build (!amd64 && !arm64) || purego

package volume

const useCompactSIMD = false

func compactRank(*[224]byte, uint64) int  { panic("unreachable SIMD rank") }
func adjacentExceptions(*[34]byte) uint32 { panic("unreachable SIMD validation") }
