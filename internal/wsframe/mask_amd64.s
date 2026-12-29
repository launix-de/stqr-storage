// SPDX-License-Identifier: GPL-3.0-only
//go:build amd64 && !purego && !race

#include "textflag.h"

// n is a positive multiple of 32. No overread across a slice boundary.
TEXT ·maskBlocks(SB), NOSPLIT, $0-32
 MOVQ dst+0(FP), DI
 MOVQ src+8(FP), SI
 MOVQ n+16(FP), CX
 VPBROADCASTQ word+24(FP), Y0
loop:
 VPXOR (SI), Y0, Y1
 VMOVDQU Y1, (DI)
 ADDQ $32, SI
 ADDQ $32, DI
 SUBQ $32, CX
 JNZ loop
 VZEROUPPER
 RET
