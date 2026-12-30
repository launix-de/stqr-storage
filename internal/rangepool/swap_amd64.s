// SPDX-License-Identifier: GPL-3.0-only
//go:build amd64 && !purego

#include "textflag.h"

TEXT ·cas128(SB),NOSPLIT,$0-41
 MOVQ s+0(FP), DI
 MOVQ off+8(FP), AX
 MOVQ n+16(FP), DX
 MOVQ start+24(FP), BX
 MOVQ length+32(FP), CX
 LOCK
 CMPXCHG16B (DI)
 SETEQ ret+40(FP)
 RET
