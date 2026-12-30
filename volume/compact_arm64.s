// SPDX-License-Identifier: GPL-3.0-only
//go:build arm64 && !purego

#include "textflag.h"

// Go's assembler lacks signed vector CMGT. Each true lane contributes -1.
// CMGT Vn.8H, V0.8H, Vn.8H
#define BELOW(n) WORD $(0x4e603400 | ((n)<<16) | (n))

// Count all 112 heads below the probe, including no padding even for 0xffff.
TEXT ·compactRank(SB),NOSPLIT,$0-24
	MOVD p+0(FP), R0
	MOVD q+8(FP), R1
	EOR $0x8000, R1
	VDUP R1, V0.H8

	VLD1.P 64(R0), [V1.H8, V2.H8, V3.H8, V4.H8]
	VLD1.P 64(R0), [V5.H8, V6.H8, V7.H8, V8.H8]
	BELOW(1)
	BELOW(2)
	BELOW(3)
	BELOW(4)
	VLD1.P 64(R0), [V9.H8, V10.H8, V11.H8, V12.H8]
	BELOW(5)
	BELOW(6)
	BELOW(7)
	BELOW(8)
	VLD1 (R0), [V13.H8, V14.H8]

	VADD V1.H8, V2.H8, V1.H8
	VADD V3.H8, V4.H8, V3.H8
	VADD V5.H8, V6.H8, V5.H8
	VADD V7.H8, V8.H8, V7.H8
	BELOW(9)
	BELOW(10)
	BELOW(11)
	BELOW(12)
	BELOW(13)
	BELOW(14)

	VADD V1.H8, V3.H8, V1.H8
	VADD V5.H8, V7.H8, V5.H8
	VADD V9.H8, V10.H8, V9.H8
	VADD V11.H8, V12.H8, V11.H8
	VADD V13.H8, V14.H8, V13.H8
	VADD V1.H8, V5.H8, V1.H8
	VADD V9.H8, V11.H8, V9.H8
	VADD V1.H8, V13.H8, V1.H8
	VADD V1.H8, V9.H8, V1.H8
	VADDV V1.H8, V1
	VMOV V1.H[0], R1
	NEG R1, R1
	MOVHU R1, R1
	MOVD R1, ret+16(FP)
	RET

// Each non-increasing pair sets bit 2*i, matching the byte offsets used
// by validCompact. The overlapping loads cover exactly 17 adjacent heads.
DATA weights<>+0(SB)/8, $0x0040001000040001
DATA weights<>+8(SB)/8, $0x4000100004000100
GLOBL weights<>(SB), RODATA|NOPTR, $16

TEXT ·adjacentExceptions(SB),NOSPLIT,$0-12
	MOVD p+0(FP), R0
	MOVD $weights<>(SB), R1
	VLD1 (R0), [V0.H8, V1.H8]
	ADD $2, R0
	VLD1 (R0), [V2.H8, V3.H8]
	VLD1 (R1), [V4.H8]
	WORD $0x4e623c00 // CMGE V0.8H, V0.8H, V2.8H
	WORD $0x4e633c21 // CMGE V1.8H, V1.8H, V3.8H
	VAND V4.B16, V0.B16, V0.B16
	VAND V4.B16, V1.B16, V1.B16
	VADDV V0.H8, V0
	VADDV V1.H8, V1
	VMOV V0.H[0], R0
	VMOV V1.H[0], R1
	ORR R1<<16, R0
	MOVW R0, ret+8(FP)
	RET
