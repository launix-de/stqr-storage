/* SPDX-License-Identifier: GPL-3.0-only */
#ifndef KSTQR_FSLOG_CODEC_H
#define KSTQR_FSLOG_CODEC_H
#ifdef __KERNEL__
#include <linux/errno.h>
#include <linux/string.h>
#else
#include <stddef.h>
#include <errno.h>
#include <string.h>
#endif
/* Literal bytes, never hashes: the canonical object ID is the filename padded
 * with zeros. A full 32-byte name needs no terminator in the object ID. */
static int ks_log_encode(const char *name, size_t n, unsigned char id[32])
{
	size_t i;
	if (n > 32)
		return -ENAMETOOLONG;
	if (!n || (n == 1 && name[0] == '.') || (n == 2 && name[0] == '.' && name[1] == '.'))
		return -EINVAL;
	for (i = 0; i < n; i++)
		if (!name[i] || name[i] == '/')
			return -EINVAL;
	memset(id, 0, 32);
	memcpy(id, name, n);
	return 0;
}
static int ks_log_decode(const unsigned char id[32], char name[33])
{
	size_t n = 0, i;
	unsigned char check[32];
	while (n < 32 && id[n])
		n++;
	for (i = n; i < 32; i++)
		if (id[i])
			return -EINVAL;
	memcpy(name, id, n);
	name[n] = 0;
	return ks_log_encode(name, n, check) ? -EINVAL : (int)n;
}
#endif
