/* SPDX-License-Identifier: GPL-3.0-only */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define CHECK(expr) do { if (!(expr)) { perror(#expr); exit(1); } } while (0)
#define FILE_PATH "/kstqr/direct-bench"
static unsigned char pattern[1 << 20], actual[sizeof(pattern)];

static double now(void)
{
	struct timespec ts;
	CHECK(!clock_gettime(CLOCK_MONOTONIC, &ts));
	return ts.tv_sec + ts.tv_nsec / 1e9;
}

/* Vary every page by file offset, without generating random data in the
 * timed loop. Repeat the same sequence on a fresh mount for verification. */
static void stamp(unsigned mib)
{
	for (unsigned i = 0; i < sizeof(pattern); i += 4096) {
		unsigned page = mib * 256 + i / 4096;
		memcpy(pattern + i, &page, sizeof(page));
	}
}

int main(int argc, char **argv)
{
	if (argc != 3)
		return 2;
	char *end;
	unsigned long mib = strtoul(argv[1], &end, 10);
	if (*end || !mib || mib > 102400)
		return 2;
	int verify = !strcmp(argv[2], "verify");
	int data = !strcmp(argv[2], "fdatasync");
	if (!verify && !data && strcmp(argv[2], "fsync"))
		return 2;

	unsigned seed = 42;
	for (unsigned i = 0; i < sizeof(pattern); i++) {
		seed = seed * 1664525 + 1013904223;
		pattern[i] = seed >> 24;
	}
	int fd = open(FILE_PATH, verify ? O_RDONLY : O_WRONLY | O_CREAT | O_EXCL, 0600);
	CHECK(fd >= 0);
	double start = now();
	for (unsigned i = 0; i < mib; i++) {
		if (i && i % 4096 == 0)
			fprintf(stderr, "DIRECT_PROGRESS phase=%s mib=%u elapsed_s=%.3f\n",
				verify ? "verify" : "write", i, now() - start);
		stamp(i);
		size_t done = 0;
		while (done < sizeof(pattern)) {
			size_t left = sizeof(pattern) - done;
			ssize_t n = verify ? read(fd, actual + done, left)
					   : write(fd, pattern + done, left);
			if (n < 0 && errno == EINTR)
				continue;
			if (!n)
				errno = EIO;
			CHECK(n > 0);
			done += n;
		}
		if (verify && memcmp(actual, pattern, sizeof(pattern))) {
			fprintf(stderr, "mismatch at MiB %u\n", i);
			return 1;
		}
	}
	double written = now();
	if (verify) {
		CHECK(read(fd, actual, 1) == 0);
		CHECK(!close(fd));
		return 0;
	}
	CHECK(!(data ? fdatasync(fd) : fsync(fd)));
	double synced = now();
	CHECK(!close(fd));
	printf("DIRECT_RESULT mib=%lu mode=%s write_s=%.6f sync_s=%.6f "
	       "total_s=%.6f synced_MiB_s=%.3f close_s=%.6f\n",
	       mib, argv[2], written - start, synced - written, synced - start,
	       mib / (synced - start), now() - synced);
	return 0;
}
