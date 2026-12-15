/* SPDX-License-Identifier: GPL-3.0-only */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/xattr.h>
#include <time.h>
#include <unistd.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr,"adaptive line %d: %s (%s)\n",__LINE__,#x,strerror(errno)); exit(1); } } while (0)
#define LENGTH (8U << 20)
#define PAGE 4096U

static double now(void)
{
	struct timespec t;
	CHECK(!clock_gettime(CLOCK_MONOTONIC, &t));
	return t.tv_sec + t.tv_nsec / 1e9;
}

static void metadata(void)
{
	char path[80], data[61440];
	for (unsigned pass = 0; pass < 3; pass++) {
		for (unsigned i = 0; i < 160; i++) {
			for (unsigned mount = 0; mount < 2; mount++) {
				snprintf(path, sizeof(path), "/%s/meta-%03u", mount ? "other" : "mnt", i);
				CHECK(getxattr(path, "user.payload", data, sizeof(data)) == sizeof(data));
				CHECK((unsigned char)data[0] == i && (unsigned char)data[sizeof(data)-1] == i);
			}
		}
		if (!pass)
			sleep(1);
	}
}

static void read_pattern(const char *mode)
{
	int fd = open("/mnt/bench-sequential", O_RDONLY);
	unsigned char data[PAGE], *map = NULL;
	int mapped = !strncmp(mode, "mmap", 4);
	unsigned count = strstr(mode, "sequential") ? LENGTH / PAGE : 64;
	CHECK(fd >= 0);
	CHECK(!posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED));
	if (mapped) {
		map = mmap(NULL, LENGTH, PROT_READ, MAP_PRIVATE, fd, 0);
		CHECK(map != MAP_FAILED);
	}
	double start = now();
	for (unsigned i = 0; i < count; i++) {
		unsigned page = count > 64 ? i : !strcmp(mode, "sparse") ? i * 32 : (i * 811 + 17) % (LENGTH / PAGE);
		if (mapped)
			memcpy(data, map + page * PAGE, PAGE);
		else
			CHECK(pread(fd, data, PAGE, page * PAGE) == PAGE);
		for (unsigned j = 0; j < PAGE; j++)
			CHECK(data[j] == 's');
	}
	printf("KSTQR_PATTERN %s bytes=%u seconds=%.6f\n", mode, count * PAGE, now() - start);
	if (mapped)
		CHECK(!munmap(map, LENGTH));
	CHECK(!close(fd));
}

int main(int argc, char **argv)
{
	CHECK(argc == 2);
	if (!strcmp(argv[1], "metadata"))
		metadata();
	else
		read_pattern(argv[1]);
	return 0;
}
