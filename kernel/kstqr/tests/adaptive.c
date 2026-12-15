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

static unsigned long available_kib(void)
{
	FILE *fp = fopen("/proc/meminfo", "r");
	char line[128];
	unsigned long available = 0;
	CHECK(fp);
	while (fgets(line, sizeof(line), fp))
		if (sscanf(line, "MemAvailable: %lu", &available) == 1)
			break;
	CHECK(!fclose(fp) && available);
	return available;
}

static size_t cache_usage(size_t *budget)
{
	FILE *fp = fopen("/proc/self/mountstats", "r");
	char line[1024];
	size_t used = 0;
	CHECK(fp);
	while (fgets(line, sizeof(line), fp))
		if (sscanf(line, " stqr_cache: budget=%zu charged=%zu", budget, &used) == 2)
			break;
	CHECK(!fclose(fp) && used);
	return used;
}

/* A cached mapping and buffered descriptor must converge on the short
 * final page after another mount changes and truncates the file. */
static void remote_eof(void)
{
	int reader = open("/mnt/bench-000.php", O_RDONLY);
	int writer = open("/fresh/bench-000.php", O_RDWR);
	char data[PAGE];
	CHECK(reader >= 0 && writer >= 0);
	volatile char *map = mmap(NULL, PAGE, PROT_READ, MAP_SHARED, reader, 0);
	CHECK(map != MAP_FAILED && map[0] == 'x' && map[PAGE-1] == 'x');
	CHECK(pwrite(writer, "new", 3, 0) == 3);
	CHECK(!ftruncate(writer, 3) && !fsync(writer));
	ssize_t n = 0;
	for (unsigned i = 0; i < 200; i++) {
		n = pread(reader, data, sizeof(data), 0);
		CHECK(n >= 0);
		if (n == 3 && !memcmp(data, "new", 3) && map[0] == 'n' && !map[3])
			break;
		usleep(10000);
	}
	CHECK(n == 3 && !memcmp(data, "new", 3));
	CHECK(pread(reader, data, sizeof(data), 3) == 0);
	CHECK(map[0] == 'n' && !map[3] && !map[PAGE-1]);
	CHECK(!munmap((void *)map, PAGE));
	CHECK(!close(reader) && !close(writer));
}

/* This runs only inside the disposable 1 GiB guest. Stop well above OOM. */
static void pressure(void)
{
	size_t budget, used = cache_usage(&budget);
	CHECK(budget > (8U << 20) && used > (8U << 20));
	size_t step = 4U << 20, limit = 896U << 20;
	unsigned char *memory = mmap(NULL, limit, PROT_READ | PROT_WRITE,
				     MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
	CHECK(memory != MAP_FAILED);
	for (size_t off = 0; off < limit && available_kib() > 92160; off += step)
		memset(memory + off, 1, step);
	/* Both an evicted entry and a recently accessed entry must refresh. */
	for (unsigned i = 0; i < 80 && cache_usage(&budget) >= used; i++)
		usleep(50000);
	CHECK(cache_usage(&budget) < used);
	CHECK(!setxattr("/fresh/meta-000", "user.payload", "new", 3, 0));
	CHECK(!setxattr("/fresh/meta-159", "user.payload", "new", 3, 0));
	for (unsigned i = 0; i < 120 && budget > (1U << 20); i++) {
		usleep(50000);
		used = cache_usage(&budget);
	}
	CHECK(budget == (1U << 20) && used <= budget);
	printf("KSTQR_RECLAIM budget=%zu charged=%zu available_kib=%lu\n", budget, used, available_kib());
	remote_eof();
	CHECK(!munmap(memory, limit));
	const char *paths[] = {"/mnt/meta-000", "/mnt/meta-159", "/other/meta-000", "/other/meta-159"};
	for (unsigned i = 0; i < 4; i++) {
		char data[61440];
		ssize_t n = getxattr(paths[i], "user.payload", data, sizeof(data));
		CHECK(n == 3 && !memcmp(data, "new", 3));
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
	else if (!strcmp(argv[1], "pressure"))
		pressure();
	else
		read_pattern(argv[1]);
	return 0;
}
