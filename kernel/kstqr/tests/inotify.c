// SPDX-License-Identifier: GPL-3.0-only
#define _GNU_SOURCE
#include <dirent.h>
#include <fcntl.h>
#include <poll.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/inotify.h>
#include <sys/stat.h>
#include <unistd.h>

#define CHECK(expr) do { if (!(expr)) { perror(#expr); exit(1); } } while (0)

static void write_file(const char *path, char c)
{
	int fd = open(path, O_WRONLY | O_CREAT, 0644);
	CHECK(fd >= 0);
	CHECK(write(fd, &c, 1) == 1);
	CHECK(close(fd) == 0);
}

/* Read every event in the batch, including a MOVED_TO queued with MOVED_FROM. */
static void expect_events(int fd, int wd, uint32_t mask, const char *name)
{
	printf("KSTQR_INOTIFY_WAIT_%s mask=%x name=%s\n",
	       mask & IN_ATTRIB ? "ATTRIB" : mask & IN_MOVE ? "MOVE" :
	       mask & IN_CREATE ? "CREATE" : mask & IN_DELETE ? "DELETE" : "MODIFY",
	       mask, name ? name : "(inode)");
	struct pollfd p = {.fd = fd, .events = POLLIN};
	char buf[4096] __attribute__((aligned(__alignof__(struct inotify_event))));
	uint32_t cookie = 0;
	while (mask) {
		CHECK(poll(&p, 1, 5000) == 1);
		ssize_t n = read(fd, buf, sizeof(buf));
		CHECK(n > 0);
		for (ssize_t off = 0; off < n;) {
			struct inotify_event *e = (void *)(buf + off);
			printf("watch=%d mask=%x name=%s\n", e->wd, e->mask, e->len ? e->name : "");
			CHECK(e->wd == wd && (mask & e->mask));
			if (e->mask & IN_MOVED_FROM) {
				CHECK(e->cookie && e->len && !strcmp(e->name, "temp"));
				cookie = e->cookie;
			} else if (name) {
				CHECK(e->len && !strcmp(e->name, name));
			}
			if (e->mask & IN_MOVED_TO)
				CHECK(cookie && e->cookie == cookie);
			mask &= ~e->mask;
			off += sizeof(*e) + e->len;
		}
	}
}

int main(void)
{
	setbuf(stdout, NULL);
	int local = inotify_init1(IN_NONBLOCK);
	int remote = inotify_init1(IN_NONBLOCK);
	CHECK(local >= 0 && remote >= 0);
	int a = inotify_add_watch(local, "/mnt/document", IN_MODIFY);
	int b = inotify_add_watch(remote, "/other/document", IN_MODIFY | IN_ATTRIB);
	CHECK(a > 0 && b > 0);
	for (char value = 'a'; value <= 'b'; value++) {
		write_file("/mnt/document", value);
		expect_events(local, a, IN_MODIFY, NULL);
		expect_events(remote, b, IN_MODIFY, NULL);
		struct pollfd p = {.fd = local, .events = POLLIN};
		CHECK(poll(&p, 1, 200) == 0);
	}
	/* The original writer now receives an edit without a fresh lookup. */
	write_file("/other/document", 'c');
	expect_events(remote, b, IN_MODIFY, NULL);
	expect_events(local, a, IN_MODIFY, NULL);
	CHECK(chmod("/mnt/document", 0600) == 0);
	expect_events(remote, b, IN_ATTRIB, NULL);
	CHECK(close(remote) == 0);
	remote = inotify_init1(IN_NONBLOCK);
	CHECK(remote >= 0);
	DIR *dir = opendir("/other");
	CHECK(dir);
	while (readdir(dir)) {}
	CHECK(closedir(dir) == 0);
	int d = inotify_add_watch(remote, "/other", IN_CREATE | IN_DELETE | IN_MOVE | IN_MODIFY);
	CHECK(d > 0);
	write_file("/mnt/document", 'd');
	expect_events(remote, d, IN_MODIFY, "document");
	write_file("/mnt/temp", 'z');
	expect_events(remote, d, IN_CREATE, "temp");
	CHECK(rename("/mnt/temp", "/mnt/document") == 0);
	expect_events(remote, d, IN_MOVE, "document");
	CHECK(unlink("/mnt/document") == 0);
	expect_events(remote, d, IN_DELETE, "document");
	close(remote);
	close(local);
	puts("KSTQR_INOTIFY_CROSS_MOUNT_PASS");
	return 0;
}
