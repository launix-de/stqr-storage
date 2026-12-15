/* SPDX-License-Identifier: GPL-3.0-only */
#define _GNU_SOURCE
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <unistd.h>

#define CHECK(expr) do { if (!(expr)) { \
    fprintf(stderr, "damaged metadata line %d: %s errno=%d\n", __LINE__, #expr, errno); \
    exit(1); } } while (0)

static int damaged(void)
{
    return errno == EIO || errno == EUCLEAN || errno == EBADMSG;
}

int main(void)
{
    struct stat st;
    char buf[4096];
    alarm(30);
    CHECK(stat("/mnt/broken-inode", &st) < 0 && damaged());
    CHECK(stat("/mnt/broken-directory/child", &st) < 0 && damaged());
    int dir = open("/mnt/broken-directory", O_DIRECTORY | O_RDONLY);
    CHECK(dir >= 0);
    /* A first short read can return the synthetic dot entries. */
    ssize_t n = getdents64(dir, buf, sizeof(buf));
    if (n == 48)
        n = getdents64(dir, buf, sizeof(buf));
    CHECK(n < 0 && damaged());
    CHECK(!close(dir));
    int fd = open("/mnt/broken-index", O_RDONLY);
    CHECK(fd >= 0);
    CHECK(read(fd, buf, sizeof(buf)) < 0 && damaged());
    CHECK(!close(fd));
    CHECK(!stat("/mnt/go.txt", &st) && st.st_size > 0);
    puts("KSTQR_DAMAGED_METADATA_PASS");
    return 0;
}
