// SPDX-License-Identifier: GPL-3.0-only
#define _GNU_SOURCE
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#define CHECK(x)                                                                                   \
    do {                                                                                           \
        if (!(x)) {                                                                                \
            fprintf(stderr, "fslog:%d %s: %s\n", __LINE__, #x, strerror(errno));                   \
            exit(1);                                                                               \
        }                                                                                          \
    } while (0)
static void path(char *out, const char *dir, const char *name)
{
    CHECK(snprintf(out, 512, "%s/%s", dir, name) < 512);
}
int main(int argc, char **argv)
{
    char p[512], q[512], buf[32] = {0};
    int fd, other;
    struct stat st;
    DIR *dir;
    struct dirent *entry;
    int found = 0;
    CHECK(argc == 3);
    path(p, argv[1], "native.log");
    fd = open(p, O_CREAT | O_EXCL | O_RDWR, 0600);
    CHECK(fd >= 0);
    CHECK(write(fd, "first", 5) == 5);
    CHECK(pread(fd, buf, 5, 0) == 5 && !memcmp(buf, "first", 5));
    CHECK(pwrite(fd, "X", 1, 1) == 1);
    CHECK(ftruncate(fd, 3) == 0);
    CHECK(lseek(fd, 100, SEEK_SET) == 100);
    CHECK(read(fd, buf, 1) == 0);
    CHECK(fsync(fd) == 0);
    CHECK(close(fd) == 0);
    path(q, argv[2], "native.log");
    CHECK(stat(q, &st) == 0 && st.st_size == 3);
    other = open(q, O_RDWR);
    CHECK(other >= 0);
    errno = 0;
    CHECK(read(other, buf, 1) == -1 && errno == EACCES);
    CHECK(pwrite(other, "bad", 3, 0) == -1);
    CHECK(ftruncate(other, 0) == -1);
    CHECK(close(other) == 0);
    other = open(q, O_WRONLY | O_APPEND);
    CHECK(other >= 0);
    CHECK(write(other, "end", 3) == 3);
    CHECK(close(other) == 0);
    fd = open(p, O_RDONLY);
    CHECK(fd >= 0);
    CHECK(read(fd, buf, sizeof(buf)) == 6 && !memcmp(buf, "fXrend", 6));
    CHECK(close(fd) == 0);
    /* Parallel syscalls share one receiver; APPEND placement is server atomic. */
    for (int writer = 0; writer < 8; writer++) {
        pid_t pid = fork();
        CHECK(pid >= 0);
        if (!pid) {
            int appendfd = open(q, O_WRONLY | O_APPEND);
            char digit = (char)('0' + writer);
            CHECK(appendfd >= 0);
            CHECK(write(appendfd, &digit, 1) == 1);
            CHECK(close(appendfd) == 0);
            _exit(0);
        }
    }
    for (int writer = 0; writer < 8; writer++) {
        int status;
        CHECK(wait(&status) > 0);
        CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
    fd = open(p, O_RDONLY);
    CHECK(fd >= 0);
    CHECK(read(fd, buf, sizeof(buf)) == 14 && !memcmp(buf, "fXrend", 6));
    CHECK(close(fd) == 0);
    {
        unsigned seen = 0;
        for (int at = 6; at < 14; at++) {
            CHECK(buf[at] >= '0' && buf[at] <= '7');
            unsigned bit = 1U << (buf[at] - '0');
            CHECK(!(seen & bit));
            seen |= bit;
        }
        CHECK(seen == 255);
    }
    CHECK(open(q, O_WRONLY | O_TRUNC) == -1);
    path(q, argv[2], "empty.log");
    fd = open(q, O_CREAT | O_EXCL | O_RDWR, 0600);
    CHECK(fd >= 0);
    CHECK(close(fd) == 0);
    fd = open(q, O_RDWR | O_TRUNC);
    CHECK(fd >= 0);
    CHECK(close(fd) == 0);
    fd = open(q, O_WRONLY);
    CHECK(fd >= 0);
    CHECK(pwrite(fd, "a", 1, 0) == 1);
    CHECK(pwrite(fd, "b", 1, 0) == -1);
    CHECK(pwrite(fd, "b", 1, 1) == 1);
    CHECK(close(fd) == 0);
    dir = opendir(argv[2]);
    CHECK(dir);
    while ((entry = readdir(dir)))
        if (!strcmp(entry->d_name, "native.log"))
            found = 1;
    CHECK(closedir(dir) == 0);
    CHECK(found);
    path(p, argv[1], "12345678901234567890123456789012");
    fd = open(p, O_CREAT | O_EXCL | O_WRONLY, 0600);
    CHECK(fd >= 0);
    CHECK(close(fd) == 0);
    path(p, argv[1], "123456789012345678901234567890123");
    errno = 0;
    CHECK(open(p, O_CREAT | O_WRONLY, 0600) == -1 && errno == ENAMETOOLONG);
    puts("KSTQR_FSLOG_PASS");
    return 0;
}
