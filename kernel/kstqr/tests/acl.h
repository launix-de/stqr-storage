/* SPDX-License-Identifier: GPL-3.0-only */
#include <linux/posix_acl.h>
#include <linux/posix_acl_xattr.h>
#include <sys/wait.h>
#include "subscription_wait.h"

static void named_user_access(int allowed)
{
    int status;
    pid_t pid = fork();
    CHECK(pid >= 0);
    if (!pid) {
        CHECK(!chdir("/mnt/acl"));
        CHECK(!setgid(12345) && !setuid(12345));
        int fd = open("file", O_RDONLY);
        CHECK(allowed ? fd >= 0 : (fd < 0 && errno == EACCES));
        CHECK(open("file", O_WRONLY) < 0 && errno == EACCES);
        _exit(0);
    }
    CHECK(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && !WEXITSTATUS(status));
}

static void test_acl(int second_mount)
{
    /* Linux x86 xattr ABI, equivalent to u::rwx,u:12345:r--,g::---,m::rwx,o::---. */
    const char *access = "system.posix_acl_access", *def = "system.posix_acl_default";
    struct acl_data {
        struct posix_acl_xattr_header header;
        struct posix_acl_xattr_entry entries[5];
    } acl = {{POSIX_ACL_XATTR_VERSION}, {
        {ACL_USER_OBJ, 7, -1}, {ACL_USER, 4, 12345}, {ACL_GROUP_OBJ, 0, -1},
        {ACL_MASK, 7, -1}, {ACL_OTHER, 0, -1}
    }}, got;
    struct stat st;
    mode_t mask = umask(0077);

    CHECK(!mkdir("/mnt/acl", 0777));
    CHECK(!stat("/mnt/acl", &st) && (st.st_mode & 0777) == 0700);
    CHECK(!chmod("/mnt/acl", 0755));
    CHECK(!setxattr("/mnt/acl", def, &acl, sizeof(acl), 0));
    CHECK(!mkdir("/mnt/acl/sub", 0777));
    CHECK(getxattr("/mnt/acl/sub", def, &got, sizeof(got)) == sizeof(got));
    CHECK(!memcmp(&acl, &got, sizeof(got)));
    int fd = open("/mnt/acl/file", O_CREAT | O_EXCL | O_RDWR, 0640);
    CHECK(fd >= 0 && !close(fd));
    umask(mask);
    CHECK(!stat("/mnt/acl/file", &st) && (st.st_mode & 0777) == 0640);
    CHECK(getxattr("/mnt/acl/file", access, &got, sizeof(got)) == sizeof(got));
    CHECK(got.entries[3].e_perm == 4);
    named_user_access(1);
    CHECK(!chmod("/mnt/acl/file", 0600));
    CHECK(getxattr("/mnt/acl/file", access, &got, sizeof(got)) == sizeof(got));
    CHECK(got.entries[3].e_perm == 0 && got.entries[1].e_perm == 4);
    named_user_access(0);
    CHECK(!setxattr("/mnt/acl/file", access, &acl, sizeof(acl), 0));
    CHECK(!stat("/mnt/acl/file", &st) && (st.st_mode & 0777) == 0770);
    named_user_access(1);
    if (second_mount) {
        /* Change only the named grant. The group mask and mode stay unchanged. */
        int other = test_open_eventually("/other/acl/file", O_RDONLY);
        CHECK(other >= 0);
        acl.entries[1].e_perm = 0;
        CHECK(!fsetxattr(other, access, &acl, sizeof(acl), 0));
        CHECK(!close(other));
        double end = test_monotonic() + 2;
        do {
            CHECK(getxattr("/mnt/acl/file", access, &got, sizeof(got)) == sizeof(got));
            if (!got.entries[1].e_perm)
                break;
            usleep(1000);
        } while (test_monotonic() < end);
        CHECK(!got.entries[1].e_perm);
        named_user_access(0);
    }
    CHECK(!removexattr("/mnt/acl/file", access));
    CHECK(getxattr("/mnt/acl/file", access, &got, sizeof(got)) < 0 && errno == ENODATA);
    CHECK(setxattr("/mnt/acl/file", def, &acl, sizeof(acl), 0) < 0);
    CHECK(!removexattr("/mnt/acl", def));
    CHECK(!unlink("/mnt/acl/file"));
    CHECK(!rmdir("/mnt/acl/sub"));
    CHECK(!rmdir("/mnt/acl"));
}
