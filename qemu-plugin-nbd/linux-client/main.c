/* SPDX-License-Identifier: GPL-3.0-only */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <endian.h>
#include <errno.h>
#include <fcntl.h>
#include <linux/nbd.h>
#include <linux/fs.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
static void fail(const char *what) {
  perror(what);
  exit(1);
}
#include "netlink.h"

static void readall(int fd, void *p, size_t n) {
  while (n) {
    ssize_t r = read(fd, p, n);
    if (r < 0 && errno == EINTR)
      continue;
    if (r <= 0) {
      errno = EIO;
      fail("NBD read");
    }
    p = (char *)p + r;
    n -= (size_t)r;
  }
}
static void writeall(int fd, const void *p, size_t n) {
  while (n) {
    ssize_t r = write(fd, p, n);
    if (r < 0 && errno == EINTR)
      continue;
    if (r <= 0)
      fail("NBD write");
    p = (const char *)p + r;
    n -= (size_t)r;
  }
}
static void usage(FILE *out) {
  fputs("stqr-nbd-client attaches a remote NBD disk to a Linux /dev/nbdN device.\n"
        "It connects to a TCP/IPv4 NBD server and requests its default export\n"
        "(the empty export name). The server must already be running.\n\n"
        "Usage:\n"
        "  stqr-nbd-client IPv4 PORT /dev/nbdN [--root-storage]\n"
        "  stqr-nbd-client -h | --help\n\n"
        "Arguments:\n"
        "  IPv4        Numeric IPv4 address of the NBD server\n"
        "  PORT        TCP port, from 1 to 65535\n"
        "  /dev/nbdN   Linux NBD device to attach, for example /dev/nbd0\n\n"
        "Options:\n"
        "  --root-storage  Let the kernel own the connection after setup. Use this\n"
        "                  for a root disk that must survive service restarts.\n"
        "  -h, --help      Show this help and exit.\n\n"
        "The export must be writable and its size must be nonzero and divisible\n"
        "by 4096. The command returns after the device reports that full size.\n"
        "Without --root-storage, a background process keeps the connection\n"
        "active and releases the temporary initramfs. --root-storage requires\n"
        "kernel NBD Generic Netlink support. This client uses plain TCP.\n\n"
        "Examples:\n"
        "  stqr-nbd-client 192.168.1.50 10809 /dev/nbd0\n"
        "  stqr-nbd-client 10.0.0.10 10809 /dev/nbd0 --root-storage\n\n"
        "stqr-nbd serve uses a local Unix socket; this TCP client does not\n"
        "connect directly to that socket.\n", out);
}
int main(int argc, char **argv) {
  if (argc == 2 &&
      (strcmp(argv[1], "-h") == 0 || strcmp(argv[1], "--help") == 0)) {
    usage(stdout);
    return 0;
  }
  int root_storage = argc == 5 && strcmp(argv[4], "--root-storage") == 0;
  if (argc != 4 && !root_storage) {
    usage(stderr);
    return 2;
  }
  char *end;
  long port = strtol(argv[2], &end, 10);
  if (*end || port < 1 || port > 65535) {
    fputs("Invalid PORT: expected a number from 1 to 65535.\n", stderr);
    return 2;
  }
  struct sockaddr_in address = {.sin_family = AF_INET,
                                .sin_port = htons((uint16_t)port)};
  if (inet_pton(AF_INET, argv[1], &address.sin_addr) != 1) {
    fputs("Invalid IPv4 address: use a numeric address such as 192.168.1.50.\n", stderr);
    return 2;
  }
  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock < 0)
    fail("socket");
  if (connect(sock, (struct sockaddr *)&address, sizeof(address)))
    fail("connect");
  uint64_t magic, options, size;
  uint16_t hello, flags;
  readall(sock, &magic, 8);
  readall(sock, &options, 8);
  readall(sock, &hello, 2);
  if (be64toh(magic) != UINT64_C(0x4e42444d41474943) ||
      be64toh(options) != UINT64_C(0x49484156454f5054) ||
      (be16toh(hello) & 3) != 3) {
    fputs("unsupported NBD handshake\n", stderr);
    return 1;
  }
  uint32_t cf = htobe32(3), op = htobe32(1), length = 0;
  writeall(sock, &cf, 4);
  writeall(sock, &options, 8);
  writeall(sock, &op, 4);
  writeall(sock, &length, 4);
  readall(sock, &size, 8);
  readall(sock, &flags, 2);
  size = be64toh(size);
  flags = be16toh(flags);
  if (!size || size % 4096 || size / 4096 > ~0UL || flags & 2) {
    fputs("invalid writable NBD export\n", stderr);
    return 1;
  }
  if (root_storage) {
    root_netlink_attach(sock, argv[3], size, flags);
    close(sock);
    return 0;
  }
  int dev = open(argv[3], O_RDWR | O_CLOEXEC);
  if (dev < 0)
    fail("open NBD device");
  if (ioctl(dev, NBD_SET_SOCK, sock) || ioctl(dev, NBD_SET_BLKSIZE, 4096) ||
      ioctl(dev, NBD_SET_SIZE_BLOCKS, (unsigned long)(size / 4096)) ||
      ioctl(dev, NBD_SET_FLAGS, (unsigned long)flags))
    fail("configure NBD");
  pid_t pid = fork();
  if (pid < 0)
    fail("fork");
  if (pid) {
    char path[256], data[64];
    const char *name = strrchr(argv[3], '/');
    name = name ? name + 1 : argv[3];
    snprintf(path, sizeof(path), "/sys/block/%s/pid", name);
    for (unsigned n = 0; n < 500; n++) {
      int f = open(path, O_RDONLY | O_CLOEXEC);
      if (f >= 0) {
        ssize_t count = read(f, data, sizeof(data) - 1);
        close(f);
        if (count > 0) {
          data[count] = 0;
          uint64_t capacity = 0;
          /* The handler PID becomes visible before the disk capacity. Do not
           * let mkfs race that asynchronous activation. */
          if (strtol(data, NULL, 10) > 0 &&
              ioctl(dev, BLKGETSIZE64, &capacity) == 0 && capacity == size) {
            close(dev);
            close(sock);
            return 0;
          }
        }
      }
      int status;
      if (waitpid(pid, &status, WNOHANG) == pid) {
        fputs("NBD handler exited before activation\n", stderr);
        return 1;
      }
      usleep(10000);
    }
    fputs("NBD activation timed out\n", stderr);
    kill(pid, SIGTERM);
    return 1;
  }
  if (setsid() < 0)
    fail("setsid");
  /* /run is moved into the real root; do not pin the disposable initramfs. */
  if (chdir("/run") || chroot(".") || chdir("/"))
    fail("NBD runtime root");
  signal(SIGHUP, SIG_IGN);
  int result = ioctl(dev, NBD_DO_IT);
  if (result < 0)
    perror("NBD_DO_IT");
  ioctl(dev, NBD_CLEAR_QUE);
  ioctl(dev, NBD_CLEAR_SOCK);
  close(dev);
  close(sock);
  return result < 0 ? 1 : 0;
}
