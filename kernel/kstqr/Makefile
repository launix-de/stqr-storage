# SPDX-License-Identifier: GPL-3.0-only
ifneq ($(KERNELRELEASE),)
obj-m += kstqr.o
kstqr-y := vfs.o protocol.o port.o cache.o block.o ed25519/fe.o ed25519/ge.o ed25519/sc.o ed25519/sha512.o ed25519/keypair.o ed25519/sign.o
ccflags-y += -I$(src)/../../client/c/include -I$(src)/../../client/c/src
else
KDIR ?= /lib/modules/$(shell uname -r)/build
all:
	$(MAKE) -C $(KDIR) M=$(CURDIR) modules
helper: mount.kstqr
check-auth:
	$(CC) -std=c11 -Wall -Wextra -Werror -O2 -Ied25519 -o /tmp/stqr-kstqr-auth-vector tests/auth_vector.c ed25519/fe.c ed25519/ge.c ed25519/sc.c ed25519/sha512.c ed25519/keypair.c ed25519/sign.c -lcrypto
	/tmp/stqr-kstqr-auth-vector
mount.kstqr: mount.c
	$(CC) -std=c11 -Wall -Wextra -Werror -O2 -g -o $@ $<
clean:
	$(MAKE) -C $(KDIR) M=$(CURDIR) clean
.PHONY: all helper clean check-auth
endif
