# SPDX-License-Identifier: GPL-3.0-only
CC ?= cc
AR ?= ar
CFLAGS ?= -O2 -g
CPPFLAGS += -Iinclude -Isrc
WARN = -std=c11 -Wall -Wextra -Werror -Wpedantic
LDLIBS += -lcrypto
SOURCES = src/core.c src/posix.c
OBJECTS = $(SOURCES:.c=.o)
all: libstqr.a libstqr.so
%.o: %.c include/stqr.h src/port.h src/async.c
	$(CC) $(CPPFLAGS) $(CFLAGS) $(WARN) -fPIC -c $< -o $@
libstqr.a: $(OBJECTS)
	$(AR) rcs $@ $^
libstqr.so: $(OBJECTS)
	$(CC) -shared -Wl,-soname,libstqr.so -o $@ $^ $(LDLIBS)
tests/integration: tests/integration.c libstqr.a
	$(CC) $(CPPFLAGS) $(CFLAGS) $(WARN) -o $@ $< libstqr.a $(LDLIBS) -pthread
check: tests/integration check-fslog check-fence-retry
	./tests/integration
clean:
	rm -f $(OBJECTS) libstqr.a libstqr.so tests/integration tests/fslog_protocol tests/fence_retry
.PHONY: all check clean check-fslog

tests/fslog_protocol: tests/fslog_protocol.c src/core.c src/async.c src/posix.c include/stqr.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(WARN) -o $@ tests/fslog_protocol.c src/posix.c $(LDLIBS)

check-fslog: tests/fslog_protocol
	./tests/fslog_protocol

tests/fence_retry: tests/fence_retry.c tests/async_state.c src/core.c src/async.c src/posix.c include/stqr.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(WARN) -o $@ tests/fence_retry.c src/posix.c $(LDLIBS)
check-fence-retry: tests/fence_retry
	./tests/fence_retry
.PHONY: check-fence-retry
