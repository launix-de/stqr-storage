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
%.o: %.c include/stqr.h src/port.h src/udp.h src/async.c src/encrypted.c
	$(CC) $(CPPFLAGS) $(CFLAGS) $(WARN) -fPIC -c $< -o $@
libstqr.a: $(OBJECTS)
	$(AR) rcs $@ $^
libstqr.so: $(OBJECTS)
	$(CC) -shared -Wl,-soname,libstqr.so -o $@ $^ $(LDLIBS)
tests/integration: tests/integration.c libstqr.a
	$(CC) $(CPPFLAGS) $(CFLAGS) $(WARN) -o $@ $< libstqr.a $(LDLIBS) -pthread
check: tests/integration check-udp check-fslog check-stream check-async check-fence-retry check-encrypted check-append-replay
	./tests/integration
clean:
	rm -f tests/udp $(OBJECTS) libstqr.a libstqr.so tests/integration tests/fslog_protocol tests/stream tests/async_state tests/fence_retry tests/append_replay
.PHONY: all check clean check-fslog

tests/fslog_protocol: tests/fslog_protocol.c src/core.c src/async.c src/encrypted.c src/posix.c include/stqr.h src/udp.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(WARN) -o $@ tests/fslog_protocol.c src/posix.c $(LDLIBS)

check-fslog: tests/fslog_protocol
	./tests/fslog_protocol

tests/stream: tests/stream.c src/core.c src/async.c src/encrypted.c src/posix.c include/stqr.h src/udp.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(WARN) -o $@ tests/stream.c src/posix.c $(LDLIBS)

check-stream: tests/stream
	./tests/stream
.PHONY: check-stream

tests/async_state: tests/async_state.c src/core.c src/async.c src/encrypted.c src/posix.c include/stqr.h src/udp.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(WARN) -o $@ tests/async_state.c src/posix.c $(LDLIBS)

check-async: tests/async_state
	./tests/async_state
.PHONY: check-async
tests/fence_retry: tests/fence_retry.c tests/async_state.c src/core.c src/async.c src/encrypted.c src/posix.c include/stqr.h src/udp.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(WARN) -o $@ tests/fence_retry.c src/posix.c $(LDLIBS)
check-fence-retry: tests/fence_retry
	./tests/fence_retry
.PHONY: check-fence-retry
tests/encrypted_crypto: tests/encrypted_crypto.c src/encrypted.c src/posix.c src/port.h src/udp.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(WARN) -o $@ tests/encrypted_crypto.c src/posix.c $(LDLIBS)
check-encrypted: tests/encrypted_crypto
	./tests/encrypted_crypto
.PHONY: check-encrypted
tests/append_replay: tests/append_replay.c src/core.c src/async.c src/encrypted.c src/posix.c include/stqr.h src/udp.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(WARN) -o $@ tests/append_replay.c src/posix.c $(LDLIBS)
check-append-replay: tests/append_replay
	./tests/append_replay
.PHONY: check-append-replay

tests/udp: tests/udp.c src/posix.c src/port.h src/udp.h include/stqr.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(WARN) -o $@ tests/udp.c $(LDLIBS)
check-udp: tests/udp
	./tests/udp
.PHONY: check-udp
