// SPDX-License-Identifier: GPL-3.0-only
// Actual port.c lifecycle/hash functions run against a synchronous crypto shim.
// OpenSSL supplies the digest oracle; allocation counters cover the operations
// controlled by port.c, not allocations internal to the host crypto provider.
#define _POSIX_C_SOURCE 200809L
#include <assert.h>
#include <errno.h>
#include <openssl/evp.h>
#include <pthread.h>
#include <sched.h>
#include <stdalign.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

typedef unsigned char stqr_u8;
#define GFP_NOFS 0
#define WQ_UNBOUND 1
#define WQ_MEM_RECLAIM 2
#define ERR_PTR(n) ((void *)(intptr_t)(n))
#define IS_ERR(p) ((uintptr_t)(p) >= (uintptr_t)-4095)
#define PTR_ERR(p) ((int)(intptr_t)(p))
#define HASH_MAX_DESCSIZE 512
struct crypto_shash { unsigned bits; };
struct shash_desc { struct crypto_shash *tfm; };
#define SHASH_DESC_ON_STACK(name, tfm) \
 alignas(struct shash_desc) unsigned char name##_buffer[sizeof(struct shash_desc) + HASH_MAX_DESCSIZE]; \
 struct shash_desc *name = (void *)name##_buffer
struct work_struct { int unused; };
struct workqueue_struct { unsigned ordinal; };

static _Atomic unsigned transform_allocs, transform_frees, descriptor_allocs;
static _Atomic unsigned live_transforms, live_queues, zero_calls, digests;
static unsigned fail_algorithm, fail_queue, queue_attempts;
static bool deny_allocations;
static _Atomic bool fail_digest;
static pthread_mutex_t hold_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t hold_cond = PTHREAD_COND_INITIALIZER;
static _Atomic bool hold_hashes;
static bool release_hashes, drain_pending, drain_done;
static unsigned entered_hashes;
static struct shash_desc *entered_descriptors[8];
static pthread_t draining_job;

static void check(bool valid, const char *why)
{
 if (!valid) { fprintf(stderr, "HASH_CONTEXT_FAIL: %s\n", why); exit(2); }
}
static unsigned crypto_shash_descsize(struct crypto_shash *tfm)
{
 check(tfm != NULL, "descriptor used after transform lifetime");
 return 128;
}
static struct crypto_shash *crypto_alloc_shash(const char *name, unsigned type, unsigned mask)
{
 unsigned bits = !strcmp(name, "sha1") ? 160 : 256;
 struct crypto_shash *tfm;
 (void)type; (void)mask;
 if (fail_algorithm == bits) return ERR_PTR(-ENOENT);
 if (deny_allocations) return ERR_PTR(-ENOMEM);
 tfm = malloc(sizeof(*tfm));
 check(tfm != NULL, "host transform allocation");
 tfm->bits = bits;
 atomic_fetch_add(&transform_allocs, 1);
 atomic_fetch_add(&live_transforms, 1);
 return tfm;
}
static void crypto_free_shash(struct crypto_shash *tfm)
{
 check(tfm != NULL && !IS_ERR(tfm), "invalid transform free");
 check(!drain_pending || drain_done, "transform freed before queued hash drained");
 atomic_fetch_add(&transform_frees, 1);
 check(atomic_fetch_sub(&live_transforms, 1) != 0, "double transform free");
 free(tfm);
}
static void *kmalloc(size_t n, unsigned flags)
{
 (void)flags;
 if (deny_allocations) return NULL;
 atomic_fetch_add(&descriptor_allocs, 1);
 return malloc(n);
}
static void shash_desc_zero(struct shash_desc *desc);
static void kfree_sensitive(void *p) { if (p) shash_desc_zero(p); free(p); }
static void oracle(unsigned bits, const void *data, size_t n, unsigned char *out)
{
 unsigned length = 0;
 check(EVP_Digest(data, n, out, &length, bits == 160 ? EVP_sha1() : EVP_sha256(), NULL) == 1, "OpenSSL digest");
 check(length == (bits == 160 ? 20u : 32u), "digest length");
}
static int crypto_shash_digest(struct shash_desc *desc, const void *data, size_t n, unsigned char *out)
{
 unsigned char *state = (void *)(desc + 1);
 struct crypto_shash *tfm = desc->tfm;
 memset(state, 0xa5, crypto_shash_descsize(tfm));
 atomic_fetch_add(&digests, 1);
 if (atomic_load(&hold_hashes)) {
  pthread_mutex_lock(&hold_lock);
  if (atomic_load(&hold_hashes)) {
   check(entered_hashes < 8, "too many simultaneous descriptors");
   for (unsigned i = 0; i < entered_hashes; ++i)
    check(entered_descriptors[i] != desc, "shared mutable descriptor");
   entered_descriptors[entered_hashes++] = desc;
   pthread_cond_broadcast(&hold_cond);
   while (!release_hashes) pthread_cond_wait(&hold_cond, &hold_lock);
  }
  pthread_mutex_unlock(&hold_lock);
 }
 if (atomic_load(&fail_digest)) return -EIO;
 oracle(tfm->bits, data, n, out);
 return 0;
}
static void shash_desc_zero(struct shash_desc *desc)
{
 size_t n = sizeof(*desc) + crypto_shash_descsize(desc->tfm);
 volatile unsigned char *bytes = (void *)desc;
 for (size_t i = 0; i < n; ++i) bytes[i] = 0;
 for (size_t i = 0; i < n; ++i) check(bytes[i] == 0, "descriptor not wiped");
 atomic_fetch_add(&zero_calls, 1);
}
static struct workqueue_struct *alloc_workqueue(const char *name, unsigned flags, int active)
{
 struct workqueue_struct *q;
 (void)name; (void)flags; (void)active;
 if (++queue_attempts == fail_queue) return NULL;
 q = malloc(sizeof(*q)); check(q != NULL, "host queue allocation");
 q->ordinal = queue_attempts;
 atomic_fetch_add(&live_queues, 1);
 return q;
}
static void destroy_workqueue(struct workqueue_struct *q)
{
 check(q != NULL, "invalid queue destruction");
 if (drain_pending && q->ordinal == 2) {
  pthread_mutex_lock(&hold_lock);
  release_hashes = true;
  pthread_cond_broadcast(&hold_cond);
  pthread_mutex_unlock(&hold_lock);
  check(pthread_join(draining_job, NULL) == 0, "queued job join");
  drain_done = true;
 }
 check(atomic_fetch_sub(&live_queues, 1) != 0, "double queue destruction");
 free(q);
}
static void queue_work(struct workqueue_struct *q, struct work_struct *work) { (void)q; (void)work; }
#include "hash_lifecycle_actual.h"
#include "hash_actual.h"

// Exact pre-change algorithm from port.c at base62b5585, kept separate for
// same-process comparison and the old-source negative control.
static int baseline_sq_hash(unsigned bits, const void *p, size_t n, stqr_u8 *out)
{
 struct crypto_shash *tfm;
 struct shash_desc *desc;
 int err;
 tfm = crypto_alloc_shash(bits == 160 ? "sha1" : "sha256", 0, 0);
 if (IS_ERR(tfm)) return PTR_ERR(tfm);
 desc = kmalloc(sizeof(*desc) + crypto_shash_descsize(tfm), GFP_NOFS);
 if (!desc) { crypto_free_shash(tfm); return -ENOMEM; }
 desc->tfm = tfm;
 err = crypto_shash_digest(desc, p, n, out);
 kfree_sensitive(desc);
 crypto_free_shash(tfm);
 return err;
}

static void reset(void)
{
 check(!atomic_load(&live_transforms) && !atomic_load(&live_queues), "lifetime leak");
 atomic_store(&transform_allocs, 0); atomic_store(&transform_frees, 0);
 atomic_store(&descriptor_allocs, 0); atomic_store(&zero_calls, 0); atomic_store(&digests, 0);
 fail_algorithm = fail_queue = queue_attempts = 0;
 deny_allocations = false; atomic_store(&fail_digest, false);
 atomic_store(&hold_hashes, false);
 release_hashes = drain_pending = drain_done = false;
 entered_hashes = 0;
}
static void steady_allocation_gate(void)
{
 unsigned char got[32], expected[32];
 check(ks_transport_start() == 0, "initialization");
 unsigned transforms = atomic_load(&transform_allocs), descriptors = atomic_load(&descriptor_allocs);
 for (unsigned i = 0; i < 50; ++i) {
  unsigned bits = i & 1 ? 160 : 256;
  oracle(bits, "abc", 3, expected);
  check(sq_hash(bits, "abc", 3, got) == 0 && !memcmp(got, expected, bits == 160 ? 20 : 32), "steady digest mismatch");
 }
 check(atomic_load(&transform_allocs) == transforms && atomic_load(&descriptor_allocs) == descriptors, "steady hash allocations");
 ks_transport_stop(); reset();
}
static void check_hex_digest(unsigned bits, const char *input, const char *hex)
{
 unsigned char got[32]; char actual[65];
 check(sq_hash(bits, input, strlen(input), got) == 0, "known vector hash");
 for (unsigned i = 0; i < (bits == 160 ? 20u : 32u); ++i) snprintf(actual + 2 * i, 3, "%02x", got[i]);
 check(!strcmp(actual, hex), "known independent digest vector");
}
static void vectors_and_faults(void)
{
 unsigned char got[32], expected[32];
 check(sq_hash(256, "abc", 3, got) == -ENODEV, "pre-start hash admitted");
 for (unsigned failure = 0; failure < 4; ++failure) {
  if (failure < 2) fail_algorithm = failure == 0 ? 160 : 256;
  else fail_queue = failure - 1;
  check(ks_transport_start() == (failure < 2 ? -ENOENT : -ENOMEM), "startup failure lost");
  check(!sq_sha1 && !sq_sha256 && !sq_transport_wq && !sq_fence_wq, "partial startup globals retained");
  check(sq_hash(160, "abc", 3, got) == -ENODEV, "failed startup hash admitted");
  reset();
 }
 check(ks_transport_start() == 0, "normal start after failures");
 check_hex_digest(160, "", "da39a3ee5e6b4b0d3255bfef95601890afd80709");
 check_hex_digest(160, "abc", "a9993e364706816aba3e25717850c26c9cd0d89d");
 check_hex_digest(256, "", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
 check_hex_digest(256, "abc", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
 for (unsigned bits = 160; bits <= 256; bits += 96) {
  for (unsigned n = 0; n <= 3; n += 3) {
   oracle(bits, "abc", n, expected);
   check(sq_hash(bits, "abc", n, got) == 0 && !memcmp(got, expected, bits == 160 ? 20 : 32), "empty/abc vector");
  }
 }
 unsigned char page[4096]; for (unsigned i = 0; i < sizeof(page); ++i) page[i] = (unsigned char)i;
 oracle(256, page, sizeof(page), expected);
 deny_allocations = true;
 check(sq_hash(256, page, sizeof(page), got) == 0 && !memcmp(got, expected, 32), "steady OOM changed digest");
 deny_allocations = false;
 unsigned wiped = atomic_load(&zero_calls);
 atomic_store(&fail_digest, true);
 check(sq_hash(256, "secret", 6, got) == -EIO, "digest failure lost");
 check(atomic_load(&zero_calls) == wiped + 1, "error descriptor not wiped");
 atomic_store(&fail_digest, false);
 ks_transport_stop();
 check(sq_hash(256, page, sizeof(page), got) == -ENODEV, "post-stop hash admitted");
 reset();
}
struct hash_thread { unsigned index; };
static void *concurrent_hash(void *arg)
{
 unsigned i = ((struct hash_thread *)arg)->index, bits = i & 1 ? 160 : 256;
 unsigned char data[4096], out[32], expected[32];
 memset(data, (int)i, sizeof(data)); oracle(bits, data, sizeof(data), expected);
 for (unsigned n = 0; n < 128; ++n)
  check(sq_hash(bits, data, sizeof(data), out) == 0 && !memcmp(out, expected, bits == 160 ? 20 : 32), "concurrent digest mismatch");
 return NULL;
}
static void concurrency(void)
{
 pthread_t threads[8]; struct hash_thread args[8];
 check(ks_transport_start() == 0, "concurrency start");
 atomic_store(&hold_hashes, true);
 for (unsigned i = 0; i < 8; ++i) { args[i].index = i; check(!pthread_create(&threads[i], NULL, concurrent_hash, &args[i]), "thread create"); }
 pthread_mutex_lock(&hold_lock);
 struct timespec deadline; clock_gettime(CLOCK_REALTIME, &deadline); deadline.tv_sec += 5;
 while (entered_hashes != 8) check(pthread_cond_timedwait(&hold_cond, &hold_lock, &deadline) != ETIMEDOUT, "hashes globally serialized");
 atomic_store(&hold_hashes, false); release_hashes = true; pthread_cond_broadcast(&hold_cond);
 pthread_mutex_unlock(&hold_lock);
 for (unsigned i = 0; i < 8; ++i) check(!pthread_join(threads[i], NULL), "thread join");
 check(atomic_load(&transform_allocs) == 2 && !atomic_load(&descriptor_allocs), "concurrent per-call allocations");
 check(atomic_load(&zero_calls) == 8 * 128, "concurrent descriptor wipe count");
 ks_transport_stop(); reset();
}
static void *queued_hash(void *arg)
{
 unsigned char out[32], expected[32]; (void)arg;
 pthread_mutex_lock(&hold_lock);
 while (!release_hashes) pthread_cond_wait(&hold_cond, &hold_lock);
 pthread_mutex_unlock(&hold_lock);
 oracle(256, "queued", 6, expected);
 check(sq_hash(256, "queued", 6, out) == 0 && !memcmp(out, expected, 32), "queued hash after premature free");
 return NULL;
}
static void lifetime(void)
{
 for (unsigned cycle = 0; cycle < 30; ++cycle) {
  check(ks_transport_start() == 0, "lifetime start");
  drain_pending = true;
  check(!pthread_create(&draining_job, NULL, queued_hash, NULL), "queued worker create");
  ks_transport_stop();
  check(drain_done && atomic_load(&transform_frees) == 2, "queued job/drain leak");
  reset();
 }
}
static double seconds(void)
{
 struct timespec time; clock_gettime(CLOCK_MONOTONIC, &time);
 return (double)time.tv_sec + (double)time.tv_nsec / 1000000000.0;
}
typedef int (*hash_function)(unsigned, const void *, size_t, stqr_u8 *);
struct bench_job {
 hash_function hash;
 const unsigned char *data;
 size_t length;
 unsigned rounds;
 unsigned char expected[32];
};
static void *bench_worker(void *arg)
{
 struct bench_job *job = arg;
 unsigned char got[32];
 for (unsigned n = 0; n < job->rounds; ++n)
  check(job->hash(256, job->data, job->length, got) == 0 && !memcmp(got, job->expected, 32), "benchmark digest mismatch");
 return NULL;
}
static void benchmark(void)
{
 const size_t lengths[] = {32, 4096, 65536, 1048576};
 const unsigned rounds[] = {20000, 8000, 1000, 128};
 check(ks_transport_start() == 0, "benchmark start");
 for (unsigned i = 0; i < 4; ++i) {
  unsigned char *data = malloc(lengths[i]);
  check(data != NULL, "benchmark buffer"); memset(data, 0x7d, lengths[i]);
  for (unsigned threads = 1; threads <= 8; threads *= 8) {
   for (unsigned mode = 0; mode < 2; ++mode) {
    struct bench_job job = {.hash = mode ? sq_hash : baseline_sq_hash, .data = data, .length = lengths[i], .rounds = rounds[i] / threads};
    pthread_t workers[8];
    oracle(256, data, lengths[i], job.expected);
    unsigned transforms = atomic_load(&transform_allocs), descriptors = atomic_load(&descriptor_allocs);
    double start = seconds();
    if (threads == 1) bench_worker(&job);
    else {
     for (unsigned t = 0; t < threads; ++t) check(!pthread_create(&workers[t], NULL, bench_worker, &job), "benchmark thread create");
     for (unsigned t = 0; t < threads; ++t) check(!pthread_join(workers[t], NULL), "benchmark thread join");
    }
    double elapsed = seconds() - start;
    unsigned tfms = atomic_load(&transform_allocs) - transforms, descs = atomic_load(&descriptor_allocs) - descriptors;
    check(tfms == (mode ? 0u : rounds[i]) && descs == (mode ? 0u : rounds[i]), "benchmark allocation invariant");
    printf("HASH_BENCH mode=%s threads=%u bytes=%zu calls=%u seconds=%.6f MiBps=%.2f transforms=%u descriptors=%u\n",mode?"reused":"baseline",threads,lengths[i],rounds[i],elapsed,(double)lengths[i]*rounds[i]/1048576.0/elapsed,tfms,descs);
   }
  }
  free(data);
 }
 ks_transport_stop(); reset();
}

int main(int argc, char **argv)
{
 if (argc > 1 && !strcmp(argv[1], "negative")) { steady_allocation_gate(); return 0; }
 if (argc > 1 && !strcmp(argv[1], "benchmark")) { benchmark(); return 0; }
 steady_allocation_gate(); vectors_and_faults(); concurrency(); lifetime();
 puts("KSTQR_HASH_CONTEXT_PASS");
 return 0;
}
