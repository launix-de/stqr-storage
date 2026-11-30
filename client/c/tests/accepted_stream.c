/* SPDX-License-Identifier: GPL-3.0-only */
#include "stqr.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#define CHECK(x)                                                                                   \
    do {                                                                                           \
        if (!(x)) {                                                                                \
            fprintf(stderr, "accepted-stream:%d %s\n", __LINE__, #x);                              \
            exit(1);                                                                               \
        }                                                                                          \
    } while (0)
struct result {
    int done, error;
};
static void completed(void *arg, int error, int status, void *data, size_t n, const stqr_info *info)
{
    struct result *r = arg;
    (void)status;
    (void)n;
    (void)info;
    stqr_free(data);
    r->error = error;
    r->done = 1;
}
static void gate(unsigned count)
{
    printf("ACCEPTED %u\n", count);
    fflush(stdout);
    CHECK(getchar() == '\n');
}
int main(void)
{
    stqr_client *c = NULL;
    stqr_id bucket;
    stqr_object_id id = {{9}};
    stqr_info info;
    unsigned count = 0;
    CHECK(!stqr_parse_id(getenv("STQR_TEST_BUCKET"), &bucket));
    CHECK(!stqr_dial(&c, getenv("STQR_TEST_URL"), getenv("STQR_TEST_USER"),
                     getenv("STQR_TEST_PASSWORD"), bucket, "fs", 10000));
    const size_t sizes[] = {65536, 1U << 20, (1U << 20) + 1, (2U << 20) + 17};
    unsigned char *p = malloc(sizes[3]);
    CHECK(p);
    for (unsigned i = 0; i < sizeof(sizes) / sizeof(sizes[0]); i++) {
        for (size_t k = 0; k < sizes[i]; k++)
            p[k] = (unsigned char)(k + i + 1);
        for (unsigned ranged = 0; ranged < 2; ranged++) {
            stqr_options opt = {.accepted = 1};
            CHECK(!stqr_request_id(&opt.request_id));
            int e = ranged ? stqr_put_range(c, id, 13, p, sizes[i], &opt, &info)
                           : stqr_put(c, id, p, sizes[i], &opt, &info);
            if (e)
                fprintf(stderr, "operation size%zu ranged%u error%d HTTP%d\n", sizes[i], ranged, e,
                        stqr_status(c));
            CHECK(!e);
            void *data = NULL;
            size_t n = 0;
            CHECK(!stqr_get(c, id, &data, &n, &info));
            CHECK(n == sizes[i] + (ranged ? 13 : 0));
            CHECK(!memcmp((unsigned char *)data + (ranged ? 13 : 0), p, sizes[i]));
            stqr_free(data);
            gate(++count);
        }
        if (sizes[i] <= (1U << 20)) {
            stqr_options opt = {.accepted = 1};
            struct result result = {0};
            CHECK(!stqr_request_id(&opt.request_id));
            CHECK(!stqr_put_result_async(c, id, p, sizes[i], &opt, completed, &result));
            for (unsigned j = 0; j < 100 && !result.done; j++)
                CHECK(stqr_poll(c, 100) >= 0);
            CHECK(result.done && !result.error);
            gate(++count);
        }
    }
    CHECK(!stqr_sync(c));
    puts("FENCED");
    fflush(stdout);
    CHECK(getchar() == '\n');
    stqr_close(c);
    free(p);
    puts("C_ACCEPTED_STREAM_NO_IMPLICIT_SYNC_PASS");
    return 0;
}
