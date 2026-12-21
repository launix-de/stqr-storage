/* SPDX-License-Identifier: GPL-3.0-only */
#include "../src/core.c"
#include <assert.h>
#include <stdio.h>
static void info_wire(struct buf *b, stqr_u64 n) {
    number(b, n, 8);
    number(b, 0, 4);
    put(b, (stqr_u8[16]){0}, 16);
    number(b, 1, 2);
}
static int fragment(struct download *s, size_t total, size_t offset, const void *data, size_t n) {
    struct buf b = {0};
    number(&b, total, 8);
    number(&b, offset, 8);
    blob(&b, data, n);
    int e = receive_body(s, &b);
    drop(&b);
    return e;
}
static void vector(size_t n) {
    const char *data = "payload";
    struct sq_async p = {.op = 0x100};
    stqr_client c = {0};
    struct buf b = {0};
    void *out = NULL;
    size_t actual = 999;
    stqr_info info;
    if (n) assert(!fragment(&p.stream, n, 0, data, n) && p.stream.ended);
    info_wire(&b, n);
    number(&b, n ? 2 : 0, 1);
    number(&b, n, 8);
    blob(&b, NULL, 0);
    assert(!async_decode_get(&c, &p, &b, &out, &actual, &info));
    assert(actual == n && (!n || !memcmp(out, data, n)));
    sq_free(out);
    drop(&b);
}
struct dispatch_result {
    unsigned calls;
    int error;
    size_t length;
    char bytes[16];
};
static void dispatch_complete(void *arg, int error, int status, void *data, size_t n, const stqr_info *info) {
    struct dispatch_result *r = arg;
    assert(status == 200 && info && n <= sizeof(r->bytes));
    r->calls++;
    r->error = error;
    r->length = n;
    if (n)
        memcpy(r->bytes, data, n);
    sq_free(data);
}
static stqr_id dispatch_ticket(stqr_client *c, unsigned id, struct dispatch_result *r) {
    struct sq_async *p = sq_alloc(sizeof(*p));
    assert(p);
    p->id.bytes[0] = (stqr_u8)id;
    p->op = p->wire_op = 0x100;
    p->complete = dispatch_complete;
    p->arg = r;
    unsigned bucket = async_hash(p->id.bytes);
    p->next = c->async[bucket];
    c->async[bucket] = p;
    c->async_count++;
    return p->id;
}
static void dispatch_frame(stqr_client *c, stqr_id id, const char *data, size_t n) {
    struct buf b = {0};
    put(&b, id.bytes, 16);
    number(&b, n, 8);
    number(&b, 0, 8);
    blob(&b, data, n);
    assert(async_dispatch(c, 4, 0x100, id.bytes, &b) == 1);
    drop(&b);
}
static void dispatch_response(stqr_client *c, stqr_id id, size_t n) {
    struct buf b = {0}, headers = {0};
    varint(&b, 200);
    varint(&headers, 0);
    blob(&b, headers.p, headers.n);
    info_wire(&b, n);
    number(&b, 2, 1);
    number(&b, n, 8);
    blob(&b, NULL, 0);
    assert(async_dispatch(c, 2, 0x100, id.bytes, &b) == 1);
    drop(&b);
    drop(&headers);
}
static void interleaved_owner_streams(void) {
    stqr_client c = {0};
    struct dispatch_result first = {0}, second = {0};
    stqr_id a = dispatch_ticket(&c, 1, &first), b = dispatch_ticket(&c, 2, &second);
    dispatch_frame(&c, b, "old", 3);
    dispatch_frame(&c, a, "new", 3);
    assert(!first.calls && !second.calls && c.async_count == 2);
    dispatch_response(&c, b, 3);
    assert(second.calls == 1 && !second.error && second.length == 3 && !memcmp(second.bytes, "old", 3));
    assert(!first.calls && c.async_count == 1);
    dispatch_response(&c, a, 3);
    assert(first.calls == 1 && !first.error && first.length == 3 && !memcmp(first.bytes, "new", 3));
    assert(!c.async_count);
}
int main(void) {
    interleaved_owner_streams();
    vector(7);
    vector(0);
    struct download s = {0};
    assert(!fragment(&s, 3, 0, "ab", 2) && !s.ended);
    assert(fragment(&s, 4, 2, "c", 1) == -EPROTO);
    assert(fragment(&s, 3, 1, "c", 1) == -EPROTO);
    assert(!fragment(&s, 3, 2, "c", 1) && s.ended);
    assert(fragment(&s, 3, 2, "c", 1) == -EPROTO);
    drop(&s.data);
    {
        struct sq_async p = {.op = 0x100};
        stqr_client c = {0};
        struct buf b = {0};
        void *out = NULL;
        size_t n = 0;
        stqr_info info;
        info_wire(&b, 0);
        number(&b, 1, 1);
        number(&b, 0, 8);
        blob(&b, NULL, 0);
        assert(async_decode_get(&c, &p, &b, &out, &n, &info) == -EPROTO && !out);
        drop(&b);
    }
    /* Ranged payload length is the readable suffix, not the requested length. */
    {
        struct sq_async p = {.op = 0x101, .offset = 3, .length = 8};
        stqr_client c = {0};
        struct buf b = {0};
        void *out = NULL;
        size_t n = 0;
        stqr_info info;
        assert(!fragment(&p.stream, 2, 0, "xy", 2));
        info_wire(&b, 5);
        number(&b, 3, 8);
        number(&b, 2, 8);
        number(&b, 5, 8);
        number(&b, 2, 1);
        number(&b, 2, 8);
        blob(&b, NULL, 0);
        assert(!async_decode_get(&c, &p, &b, &out, &n, &info));
        assert(n == 2 && !memcmp(out, "xy", 2));
        sq_free(out);
        drop(&b);
    }
    /* Incomplete data, wrong final mode, wrong chunk offsets and truncated input fail. */
    {
        struct sq_async p = {.op = 0x100};
        stqr_client c = {0};
        struct buf b = {0};
        void *out = NULL;
        size_t n = 0;
        stqr_info info;
        assert(!fragment(&p.stream, 2, 0, "x", 1));
        info_wire(&b, 1);
        number(&b, 2, 1);
        number(&b, 1, 8);
        blob(&b, NULL, 0);
        assert(async_decode_get(&c, &p, &b, &out, &n, &info) == -EPROTO && !out);
        b.pos = 0;
        assert(!fragment(&p.stream, 2, 1, "y", 1));
        b.p[30] = 1;
        assert(async_decode_get(&c, &p, &b, &out, &n, &info) == -EPROTO && !out);
        drop(&b);
        drop(&p.stream.data);
    }
    {
        struct download d = {0};
        struct buf b = {0};
        number(&b, 1, 8);
        number(&b, 0, 8);
        blob(&b, "x", 1);
        b.n--;
        assert(receive_body(&d, &b) == -EPROTO && !d.data.n);
        drop(&b);
        drop(&d.data);
    }
    puts("STREAM_PASS");
    return 0;
}
