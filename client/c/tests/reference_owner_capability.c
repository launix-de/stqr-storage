/* SPDX-License-Identifier: GPL-3.0-only */
/* Actual CSDK routing + framed peer. Capability state belongs to its socket. */
#define main base_async_state_main
#include "async_state.c"
#undef main

static void owner_case(int target_supported, int asynchronous, int active_closed, int target_closed)
{
    struct stqr_socket sockets[2];
    memset(sockets, 0, sizeof(sockets));
    stqr_client *c = sq_alloc(sizeof(*c));
    struct sq_channel *a = sq_alloc(sizeof(*a)), *b = sq_alloc(sizeof(*b));
    assert(c && a && b);
    c->bucket.bytes[0] = 9;
    c->accepted_references = 1;
    c->channels = a;
    a->next = b;
    c->channel_count = 2;
    strcpy(a->authority, "owner-a:80");
    strcpy(a->host, "owner-a");
    a->port = 80;
    a->socket = &sockets[0];
    strcpy(b->authority, "owner-b:80");
    strcpy(b->host, "owner-b");
    b->port = 80;
    b->socket = &sockets[1];
    stqr_u64 supported = STQR_CAP_OBJECT_REFERENCES | STQR_CAP_ACCEPTED_REFERENCES |
                         STQR_CAP_CONNECTION_SYNC | STQR_CAP_DURABILITY;
    a->capabilities = target_supported ? supported : 0;
    b->capabilities = target_supported ? 0 : supported;
    c->routes = sq_alloc(sizeof(*c->routes));
    assert(c->routes);
    strcpy(c->routes->endpoint, "http://owner-a:80");
    c->routes->revision = c->routes->epoch = 1;
    if (active_closed)
        b->socket = NULL;
    if (target_closed) {
        a->socket = NULL;
        a->capabilities = 0;
    }
    c->nonblocking_owners = 1;
    load_channel(c, b);
    struct result result = {0};
    int err = asynchronous ? stqr_object_reference_async(c, (stqr_object_id){{7}}, (stqr_id){{8}},
                                                         0, completed, &result)
                           : stqr_object_pin(c, (stqr_object_id){{7}}, (stqr_id){{8}});
    if (target_closed) {
        assert(err == -ENOTCONN && !sockets[0].calls[0x121] && !sockets[1].calls[0x121]);
    } else if (target_supported) {
        assert(!err);
        if (asynchronous)
            for (unsigned n = 0; n < 8 && !result.called; n++)
                assert(stqr_poll(c, 0) >= 0);
        assert((!asynchronous || (result.called == 1 && !result.error)) &&
               sockets[0].calls[0x121] == 1 && !sockets[1].calls[0x121]);
    } else
        assert(err == -EOPNOTSUPP && !result.called && !sockets[0].calls[0x121] &&
               !sockets[1].calls[0x121]);
    stqr_close(c);
}
int main(void)
{
    for (int async = 0; async < 2; async++) {
        owner_case(1, async, 0, 0);
        owner_case(0, async, 0, 0);
        owner_case(1, async, 1, 0);
        owner_case(1, async, 0, 1);
    }
    puts("C_REFERENCE_OWNER_CAPABILITY_PASS mapped_owner_checked no_unrelated_cap_rejection "
         "no_unsupported_waiver");
    return 0;
}
