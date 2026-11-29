/* SPDX-License-Identifier: GPL-3.0-only */
/* Actual SDK framing + POSIX transport, with two already connected owners.
 * A receive-entry observer announces a real short socket; it never supplies
 * bytes, fabricates parser results or changes the blocking receive contract.
 * Run --require-fair to make the current head-of-line behavior fail explicitly.
 * The default reproducer also verifies eventual exactly-once GET and EOF paths.
 */
#define _POSIX_C_SOURCE 200809L
#define sq_recv observed_recv
#include "../src/core.c"
#undef sq_recv
#include <assert.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <unistd.h>

struct stqr_socket { int fd; }; /* Same private POSIX port layout. */
extern int sq_recv(struct stqr_socket *, void *, size_t);
struct observation {
    pthread_mutex_t event, framing;
    pthread_cond_t changed;
    struct stqr_socket *partial;
    int body_wait, poll_done, poll_result;
    stqr_client *client;
};
static struct observation *watch;
int observed_recv(struct stqr_socket *socket, void *data, size_t length)
{
    int available = 0;
    if (watch && socket == watch->partial) {
        assert(!ioctl(socket->fd, FIONREAD, &available));
        if (length > (size_t)available) {
            assert(!pthread_mutex_lock(&watch->event));
            watch->body_wait = 1;
            assert(!pthread_cond_broadcast(&watch->changed));
            assert(!pthread_mutex_unlock(&watch->event));
        }
    }
    return sq_recv(socket, data, length);
}
struct result { atomic_int called; int error, status; char payload[16]; size_t length; };
static void completed(void *arg, int error, int status, void *data, size_t n,
                      const stqr_info *info)
{
    struct result *r = arg;
    assert(!atomic_load(&r->called));
    assert(n <= sizeof(r->payload));
    if (n) memcpy(r->payload, data, n);
    r->length = n; r->error = error; r->status = status;
    if (!error) assert(info && info->length == n);
    sq_free(data);
    atomic_store(&r->called, 1);
}
static void send_all(int fd, const void *p, size_t n)
{
    while (n) { ssize_t k = send(fd, p, n, MSG_NOSIGNAL); assert(k > 0); p = (const char *)p+k; n -= (size_t)k; }
}
static stqr_id request_id(int fd)
{
    struct stqr_socket socket = {.fd = fd};
    stqr_u8 h[14], *body; size_t n, ext = 0; stqr_id id;
    assert(!sq_recv(&socket, h, 2));
    assert(h[0] == 0x82 && (h[1] & 128)); n = h[1] & 127;
    if (n == 126 || n == 127) { ext = n == 126 ? 2 : 8; assert(!sq_recv(&socket, h+2, ext)); n = 0; for (size_t i=0; i<ext; i++) n=(n<<8)|h[2+i]; }
    assert(n >= 20 && n <= SQ_WIRE); assert(!sq_recv(&socket, h, 4));
    body = sq_alloc(n); assert(body); assert(!sq_recv(&socket, body, n));
    for (size_t i=0; i<n; i++) body[i] ^= h[i%4];
    /* Both emitted operations really are GET, never a durability fence. */
    assert(body[0] == 1 && body[1] == 1 && body[2] == 0 && body[3] == 1);
    memcpy(id.bytes, body+4, 16); sq_free(body); return id;
}
static struct buf response(stqr_id id, const char *payload)
{
    struct buf m={0}, headers={0}, frame={0}; stqr_u8 digest[32], runtime[16]={0};
    size_t n=strlen(payload); assert(!sq_hash(256, payload, n, digest));
    number(&m,1,1); number(&m,2,1); number(&m,0x100,2); put(&m,id.bytes,16);
    varint(&m,200); varint(&headers,0); blob(&m,headers.p,headers.n);
    number(&m,n,8); number(&m,0,1); number(&m,0,4); put(&m,runtime,16); number(&m,0,1); number(&m,0,2);
    number(&m,0,1); number(&m,n,8); put(&m,digest,32); blob(&m,payload,n);
    assert(!m.err && m.n < 126); number(&frame,0x82,1); number(&frame,m.n,1); put(&frame,m.p,m.n);
    drop(&m); drop(&headers); return frame;
}
static void *poll_once(void *arg)
{
    struct observation *o=arg;
    assert(!pthread_mutex_lock(&o->framing));
    o->poll_result=stqr_poll(o->client,0);
    assert(!pthread_mutex_unlock(&o->framing));
    assert(!pthread_mutex_lock(&o->event)); o->poll_done=1;
    assert(!pthread_cond_broadcast(&o->changed)); assert(!pthread_mutex_unlock(&o->event)); return NULL;
}
static int one_case(int eof)
{
    int a[2],b[2]; pthread_t thread; struct result ra={0},rb={0};
    struct observation o={.event=PTHREAD_MUTEX_INITIALIZER,.framing=PTHREAD_MUTEX_INITIALIZER,.changed=PTHREAD_COND_INITIALIZER};
    assert(!socketpair(AF_UNIX,SOCK_STREAM,0,a)); assert(!socketpair(AF_UNIX,SOCK_STREAM,0,b));
    stqr_client *c=sq_alloc(sizeof(*c)); struct sq_channel *ca=sq_alloc(sizeof(*ca)),*cb=sq_alloc(sizeof(*cb));
    assert(c&&ca&&cb); ca->socket=sq_alloc(sizeof(struct stqr_socket)); cb->socket=sq_alloc(sizeof(struct stqr_socket));
    assert(ca->socket&&cb->socket); ca->socket->fd=a[0]; cb->socket->fd=b[0];
    ca->next=cb; c->channels=ca; c->channel_count=2; c->timeout=2000;
    c->bucket.bytes[0]=7; ca->node.bytes[0]=1; cb->node.bytes[0]=2;
    load_channel(c,ca); assert(!stqr_get_async(c,(stqr_object_id){{1}},completed,&ra)); save_channel(c);
    load_channel(c,cb); assert(!stqr_get_async(c,(stqr_object_id){{2}},completed,&rb)); save_channel(c);
    load_channel(c,ca);
    struct buf fa=response(request_id(a[1]),"owner-A"),fb=response(request_id(b[1]),"owner-B");
    const size_t prefix=5; assert(fa.n>prefix); send_all(a[1],fa.p,prefix); send_all(b[1],fb.p,fb.n);
    o.partial=ca->socket; o.client=c; watch=&o;
    assert(!pthread_create(&thread,NULL,poll_once,&o));
    assert(!pthread_mutex_lock(&o.event));
    while (!o.body_wait && !o.poll_done) assert(!pthread_cond_wait(&o.changed,&o.event));
    int blocked=o.body_wait&&!o.poll_done;
    int b_before=atomic_load(&rb.called), a_before=atomic_load(&ra.called);
    assert(!pthread_mutex_unlock(&o.event));
    int lock=pthread_mutex_trylock(&o.framing); if(!lock)assert(!pthread_mutex_unlock(&o.framing)); else assert(lock==EBUSY);
    printf("PARTIAL_FRAME eof=%d body_wait=%d framing_busy=%d callbacks_before_A=%d/%d\n",eof,blocked,lock==EBUSY,a_before,b_before);
    /* Always release the peer and join, including the deliberately red gate. */
    if(eof)assert(!shutdown(a[1],SHUT_WR)); else send_all(a[1],fa.p+prefix,fa.n-prefix);
    assert(!pthread_join(thread,NULL)); watch=NULL;
    if(eof) {
        assert(o.poll_result==-ECONNRESET); assert(atomic_load(&ra.called)==1&&ra.error==-ECONNRESET);
        assert(!atomic_load(&rb.called)); assert(!c->durability_lost);
        assert(stqr_poll(c,0)>0);
    } else assert(o.poll_result>0);
    assert(atomic_load(&rb.called)==1&&!rb.error&&rb.status==200&&rb.length==7&&!memcmp(rb.payload,"owner-B",7));
    assert(atomic_load(&ra.called)==1);
    if(!eof)assert(!ra.error&&ra.status==200&&ra.length==7&&!memcmp(ra.payload,"owner-A",7));
    assert(!stqr_async_pending(c)); assert(!stqr_poll(c,0));
    assert(atomic_load(&ra.called)==1&&atomic_load(&rb.called)==1);
    int fair=!blocked&&b_before==1&&a_before==0&&lock==0;
    stqr_close(c); close(a[1]); close(b[1]); drop(&fa); drop(&fb);
    assert(!pthread_cond_destroy(&o.changed)); assert(!pthread_mutex_destroy(&o.event)); assert(!pthread_mutex_destroy(&o.framing));
    return fair;
}
int main(int argc,char **argv)
{
    int require_fair=argc==2&&!strcmp(argv[1],"--require-fair"); assert(argc==1||require_fair);
    int fair=one_case(0); (void)one_case(1);
    if(require_fair&&!fair){fputs("FAIL: ready owner B was blocked behind owner A partial frame\n",stderr);return 1;}
    puts("PARTIAL_OWNER_FRAME_REPRODUCED: eventual payloads and EOF callbacks exactly once"); return 0;
}
