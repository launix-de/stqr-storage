/* SPDX-License-Identifier: GPL-3.0-only */
/* Actual SDK framing + POSIX transport, with two already connected owners.
 * A receive-entry observer announces a real short socket; it never supplies
 * bytes, fabricates parser results or changes the blocking receive contract.
 * Run --require-fair to require progress before the partial owner finishes.
 * The default reproducer also verifies eventual exactly-once GET and EOF paths.
 */
#define _POSIX_C_SOURCE 200809L
#define sq_recv observed_recv
#define sq_recv_some observed_recv_some
#define sq_receive_deadline observed_deadline
#define sq_now_ms observed_now_ms
#include "../src/core.c"
#undef sq_recv
#undef sq_recv_some
#undef sq_receive_deadline
#undef sq_now_ms
#include <assert.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <unistd.h>

struct stqr_socket { int fd; struct sq_udp *udp; }; /* Same private POSIX port layout. */
extern int sq_recv(struct stqr_socket *, void *, size_t);
extern int sq_recv_some(struct stqr_socket *,void *,size_t);
extern stqr_u64 sq_now_ms(void);
extern void sq_receive_deadline(struct stqr_socket *,unsigned);
static stqr_u64 manual_clock,deadline;
static unsigned arms,cancels,partial_reads;
int observed_recv_some(struct stqr_socket *socket,void *p,size_t n) {partial_reads++;return sq_recv_some(socket,p,n);}
stqr_u64 observed_now_ms(void){return manual_clock?manual_clock:sq_now_ms();}
void observed_deadline(struct stqr_socket *socket,unsigned ms) {
    if(ms){arms++;deadline=observed_now_ms()+ms;}else{cancels++;deadline=0;}
    sq_receive_deadline(socket,ms);
}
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
static stqr_id request_id(int fd,unsigned expected)
{
    struct stqr_socket socket = {.fd = fd};
    stqr_u8 h[14], *body; size_t n, ext = 0; stqr_id id;
    assert(!sq_recv(&socket, h, 2));
    assert(h[0] == 0x82 && (h[1] & 128)); n = h[1] & 127;
    if (n == 126 || n == 127) { ext = n == 126 ? 2 : 8; assert(!sq_recv(&socket, h+2, ext)); n = 0; for (size_t i=0; i<ext; i++) n=(n<<8)|h[2+i]; }
    assert(n >= 20 && n <= SQ_WIRE); assert(!sq_recv(&socket, h, 4));
    body = sq_alloc(n); assert(body); assert(!sq_recv(&socket, body, n));
    for (size_t i=0; i<n; i++) body[i] ^= h[i%4];
    /* The emitted operation is the requested GET/CAS, never a durability fence. */
    assert(body[0] == 1 && body[1] == 1 && body[2] == (expected&255) && body[3] == (expected>>8));
    memcpy(id.bytes, body+4, 16); sq_free(body); return id;
}
static struct buf response(stqr_id id, const char *payload,unsigned opcode)
{
    struct buf m={0}, headers={0}, frame={0}; stqr_u8 runtime[16]={0};
    size_t n=strlen(payload);
    number(&m,1,1); number(&m,2,1); number(&m,opcode,2); put(&m,id.bytes,16);
    varint(&m,200); varint(&headers,0); blob(&m,headers.p,headers.n);
    number(&m,n,8); number(&m,0,4); put(&m,runtime,16); number(&m,0,2);
    if(opcode==0x100){number(&m,0,1); number(&m,n,8); blob(&m,payload,n);}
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
    if(eof>=2){manual_clock=1000;c->timeout=20;}
    if(eof==3){ca->capabilities=STQR_CAP_RESTART_RECONCILIATION;ca->cluster.bytes[0]=7;ca->process_boot.bytes[0]=8;ca->write_epoch.bytes[0]=9;}
    load_channel(c,ca);
    if(eof==3){stqr_options opt={0};assert(!stqr_request_id(&opt.request_id));assert(!stqr_cas_async(c,(stqr_object_id){{1}},1,0,"before",6,"after",5,&opt,completed,&ra));}
    else assert(!stqr_get_async(c,(stqr_object_id){{1}},completed,&ra));
    save_channel(c);
    load_channel(c,cb); assert(!stqr_get_async(c,(stqr_object_id){{2}},completed,&rb)); save_channel(c);
    load_channel(c,ca);
    struct buf fa=response(request_id(a[1],eof==3?0x108:0x100),eof==3?"after":"owner-A",eof==3?0x108:0x100),fb=response(request_id(b[1],0x100),"owner-B",0x100);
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
    if(!blocked){unsigned before=partial_reads;assert(!stqr_poll(c,0));assert(partial_reads==before);}
    /* Always release the peer and join, including the deliberately red gate. */
    if(eof==1)assert(!shutdown(a[1],SHUT_WR));else if(eof>=2)manual_clock=1020;else send_all(a[1],fa.p+prefix,fa.n-prefix);
    assert(!pthread_join(thread,NULL)); watch=NULL;
    if(eof) {
        if(!blocked) {assert(o.poll_result>0);assert(stqr_poll(c,0)==(eof>=2?-ETIMEDOUT:-ECONNRESET));}
        else {assert(o.poll_result==-ECONNRESET);assert(!atomic_load(&rb.called));assert(stqr_poll(c,0)>0);}
        /* Preserve the parser's timeout for reads. A submitted CAS still has
         * an unknown outcome, regardless of the receive failure's cause. */
        assert(atomic_load(&ra.called)==1&&ra.error==(eof==3?-EINPROGRESS:eof>=2?-ETIMEDOUT:-ECONNRESET));assert(!c->durability_lost);if(eof==3)assert(c->unknown_count==1);
    } else {assert(o.poll_result>0);if(!atomic_load(&ra.called))assert(stqr_poll(c,0)>0);}
    assert(atomic_load(&rb.called)==1&&!rb.error&&rb.status==200&&rb.length==7&&!memcmp(rb.payload,"owner-B",7));
    assert(atomic_load(&ra.called)==1);
    if(!eof)assert(!ra.error&&ra.status==200&&ra.length==7&&!memcmp(ra.payload,"owner-A",7));
    assert(!stqr_async_pending(c)); assert(stqr_poll(c,0)==(eof?(eof>=2?-ETIMEDOUT:-ECONNRESET):0));
    assert(atomic_load(&ra.called)==1&&atomic_load(&rb.called)==1);
    int fair=!blocked&&b_before==1&&a_before==0&&lock==0;
    stqr_close(c); close(a[1]); close(b[1]); drop(&fa); drop(&fb);
    assert(!pthread_cond_destroy(&o.changed)); assert(!pthread_mutex_destroy(&o.event)); assert(!pthread_mutex_destroy(&o.framing));
    manual_clock=0;return fair;
}
/* Byte-level framing gates use the actual parser/ports, never a fake decoder. */
static stqr_client *one_owner(int fds[2]) {
    assert(!socketpair(AF_UNIX,SOCK_STREAM,0,fds));
    stqr_client *c=sq_alloc(sizeof(*c));struct sq_channel *s=sq_alloc(sizeof(*s));assert(c&&s);
    s->socket=sq_alloc(sizeof(struct stqr_socket));assert(s->socket);s->socket->fd=fds[0];
    c->channels=s;c->channel_count=1;c->timeout=1000;load_channel(c,s);return c;
}
static struct buf raw_frame(unsigned opcode,int fin,const void *p,size_t n) {
    struct buf b={0};number(&b,(fin?128:0)|opcode,1);
    if(n<126)number(&b,n,1);
    else if(n<=65535){number(&b,126,1);number(&b,n>>8,1);number(&b,n&255,1);}
    else{number(&b,127,1);for(int i=7;i>=0;i--)number(&b,(stqr_u64)n>>(i*8),1);}
    put(&b,p,n);assert(!b.err);return b;
}
static void partial_boundaries(void) {
    const size_t sizes[]={0,7,126,65536};
    for(size_t k=0;k<sizeof(sizes)/sizeof(sizes[0]);k++) {
        size_t n=sizes[k];stqr_u8 *payload=sq_alloc(n?n:1);assert(payload);
        for(size_t i=0;i<n;i++)payload[i]=(stqr_u8)(i*17);
        struct buf frame=raw_frame(2,1,payload,n);
        size_t cuts[]={1,2,3,4,7,9,10,11,frame.n-1};
        for(size_t j=0;j<sizeof(cuts)/sizeof(cuts[0]);j++) {
            size_t cut=cuts[j];if(cut>=frame.n)continue;
            int fds[2];stqr_client *c=one_owner(fds);struct buf out={0};
            send_all(fds[1],frame.p,cut);assert(frame_recv(c,&out,1)==1&&!out.n);
            unsigned before=partial_reads;assert(frame_recv(c,&out,1)==2&&!out.n);assert(partial_reads==before+1);
            send_all(fds[1],frame.p+cut,frame.n-cut);
            /* A synchronous consumer continues a previously polled partial frame. */
            assert(!frame_recv(c,&out,(int)(j&1)));assert(out.n==n&&(!n||!memcmp(out.p,payload,n)));
            drop(&out);stqr_close(c);close(fds[1]);
        }
        drop(&frame);sq_free(payload);
    }
    puts("PARTIAL_BOUNDARIES_PASS short/16bit/64bit headers,payload,sync-after-poll");
}
static void fragments_and_controls(void) {
    int fds[2];stqr_client *c=one_owner(fds);struct buf wire={0},out={0};
    struct buf a=raw_frame(2,0,"A",1),ping=raw_frame(9,1,"ok",2),b=raw_frame(0,1,"B",1);
    put(&wire,a.p,a.n);put(&wire,ping.p,ping.n);put(&wire,b.p,b.n);
    for(size_t i=0;i<wire.n;i++) {
        send_all(fds[1],wire.p+i,1);int e=frame_recv(c,&out,1);
        if(i+1<wire.n)assert(e==1&&!out.n);else assert(!e&&out.n==2&&!memcmp(out.p,"AB",2));
    }
    struct stqr_socket peer={.fd=fds[1]};stqr_u8 pong[8];assert(!sq_recv(&peer,pong,sizeof(pong)));
    assert(pong[0]==0x8a&&pong[1]==0x82&&(pong[6]^pong[2])=='o'&&(pong[7]^pong[3])=='k');
    drop(&out);drop(&wire);drop(&a);drop(&ping);drop(&b);stqr_close(c);close(fds[1]);
    /* Standalone control completion is progress, but an empty next poll is idle. */
    c=one_owner(fds);struct buf p=raw_frame(10,1,NULL,0);send_all(fds[1],p.p,p.n);assert(stqr_poll(c,0)==1);assert(!stqr_poll(c,0));drop(&p);stqr_close(c);close(fds[1]);
    puts("PARTIAL_FRAGMENTS_PASS interleaved_ping,one_byte_progress,empty_poll_idle");
}
static void rejected_frames(void) {
    static const stqr_u8 invalid[][10]={
        {0xc2,0},{0x82,0x80},{0x80,0},{0x02,0,0x82,0},
        {0x09,0},{0x89,126,0,126},{0x82,126,0,125},
        {0x82,127,0,0,0,0,0,0,255,255},
        {0x82,127,0x80,0,0,0,0,0,0,0},{0x83,0}
    };
    for(size_t i=0;i<sizeof(invalid)/sizeof(invalid[0]);i++) {
        int fds[2];stqr_client *c=one_owner(fds);struct buf out={0};send_all(fds[1],invalid[i],sizeof(invalid[i]));
        assert(frame_recv(c,&out,1)==-EPROTO);drop(&out);stqr_close(c);close(fds[1]);
    }
    int fds[2];stqr_client *c=one_owner(fds);struct buf out={0};
    stqr_u8 pings[130];for(size_t i=0;i<sizeof(pings);i+=2){pings[i]=0x8a;pings[i+1]=0;}
    send_all(fds[1],pings,sizeof(pings));assert(frame_recv(c,&out,0)==-EPROTO);drop(&out);stqr_close(c);close(fds[1]);
    puts("PARTIAL_BOUNDS_PASS invalid_RSV/mask/opcode/length/control/fragment_count");
}
static void failed_owner_ready_peer(void) {
    for(int timed=0;timed<2;timed++) {
        int a[2],b[2];struct result ra={0},rb={0};stqr_client *c=one_owner(a);
        struct sq_channel *ca=c->active,*cb=sq_alloc(sizeof(*cb));assert(cb);
        assert(!socketpair(AF_UNIX,SOCK_STREAM,0,b));cb->socket=sq_alloc(sizeof(*cb->socket));assert(cb->socket);cb->socket->fd=b[0];ca->next=cb;c->channel_count=2;
        c->timeout=20;manual_clock=1000;
        assert(!stqr_get_async(c,(stqr_object_id){{1}},completed,&ra));save_channel(c);
        load_channel(c,cb);assert(!stqr_get_async(c,(stqr_object_id){{2}},completed,&rb));save_channel(c);load_channel(c,ca);
        struct buf fa=response(request_id(a[1],0x100),"owner-A",0x100),fb=response(request_id(b[1],0x100),"owner-B",0x100);
        send_all(a[1],fa.p,5);assert(stqr_poll(c,0)>0&&!atomic_load(&ra.called)&&!atomic_load(&rb.called));
        stqr_request_owner expected;assert(!stqr_current_owner(c,&expected));
        send_all(b[1],fb.p,fb.n);
        if(timed)manual_clock=1020;else assert(!shutdown(a[1],SHUT_WR));
        assert(stqr_poll(c,0)==(timed?-ETIMEDOUT:-ECONNRESET));
        assert(atomic_load(&ra.called)==1&&ra.error==(timed?-ETIMEDOUT:-ECONNRESET)&&atomic_load(&rb.called)==1&&!rb.error);
        assert(c->failed_owner.owner==expected.owner&&!memcmp(c->failed_owner.client.bytes,expected.client.bytes,16));
        assert(!stqr_async_pending(c));stqr_close(c);close(a[1]);close(b[1]);drop(&fa);drop(&fb);manual_clock=0;
    }
    puts("PARTIAL_ERROR_FAIRNESS_PASS EOF/timeout_ready_peer_same_sweep actual_failed_owner");
}
static void notified(void *arg){(*(unsigned *)arg)++;}
/* Only the initial readable event is external. Subsequent finite sweeps must
 * re-arm themselves even while another owner keeps reporting transport loss. */
static void failed_owner_buffered_backlog(void) {
    int a[2],b[2];stqr_client *c=one_owner(a);struct result failed={0},ready[3]={{0}};
    struct sq_channel *ca=c->active,*cb=sq_alloc(sizeof(*cb));assert(cb);
    assert(!socketpair(AF_UNIX,SOCK_STREAM,0,b));cb->socket=sq_alloc(sizeof(*cb->socket));assert(cb->socket);
    cb->socket->fd=b[0];ca->next=cb;c->channel_count=2;
    assert(!stqr_get_async(c,(stqr_object_id){{1}},completed,&failed));save_channel(c);
    load_channel(c,cb);
    for(unsigned i=0;i<3;i++) {
        assert(!stqr_get_async(c,(stqr_object_id){{2}},completed,&ready[i]));
        struct buf reply=response(request_id(b[1],0x100),"ready",0x100);
        send_all(b[1],reply.p,reply.n);drop(&reply);
    }
    save_channel(c);load_channel(c,ca);assert(!shutdown(a[1],SHUT_WR));
    unsigned wakes=1,turns=0;stqr_set_readable_handler(c,notified,&wakes);
    while(wakes) {
        wakes--;assert(++turns<=4);
        assert(stqr_poll(c,0)==-ECONNRESET);
    }
    assert(turns==4&&atomic_load(&failed.called)==1);
    for(unsigned i=0;i<3;i++)assert(atomic_load(&ready[i].called)==1&&!ready[i].error);
    assert(!stqr_async_pending(c));stqr_close(c);close(a[1]);close(b[1]);
    puts("PARTIAL_FAILED_OWNER_BACKLOG_PASS finite_event_driven_sweeps_no_idle_spin");
}
/* Supply an already negotiated replacement socket to the actual public finish
 * operation. Existing live-server tests separately cover HTTP/auth negotiation. */
static void replace_owner(stqr_client *c,const stqr_request_owner *ticket,int fd) {
    stqr_owner_reconnect *p=NULL;assert(!stqr_owner_reconnect_begin(c,ticket,&p)&&p);
    stqr_client *d=p->dial;d->socket=sq_alloc(sizeof(*d->socket));assert(d->socket);d->socket->fd=fd;d->scope_session=100+ticket->owner;
    p->waited=1;p->result=0;assert(!stqr_owner_reconnect_finish(c,p));
}
static void multiple_failed_owners(void) {
    int a[2],b[2],z[2];struct result ra={0},rb={0},rz={0};stqr_client *c=one_owner(a);
    struct sq_channel *ca=c->active,*cb=sq_alloc(sizeof(*cb)),*cz=sq_alloc(sizeof(*cz));assert(cb&&cz);
    assert(!socketpair(AF_UNIX,SOCK_STREAM,0,b));assert(!socketpair(AF_UNIX,SOCK_STREAM,0,z));
    cb->socket=sq_alloc(sizeof(*cb->socket));cz->socket=sq_alloc(sizeof(*cz->socket));assert(cb->socket&&cz->socket);cb->socket->fd=b[0];cz->socket->fd=z[0];ca->next=cz;cz->next=cb;c->channel_count=3;
    stqr_request_owner ta,tz;
    assert(!stqr_get_async(c,(stqr_object_id){{1}},completed,&ra));assert(!stqr_current_owner(c,&ta));save_channel(c);
    load_channel(c,cz);assert(!stqr_get_async(c,(stqr_object_id){{3}},completed,&rz));assert(!stqr_current_owner(c,&tz));save_channel(c);
    load_channel(c,cb);assert(!stqr_get_async(c,(stqr_object_id){{2}},completed,&rb));save_channel(c);load_channel(c,ca);
    struct buf fa=response(request_id(a[1],0x100),"owner-A",0x100),fz=response(request_id(z[1],0x100),"owner-C",0x100),fb=response(request_id(b[1],0x100),"owner-B",0x100);
    send_all(a[1],fa.p,5);send_all(z[1],fz.p,5);assert(stqr_poll(c,0)>0);assert(!shutdown(a[1],SHUT_WR));assert(!shutdown(z[1],SHUT_WR));send_all(b[1],fb.p,fb.n);
    assert(stqr_poll(c,0)==-ECONNRESET);assert(atomic_load(&rb.called)==1&&!rb.error&&atomic_load(&ra.called)==1&&atomic_load(&rz.called)==1);
    stqr_request_owner failed;assert(!stqr_failed_owner(c,&failed)&&failed.owner==ta.owner);
    /* Repeated reports while another dial owns the notification are not ACKs. */
    assert(stqr_poll(c,0)==-ECONNRESET);assert(!stqr_failed_owner(c,&failed)&&failed.owner==ta.owner);
    unsigned wakes=0;stqr_set_readable_handler(c,notified,&wakes);
    int anew[2],znew[2];assert(!socketpair(AF_UNIX,SOCK_STREAM,0,anew));replace_owner(c,&ta,anew[0]);assert(wakes==1);
    /* No new TCP edge: the replacement's notification prompts the next poll,
     * which still reports C while preserving the healthy owner's result. */
    assert(stqr_poll(c,0)==-ECONNRESET);assert(!stqr_failed_owner(c,&failed)&&failed.owner==tz.owner);
    assert(!socketpair(AF_UNIX,SOCK_STREAM,0,znew));replace_owner(c,&tz,znew[0]);assert(wakes==2&&!stqr_poll(c,0));
    assert(atomic_load(&ra.called)==1&&atomic_load(&rb.called)==1&&atomic_load(&rz.called)==1);
    /* Explicit whole-client reset clears old-incarnation receive notices. */
    assert(!shutdown(anew[1],SHUT_WR));assert(stqr_poll(c,0)==-ECONNRESET);disconnect_channels(c);
    assert(stqr_poll(c,0)==-ENOTCONN);
    stqr_close(c);close(a[1]);close(b[1]);close(z[1]);close(anew[1]);close(znew[1]);drop(&fa);drop(&fb);drop(&fz);
    puts("PARTIAL_MULTI_OWNER_PASS two_failures healthy_peer first_ticket_retained replacement_wakes_next bulk_reset");
}
/* A silent socket has no partial frame and no second readable edge.
 * An event-driven mount must still wake, preserving a submitted CAS as
 * uncertain. More submissions cannot move the first reply's deadline. */
static void silent_owner(void) {
    int a[2], b[2]; unsigned wakes=0;
    struct result read={0},write={0},peer={0};
    stqr_client *c=one_owner(a);
    struct sq_channel *ca=c->active,*cb=sq_alloc(sizeof(*cb));assert(cb);
    assert(!socketpair(AF_UNIX,SOCK_STREAM,0,b));
    cb->socket=sq_alloc(sizeof(*cb->socket));assert(cb->socket);cb->socket->fd=b[0];
    ca->next=cb;c->channel_count=2;
    c->bucket.bytes[0]=7;ca->node.bytes[0]=1;cb->node.bytes[0]=2;
    ca->capabilities=STQR_CAP_RESTART_RECONCILIATION;
    ca->cluster.bytes[0]=7;ca->process_boot.bytes[0]=8;ca->write_epoch.bytes[0]=9;
    load_channel(c,ca);
    c->timeout=20;manual_clock=1000;
    stqr_set_readable_handler(c,notified,&wakes);
    assert(!stqr_get_async(c,(stqr_object_id){{1}},completed,&read));
    request_id(a[1],0x100);
    assert(deadline==1020);
    manual_clock=1010;
    stqr_options opt={0};assert(!stqr_request_id(&opt.request_id));
    assert(!stqr_cas_async(c,(stqr_object_id){{2}},1,0,"old",3,"new",3,&opt,completed,&write));
    request_id(a[1],0x108);
    assert(deadline==1020);
    stqr_request_owner owner;assert(!stqr_current_owner(c,&owner));
    save_channel(c);load_channel(c,cb);
    assert(!stqr_get_async(c,(stqr_object_id){{3}},completed,&peer));
    struct buf reply=response(request_id(b[1],0x100),"ready",0x100);
    save_channel(c);load_channel(c,ca);
    assert(!stqr_poll(c,0));
    manual_clock=1020;
    send_all(b[1],reply.p,reply.n);
    assert(stqr_poll(c,0)==-ETIMEDOUT);
    assert(c->failed_owner.owner==owner.owner);
    assert(read.called && read.error==-ETIMEDOUT);
    assert(write.called && write.error==-EINPROGRESS && c->unknown_count==1);
    assert(peer.called && !peer.error && peer.length==5 && !memcmp(peer.payload,"ready",5));
    assert(!stqr_async_pending(c) && !deadline);
    drop(&reply);stqr_close(c);close(a[1]);close(b[1]);manual_clock=0;
}
static void inactivity_and_reuse(void) {
    int fds[2];stqr_client *c=one_owner(fds);struct buf out={0};c->timeout=20;manual_clock=1000;
    stqr_u8 first=0x82;send_all(fds[1],&first,1);assert(frame_recv(c,&out,1)==1&&deadline==1020);
    unsigned before=arms;manual_clock=1010;assert(frame_recv(c,&out,1)==2&&arms==before);
    stqr_u8 length=3;manual_clock=1019;send_all(fds[1],&length,1);assert(frame_recv(c,&out,1)==1&&deadline==1039&&arms==before+1);
    manual_clock=1030;assert(frame_recv(c,&out,1)==2);
    manual_clock=1039;assert(frame_recv(c,&out,1)==-ETIMEDOUT);
    /* Normal owner-failure cleanup cancels the registered inactivity wakeup. */
    before=cancels;broken(c);assert(!deadline&&cancels>before);close(fds[1]);
    /* Reuse the same owner slot for a fresh socket: old partial header cannot
     * become a prefix of this new complete frame. */
    int replacement[2];assert(!socketpair(AF_UNIX,SOCK_STREAM,0,replacement));
    c->active->socket=sq_alloc(sizeof(struct stqr_socket));assert(c->active->socket);c->active->socket->fd=replacement[0];
    load_channel(c,c->active);struct buf fresh=raw_frame(2,1,"fresh",5);send_all(replacement[1],fresh.p,fresh.n);
    assert(!frame_recv(c,&out,1)&&out.n==5&&!memcmp(out.p,"fresh",5)&&!deadline);
    drop(&out);drop(&fresh);stqr_close(c);close(replacement[1]);manual_clock=0;
    puts("PARTIAL_DEADLINE_PASS inactivity_refresh,empty_poll_no_rearm,disconnect_cancel,owner_reuse");
}
int main(int argc,char **argv)
{
    int require_fair=argc==2&&!strcmp(argv[1],"--require-fair"); assert(argc==1||require_fair);
    int fair=one_case(0);
    if(require_fair&&!fair){fputs("FAIL: ready owner B was blocked behind owner A partial frame\n",stderr);return 1;}
    (void)one_case(1);assert(one_case(2));assert(one_case(3));partial_boundaries();fragments_and_controls();rejected_frames();failed_owner_ready_peer();failed_owner_buffered_backlog();multiple_failed_owners();inactivity_and_reuse();silent_owner();
    puts("PARTIAL_OWNER_FRAME_PASS: owner progress, payloads and EOF callbacks exactly once"); return 0;
}
