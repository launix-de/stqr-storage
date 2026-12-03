/* SPDX-License-Identifier: GPL-3.0-only */
/* Exact buffered decoders: no success before the complete END digest. */
#include "../src/core.c"
#include <assert.h>
#include <stdio.h>
static void info_wire(struct buf *b,stqr_u64 n){number(b,n,8);number(b,0,1);number(b,0,4);put(b,(stqr_u8[16]){0},16);number(b,0,1);number(b,1,2);}
static void begin(struct download *s,int trailer,const void *data,size_t n){struct buf b={0};stqr_u8 hash[32];assert(!sq_hash(256,data,n,hash));number(&b,n,8);if(!trailer)put(&b,hash,32);number(&b,0,1);number(&b,0,1);assert(!stream_push(s,13,&b,trailer));drop(&b);}
static void chunk(struct download *s,const void *data,size_t n){struct buf b={0};number(&b,0,8);number(&b,0,8);blob(&b,data,n);assert(!stream_push(s,5,&b,0));drop(&b);}
static int end(struct download *s,const void *data,size_t n,int bad,int truncate){struct buf b={0};stqr_u8 hash[32];int e;assert(!sq_hash(256,data,n,hash));hash[0]^=bad;number(&b,n,8);put(&b,hash,truncate?31:32);e=stream_push(s,6,&b,0);drop(&b);return e;}
static void vector(int trailer,size_t n){const char *data="payload";struct sq_async p={.sent_capabilities=trailer?STQR_CAP_DIGEST_TRAILER:0,.op=0x100};stqr_client c={0};struct buf b={0};void *out=NULL;size_t actual=999;stqr_info info;
 begin(&p.stream,trailer,data,n);if(n)chunk(&p.stream,data,n);assert(!p.stream.ended);assert(!end(&p.stream,data,n,0,0));info_wire(&b,n);number(&b,trailer?2:1,1);number(&b,n,8);if(!trailer)put(&b,p.stream.digest,32);blob(&b,NULL,0);assert(!async_decode_get(&c,&p,&b,&out,&actual,&info));assert(actual==n&&(!n||!memcmp(out,data,n)));sq_free(out);drop(&b);
}
/* Two owners may negotiate different encodings and finish in either order.
 * Dispatch must use each request's captured capabilities, not the current
 * connection's HELLO, and must not expose bytes before its final response. */
struct dispatch_result { unsigned calls; int error; size_t length; char bytes[16]; };
static void dispatch_complete(void *arg,int error,int status,void *data,size_t n,const stqr_info *info) {
 struct dispatch_result *r=arg;
 assert(status==200&&info&&n<=sizeof(r->bytes));
 r->calls++;r->error=error;r->length=n;if(n)memcpy(r->bytes,data,n);sq_free(data);
}
static stqr_id dispatch_ticket(stqr_client *c,unsigned id,int trailer,struct dispatch_result *r) {
 struct sq_async *p=sq_alloc(sizeof(*p));assert(p);
 p->id.bytes[0]=(stqr_u8)id;p->op=p->wire_op=0x100;
 p->sent_capabilities=trailer?STQR_CAP_DIGEST_TRAILER:0;
 p->complete=dispatch_complete;p->arg=r;
 unsigned bucket=async_hash(p->id.bytes);p->next=c->async[bucket];c->async[bucket]=p;c->async_count++;
 return p->id;
}
static void dispatch_frame(stqr_client *c,stqr_id id,unsigned op,int trailer,const char *data,size_t n) {
 struct buf b={0};stqr_u8 hash[32];assert(!sq_hash(256,data,n,hash));put(&b,id.bytes,16);
 if(op==13){number(&b,n,8);if(!trailer)put(&b,hash,32);number(&b,0,1);number(&b,0,1);}
 else if(op==5){number(&b,0,8);number(&b,0,8);blob(&b,data,n);}
 else{assert(op==6);number(&b,n,8);put(&b,hash,32);}
 assert(async_dispatch(c,3,op,id.bytes,&b)==1);drop(&b);
}
static void dispatch_response(stqr_client *c,stqr_id id,int trailer,const char *data,size_t n) {
 struct buf b={0},headers={0};stqr_u8 hash[32];assert(!sq_hash(256,data,n,hash));
 varint(&b,200);varint(&headers,0);blob(&b,headers.p,headers.n);info_wire(&b,n);
 number(&b,trailer?2:1,1);number(&b,n,8);if(!trailer)put(&b,hash,32);blob(&b,NULL,0);
 assert(async_dispatch(c,2,0x100,id.bytes,&b)==1);drop(&b);drop(&headers);
}
static void interleaved_owner_streams(void) {
 stqr_client c={0};struct dispatch_result modern={0},legacy={0};
 stqr_id a=dispatch_ticket(&c,1,1,&modern),b=dispatch_ticket(&c,2,0,&legacy);
 dispatch_frame(&c,a,13,1,"new",3);dispatch_frame(&c,b,13,0,"old",3);
 dispatch_frame(&c,b,5,0,"old",3);dispatch_frame(&c,a,5,1,"new",3);
 dispatch_frame(&c,a,6,1,"new",3);dispatch_frame(&c,b,6,0,"old",3);
 assert(!modern.calls&&!legacy.calls&&c.async_count==2);
 c.capabilities=STQR_CAP_DIGEST_TRAILER;dispatch_response(&c,b,0,"old",3);
 assert(legacy.calls==1&&!legacy.error&&legacy.length==3&&!memcmp(legacy.bytes,"old",3));
 assert(!modern.calls&&c.async_count==1);
 c.capabilities=0;dispatch_response(&c,a,1,"new",3);
 assert(modern.calls==1&&!modern.error&&modern.length==3&&!memcmp(modern.bytes,"new",3));
 assert(!c.async_count);
}
int main(void){interleaved_owner_streams();for(int t=0;t<2;t++){vector(t,7);vector(t,0);}struct download s={0};begin(&s,1,"abc",3);chunk(&s,"abc",3);assert(end(&s,"abc",3,1,0)==-EBADMSG&&!s.ended);assert(end(&s,"abc",3,0,1)==-EPROTO&&!s.ended);drop(&s.data);
 {struct sq_async p={.op=0x100};stqr_client c={0};struct buf b={0};void *out=NULL;size_t n=0;stqr_info info;info_wire(&b,0);number(&b,2,1);number(&b,0,8);blob(&b,NULL,0);assert(async_decode_get(&c,&p,&b,&out,&n,&info)==-EPROTO&&!out);drop(&b);}
 {struct buf legacy={0},modern={0},scan;stqr_u8 hash[32];assert(!sq_hash(256,"abc",3,hash));put(&legacy,"prefix",6);number(&legacy,1,1);number(&legacy,3,8);put(&legacy,hash,32);blob(&legacy,NULL,0);assert(!trailer_upload_header(&modern,&legacy,3));assert(legacy.n==48&&modern.n==16&&!memcmp(modern.p,"prefix",6));scan=modern;scan.pos=6;assert(readnum(&scan,1)==2&&readnum(&scan,8)==3);size_t n;readblob(&scan,&n);assert(!n&&!done(&scan));drop(&legacy);drop(&modern);}
 /* Ranged payload length is the readable suffix, not the requested length. */
 {struct sq_async p={.op=0x101,.offset=3,.length=8,.sent_capabilities=STQR_CAP_DIGEST_TRAILER};stqr_client c={0};struct buf b={0};void *out=NULL;size_t n=0;stqr_info info;begin(&p.stream,1,"xy",2);chunk(&p.stream,"xy",2);assert(!end(&p.stream,"xy",2,0,0));info_wire(&b,5);number(&b,3,8);number(&b,2,8);number(&b,5,8);number(&b,2,1);number(&b,2,8);blob(&b,NULL,0);assert(!async_decode_get(&c,&p,&b,&out,&n,&info));assert(n==2&&!memcmp(out,"xy",2));sq_free(out);drop(&b);}
 /* Missing END, wrong final mode, wrong chunk offsets and truncated input fail. */
 {struct sq_async p={.op=0x100,.sent_capabilities=STQR_CAP_DIGEST_TRAILER};stqr_client c={0};struct buf b={0};void *out=NULL;size_t n=0;stqr_info info;begin(&p.stream,1,"x",1);chunk(&p.stream,"x",1);info_wire(&b,1);number(&b,2,1);number(&b,1,8);blob(&b,NULL,0);assert(async_decode_get(&c,&p,&b,&out,&n,&info)==-EPROTO&&!out);b.pos=0;assert(!end(&p.stream,"x",1,0,0));p.stream.digest_trailer=0;assert(async_decode_get(&c,&p,&b,&out,&n,&info)==-EPROTO&&!out);drop(&b);drop(&p.stream.data);}
 {struct download d={0};struct buf b={0};begin(&d,1,"x",1);number(&b,0,8);number(&b,1,8);blob(&b,"x",1);assert(stream_push(&d,5,&b,1)==-EPROTO&&!d.data.n);drop(&b);assert(end(&d,"x",1,0,0)==-EPROTO);drop(&d.data);}
 puts("DIGEST_TRAILER_PASS");return 0;}
