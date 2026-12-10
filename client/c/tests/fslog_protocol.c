/* SPDX-License-Identifier: GPL-3.0-only */
/* Exercise the exact SDK decoders, including transactional publication. */
#include "../src/core.c"
#include <assert.h>
#include <stdio.h>
static void info_wire(struct buf *b,stqr_u64 n){number(b,n,8);number(b,0,1);number(b,0,4);put(b,(stqr_u8[16]){0},16);number(b,1,2);}
static void entry(struct buf *b,unsigned id){stqr_u8 bytes[32]={0};bytes[0]=id;put(b,bytes,32);number(b,3,8);}
static struct buf access_wire(stqr_client *c,unsigned rights,unsigned boolean_value){struct buf b={0};put(&b,c->bucket.bytes,16);number(&b,1,8);blob(&b,"log",3);number(&b,0,1);for(unsigned i=0;i<4;i++)number(&b,0,1);for(unsigned i=0;i<3;i++)number(&b,0,2);number(&b,0,1);number(&b,0,2);number(&b,0,8);number(&b,boolean_value,1);number(&b,0,8);number(&b,1,1);number(&b,0,8);number(&b,0,4);number(&b,rights,4);return b;}
static void completed(void *arg,int error,int status,void *data,size_t n,const stqr_info *info){(void)status;(void)data;(void)n;(void)info;*(int *)arg=error;}
static void append_reply(stqr_u64 object_size,stqr_u64 result_offset,int expected){
 stqr_client c={0};struct sq_async *p=sq_alloc(sizeof(*p));struct buf b={0};stqr_u64 start=999;int error=999;stqr_id id={{1}};
 memset(p,0,sizeof(*p));p->id=id;p->op=p->wire_op=0x104;p->length=3;p->append_start=&start;p->complete=completed;p->arg=&error;c.async[async_hash(id.bytes)]=p;c.async_count=1;
 varint(&b,200);blob(&b,"\0",1);info_wire(&b,object_size);number(&b,result_offset,8);
 assert(async_dispatch(&c,2,0x104,id.bytes,&b)==1);assert(error==expected);assert(start==(expected?999:result_offset));assert(!c.async_count);drop(&b);
}
int main(void){stqr_client c={0};stqr_object_page page={0};struct sq_async p={.page=&page,.length=256};struct buf b={0};stqr_u32 rights=999;
 number(&b,2,4);entry(&b,1);entry(&b,2);number(&b,1,1);put(&b,(stqr_u8[32]){2},32);
 assert(!async_decode_page(&c,&p,&b));assert(page.count==2&&page.more&&page.next.bytes[0]==2&&page.entries[0].length==3);stqr_object_page_free(&page);drop(&b);
 number(&b,2,4);entry(&b,1);entry(&b,1);number(&b,0,1);assert(async_decode_page(&c,&p,&b)==-EPROTO);assert(!page.entries&&!page.count);drop(&b);
 number(&b,1,4);entry(&b,2);number(&b,1,1);put(&b,(stqr_u8[32]){1},32);assert(async_decode_page(&c,&p,&b)==-EPROTO);assert(!page.entries);drop(&b);
 /* The continuation may advance across invisible objects, but never backwards. */
 p.offset=1;put(&p.body,(stqr_u8[81]){0},81);put(&p.body,(stqr_u8[32]){2},32);
 number(&b,1,4);entry(&b,2);number(&b,0,1);assert(async_decode_page(&c,&p,&b)==-EPROTO);assert(!page.entries);drop(&b);drop(&p.body);
 p.permissions=&rights;b=access_wire(&c,4,0);assert(!async_decode_access(&c,&p,&b)&&rights==4);drop(&b);
 rights=999;b=access_wire(&c,16,0);assert(async_decode_access(&c,&p,&b)==-EPROTO&&rights==999);drop(&b);
 b=access_wire(&c,4,2);assert(async_decode_access(&c,&p,&b)==-EPROTO&&rights==999);drop(&b);
 { struct buf wire={0};stqr_options o={.request_id={{1}},.has_length=1,.length=123,.absent=1};assert(!options(&wire,&o));assert(boolean(&wire)==1&&readnum(&wire,8)==123&&boolean(&wire)==1&&boolean(&wire)==0&&!done(&wire));drop(&wire);}
 append_reply(8,5,0);append_reply(9,5,-EPROTO);append_reply(4,5,-EPROTO);
 puts("FSLOG_PROTOCOL_PASS");return 0;}
