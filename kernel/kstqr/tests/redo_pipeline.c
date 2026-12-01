/* SPDX-License-Identifier: GPL-3.0-only */
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
typedef uint8_t u8;typedef uint64_t u64;
typedef struct{u8 bytes[32];}stqr_object_id;
typedef struct{u8 bytes[16];}stqr_id;
typedef struct{int accepted,absent;stqr_id request_id;}stqr_options;
#define SQ_CHUNK (1U<<20)
#define GFP_NOFS 0
#define STQR_CAP_CONNECTION_SYNC 1
#define min_t(t,a,b) ((t)(a)<(t)(b)?(t)(a):(t)(b))
#define kcalloc(n,s,f) calloc(n,s)
#define kfree free
struct buf{u8*p;size_t n;int err;};
struct ks_rpc{bool receive_started;void*client;int lock;};
struct ks_fs{struct ks_rpc rpc;u8*raw;size_t size,expected,submitted,completed,serial,published,fail_at;};
struct ks_edit_completion{stqr_object_id id;const void*data;size_t size;bool full,submitted;stqr_options options;};
static unsigned random_id;
static int sq_random(void*p,size_t n){memset(p,0,n);*(u8*)p=(u8)++random_id;return 0;}
static int stqr_request_id(stqr_id*p){return sq_random(p,sizeof(*p));}
static unsigned stqr_capabilities(void*c){(void)c;return STQR_CAP_CONNECTION_SYNC;}
static struct ks_rpc*ks_rpc_lock(struct ks_fs*f,stqr_object_id id){(void)id;assert(!f->rpc.lock);f->rpc.lock=1;return &f->rpc;}
static void mutex_unlock(int*p){assert(*p);*p=0;}
static void put(struct buf*b,const void*p,size_t n){u8*q=realloc(b->p,b->n+n);assert(q);b->p=q;memcpy(q+b->n,p,n);b->n+=n;}
static void number(struct buf*b,u64 v,unsigned n){u8 p[8];assert(n<=8);for(unsigned i=0;i<n;i++)p[i]=(u8)(v>>(i*8));put(b,p,n);}
static void drop(struct buf*b){free(b->p);memset(b,0,sizeof(*b));}
static int edit_submit(struct ks_fs*f,struct ks_edit_completion*j){
 assert(j->full&&j->options.accepted&&j->options.absent&&!f->published);
 assert(j->data>= (void*)f->raw && (uintptr_t)j->data+j->size<= (uintptr_t)f->raw+f->size);
 if(f->fail_at && f->submitted==f->fail_at)return -ENOSPC;
 j->submitted=true;f->submitted++;return 0;
}
static int edit_complete(struct ks_fs*f,struct ks_edit_completion*j){
 assert(j->submitted&&!f->published);
 if(f->submitted!=f->expected){fputs("ACK_WAIT_BEFORE_WINDOW\n",stderr);return -EDEADLK;}
 f->completed++;return 0;
}
static int cas_object(struct ks_fs*f,stqr_object_id id,const void*p,size_t n,const void*before,size_t old,bool absent){
 (void)id;(void)before;assert(!old&&absent);
 if((uintptr_t)p>=(uintptr_t)f->raw && (uintptr_t)p<(uintptr_t)f->raw+f->size){assert(!f->rpc.receive_started);f->serial++;return 0;}
 assert(n==15+f->expected*32&&!memcmp(p,"STFJ\1\0",6));
 assert(f->rpc.receive_started?(f->submitted==f->expected&&f->completed==f->expected):(f->serial==f->expected));f->published++;return 0;
}
#include "redo_pipeline_actual.h"
static void run(bool capable,bool failure){
 struct ks_fs f={0};stqr_object_id id={{250}};
 f.size=8*SQ_CHUNK;f.raw=calloc(1,f.size);assert(f.raw);f.rpc.receive_started=capable;
 f.expected=failure?2:8;f.fail_at=failure?2:0;
 struct buf raw={f.raw,f.size,0};int error=intent_store_at(&f,&raw,id);
 if(failure){assert(error==-ENOSPC&&f.completed==2&&!f.published);}
 else {if(error){fprintf(stderr,"PIPELINE_RESULT %d\n",error);exit(1);}assert(f.published==1);}
 free(f.raw);
}
int main(void){run(true,false);run(false,false);run(true,true);puts("KERNEL_REDO_PIPELINE_PASS before-first-ACK, legacy fallback and drain-on-error");return 0;}
