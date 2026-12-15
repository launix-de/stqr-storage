/* SPDX-License-Identifier: GPL-3.0-only */
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <errno.h>
typedef uint8_t u8;typedef uint32_t u32;typedef uint64_t u64;
typedef struct{u8 bytes[16];}stqr_id;typedef struct{u8 bytes[32];}stqr_object_id;
static const stqr_object_id ks_root_id={{250}};
typedef struct{stqr_id subscription;u64 cursor;}stqr_proof;
typedef struct{u64 length;stqr_proof proof;}stqr_info;
typedef struct{stqr_id subscription;u64 cursor,offset,length;unsigned parts,part,change;const void*data;size_t size;}stqr_update;
struct mutex{bool held;};struct completion{bool done;};
struct list_head{struct list_head*next,*prev;};
struct cached_inode{struct list_head lru;int hash,subscription_hash;stqr_object_id id;stqr_id subscription;stqr_info info;u64 cursor;void*raw;size_t size;bool valid,ready,early,loading;};
struct ks_cache;
struct ks_fs{struct ks_cache*cache;size_t cache_budget;bool stopping;u64 cache_subscribes,cache_hits,cache_misses;unsigned invalidations,rearms;};
typedef struct{unsigned capabilities;}stqr_client;
struct ks_cache{struct ks_fs*fs;struct mutex lock,wire;struct list_head lru;stqr_client*client;unsigned count;size_t bytes;bool shared,available;int objects,subscriptions;};
struct ks_subscribe_result{struct completion done;int error;void*data;size_t size;stqr_info info;};
#define GFP_NOFS 0
#define STQR_CAP_SUBSCRIPTIONS 1
#define STQR_CAP_SHARE (1U << 28)
#define STQR_UPDATE_REPLACE 0
#define READ_ONCE(x) (x)
#define atomic64_inc(p) (++*(p))
#define container_of(p,t,m) ((t*)((char*)(p)-offsetof(t,m)))
static void mutex_lock(struct mutex*m){assert(!m->held);m->held=true;}
static void mutex_unlock(struct mutex*m){assert(m->held);m->held=false;}
static struct mutex*cache_wire(struct ks_cache*c){return &c->wire;}
static void init_list(struct list_head*h){h->next=h->prev=h;}
static void list_add_tail(struct list_head*n,struct list_head*h){n->prev=h->prev;n->next=h;h->prev->next=n;h->prev=n;}
static void list_del(struct list_head*n){n->prev->next=n->next;n->next->prev=n->prev;}
static void list_move_tail(struct list_head*n,struct list_head*h){list_del(n);list_add_tail(n,h);}
#define list_first_entry(h,t,m) container_of((h)->next,t,m)
#define list_for_each_entry(e,h,m) for(struct list_head*_it=(h)->next;_it!=(h)&&((e)=container_of(_it,struct cached_inode,m),1);_it=_it->next)
#define hash_add(t,h,key) ((void)(t),(void)(h),(void)(key))
#define hash_for_each_possible(t,e,m,key) for(struct list_head*_it=((void)(t),(void)(key),c->lru.next);_it!=&c->lru&&((e)=container_of(_it,struct cached_inode,lru),1);_it=_it->next)
static bool fail_descriptor_alloc;
static void*kzalloc(size_t n,int flags){(void)flags;if(fail_descriptor_alloc)return NULL;return calloc(1,n);}
static void *sq_alloc(size_t n) { return calloc(1,n?n:1); }
#define sq_free free
#define kfree free
static unsigned next_sid,submits,pending_count;static bool nested_loss,stop_on_reply;static size_t reply_size=4;static int reply_error;
static struct ks_fs*active_fs;
static void discard_data(struct ks_cache*c,struct cached_inode*e){assert(c->bytes>=e->size);c->bytes-=e->size;free(e->raw);e->raw=NULL;e->size=0;e->valid=false;}
static struct cached_inode*find(struct ks_cache*c,stqr_object_id id){struct cached_inode*e;list_for_each_entry(e,&c->lru,lru)if(!memcmp(e->id.bytes,id.bytes,32))return e;return NULL;}
static void remove_entry(struct ks_cache*c,struct cached_inode*e,bool absent){(void)absent;assert(c->wire.held);mutex_lock(&c->lock);discard_data(c,e);list_del(&e->lru);assert(c->count);c->count--;c->bytes-=sizeof(*e);mutex_unlock(&c->lock);free(e);}
static void ks_queue_invalidation(struct ks_fs*f,const stqr_object_id*id){if(!id){f->invalidations++;if(f->cache->available){assert(!f->cache->lock.held);f->rearms++;}}}
static u32 object_hash(stqr_object_id id){return id.bytes[0];}
static u32 subscription_hash(stqr_id id){return id.bytes[0];}
static unsigned stqr_capabilities(stqr_client*c){return c->capabilities;}
static int stqr_request_id(stqr_id*id){memset(id,0,sizeof(*id));unsigned n=++next_sid;memcpy(id->bytes,&n,sizeof(n));return 0;}
static void init_completion(struct completion*c){c->done=false;}
static void complete(struct completion*c){assert(!c->done);c->done=true;}
typedef void(*complete_fn)(void*,int,int,void*,size_t,const stqr_info*);
struct pending{complete_fn fn;void*arg;u64*cursor;};static struct pending pending[8];
static int stqr_subscribe_async(stqr_client*c,stqr_object_id id,stqr_id sid,u64*cursor,complete_fn fn,void*arg){(void)c;(void)id;(void)sid;assert(active_fs->cache->wire.held);assert(pending_count<8);pending[pending_count++]=(struct pending){fn,arg,cursor};submits++;return 0;}
static int stqr_subscribe(stqr_client*c,stqr_object_id id,stqr_id sid,int a,int b,int d,void*r,void**raw,size_t*size,stqr_info*info,u64*cursor){(void)c;(void)id;(void)sid;(void)a;(void)b;(void)d;(void)r;(void)raw;(void)size;(void)info;(void)cursor;return -ENOTCONN;}
static unsigned share_reads;
static int stqr_share_read_async(stqr_client *c, stqr_object_id id, stqr_id sid,
                                 u64 *cursor, complete_fn fn, void *arg)
{
    assert(c->capabilities & STQR_CAP_SHARE);
    share_reads++;
    return stqr_subscribe_async(c, id, sid, cursor, fn, arg);
}
static int stqr_share(stqr_client *c, stqr_object_id id, stqr_id sid, int write,
                      void **raw, size_t *size, stqr_info *info, u64 *cursor)
{
    assert(!write && (c->capabilities & STQR_CAP_SHARE));
    return stqr_subscribe(c, id, sid, 0, 0, 0, NULL, raw, size, info, cursor);
}
static void wait_for_completion(struct completion*done);
#include "shared_cache_recovery_actual.h"
static void lose(void){struct ks_cache*c=active_fs->cache;mutex_lock(&c->wire);update(c,NULL);mutex_unlock(&c->wire);assert(!c->available);}
static void finish(struct pending p){if(stop_on_reply){active_fs->stopping=true;stop_on_reply=false;}void*data=NULL;stqr_info info={.length=reply_size};if(!reply_error){data=malloc(reply_size?reply_size:1);assert(data);memset(data,'n',reply_size);}*p.cursor=1;mutex_lock(&active_fs->cache->wire);p.fn(p.arg,reply_error,200,data,reply_size,&info);mutex_unlock(&active_fs->cache->wire);}
static int get(unsigned id){stqr_object_id key={0};memcpy(key.bytes,&id,sizeof(id));void*raw=NULL;size_t n=0;stqr_info info;int err=ks_cache_get(active_fs,key,&raw,&n,&info);if(!err){assert(n==reply_size);for(size_t i=0;i<n;i++)assert(((char*)raw)[i]=='n');}free(raw);return err;}
static void wait_for_completion(struct completion*done){assert(!active_fs->cache->wire.held);assert(pending_count);struct pending p=pending[--pending_count];if(nested_loss){nested_loss=false;lose();assert(!get(4));assert(active_fs->cache->available);assert(find(active_fs->cache,(stqr_object_id){{4}})->valid);}finish(p);assert(done->done);}
static void clear(struct ks_cache*c){while(c->lru.next!=&c->lru){struct cached_inode*e=list_first_entry(&c->lru,struct cached_inode,lru);mutex_lock(&c->wire);remove_entry(c,e,false);mutex_unlock(&c->wire);}assert(!c->count&&!c->bytes);}
int main(void){
 stqr_client client={.capabilities=STQR_CAP_SUBSCRIPTIONS};struct ks_fs f={.cache_budget=8U<<20};struct ks_cache c={.fs=&f,.client=&client,.shared=true,.available=true};init_list(&c.lru);f.cache=&c;active_fs=&f;assert(stqr_capabilities(&client)==STQR_CAP_SUBSCRIPTIONS);
 assert(!get(1));assert(submits==1&&f.cache_hits==0);assert(!get(1));assert(f.cache_hits==1&&submits==1);
 lose();assert(!find(&c,(stqr_object_id){{1}})->valid);assert(!get(2));assert(c.available&&f.rearms==1);assert(!get(2));assert(submits==2&&f.cache_hits==2);
 // A previously READY subscription can still deliver a queued push after
 // another owner supplied fresh coverage. Early only guards loading ACKs:
 // the existing valid-bit guard must also prevent old ready data resurrection.
 struct cached_inode*old=find(&c,(stqr_object_id){{1}}),*fresh=find(&c,(stqr_object_id){{2}});
 assert(old&&old->ready&&!old->valid&&fresh&&fresh->valid);
 stqr_id fresh_sid=fresh->subscription;u64 fresh_cursor=fresh->cursor;
 stqr_update late={.subscription=old->subscription,.cursor=old->cursor+1,.parts=1,.change=STQR_UPDATE_REPLACE,.size=4,.length=4,.data="late"};
 mutex_lock(&c.wire);update(&c,&late);mutex_unlock(&c.wire);
 assert(!old->valid && old->raw==NULL);
 void*copy=NULL;size_t size=0;stqr_info info;
 mutex_lock(&c.lock);assert(copy_entry(&c,old,&copy,&size,&info)==-ENODATA);
 assert(!copy_entry(&c,fresh,&copy,&size,&info));mutex_unlock(&c.lock);
 assert(size==4&&!memcmp(copy,"nnnn",4)&&!memcmp(info.proof.subscription.bytes,fresh_sid.bytes,16)&&info.proof.cursor==fresh_cursor);free(copy);
 // Three-way race: old ACK must remain rejected after another fresh ACK re-arms.
 nested_loss=true;assert(get(3)==-ENODATA);assert(c.available&&f.rearms==2);assert(!find(&c,(stqr_object_id){{3}}));assert(!get(4));assert(f.cache_hits==3);
 lose();assert(!find(&c,(stqr_object_id){{4}})->valid);unsigned calls=submits;
 client.capabilities=0;assert(get(5)==-ENODATA&&!c.available&&submits==calls);client.capabilities=STQR_CAP_SUBSCRIPTIONS;
 f.stopping=true;assert(get(5)==-ENODATA&&!c.available&&submits==calls);f.stopping=false;
 reply_error=-ENOTCONN;assert(get(5)==-ENODATA&&!c.available);reply_error=0;
 stop_on_reply=true;assert(get(5)==-ENODATA&&!c.available&&f.stopping);f.stopping=false;
 reply_size=(1U<<20)+1;assert(get(5)==-ENODATA&&!c.available);reply_size=4;
 f.cache_budget=c.bytes+sizeof(struct cached_inode)+2;assert(get(5)==-ENODATA&&!c.available);f.cache_budget=8U<<20;
 assert(!get(5));assert(c.available&&f.rearms==3);lose();assert(!c.available);assert(!get(6));assert(c.available&&f.rearms==4);
 assert(!pending_count&&!c.lock.held&&!c.wire.held);clear(&c);
 assert(!share_reads);
 client.capabilities |= STQR_CAP_SHARE;
 assert(!get(7) && !get(7) && share_reads == 1);
 lose();
 assert(!get(7) && share_reads == 2);
 clear(&c);
 client.capabilities = STQR_CAP_SUBSCRIPTIONS;
 // More than 2048 small descriptors must fit when the byte budget permits.
 unsigned before=submits;
 for(unsigned i=10000;i<13000;i++)assert(!get(i));
 assert(c.count==3000 && c.bytes==3000*(sizeof(struct cached_inode)+4));
 for(unsigned i=10000;i<13000;i++)assert(!get(i));
 assert(submits==before+3000);
 clear(&c);
 // Descriptor OOM declines caching without publishing a half-entry.
 fail_descriptor_alloc=true;before=submits;assert(get(42)==-ENODATA);
 assert(!c.count&&!c.bytes&&submits==before);fail_descriptor_alloc=false;
 // An in-flight entry must never be reclaimed under byte pressure.
 assert(!get(42));struct cached_inode*loading=find(&c,(stqr_object_id){{42}});
 loading->loading=true;f.cache_budget=c.bytes;
 assert(get(43)==-ENODATA&&c.count==1&&find(&c,(stqr_object_id){{42}})==loading);
 loading->loading=false;clear(&c);
 // The root is oldest under real byte pressure. Preserve its exact SID/cursor,
 // not a new equivalent ACK. Entry count is not an independent admission cap.
 f.cache_budget=512*(sizeof(struct cached_inode)+4);
 assert(!get(250));stqr_id root_sid=find(&c,ks_root_id)->subscription;
 for(unsigned i=1000;i<4000;i++){assert(!get(i));assert(c.count<=512);assert(c.bytes<=f.cache_budget);}
 struct cached_inode*root=find(&c,ks_root_id);
 assert(root && root->valid && root->ready && !memcmp(root->subscription.bytes,root_sid.bytes,16));
 // A root alone cannot consume an extra reserved slot outside the budget.
 clear(&c);f.cache_budget=sizeof(struct cached_inode)+4;assert(!get(250));assert(!get(77));assert(!find(&c,ks_root_id)&&c.count==1);clear(&c);
 puts("KSTQR_SHARED_CACHE_RECOVERY_PASS loss_rearm=4 old_ack_rejected=1 old_ready_push_rejected=1 unsupported_stopping_budget=1");return 0;
}
