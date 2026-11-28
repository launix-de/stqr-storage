/* SPDX-License-Identifier: GPL-3.0-only */
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
typedef unsigned char u8;
typedef uint64_t u64;
typedef struct { u8 bytes[16]; } stqr_id;
typedef struct { u8 bytes[32]; } stqr_object_id;
typedef struct { stqr_id subscription; u64 cursor; } stqr_proof;
typedef struct { stqr_id runtime; stqr_proof proof; } stqr_info;
struct ks_cache_stamp { stqr_id subscription; u64 cursor; };
struct mutex { unsigned held; };
static unsigned locks, root_copies, root_compares, slow_reads, plain_reads, lru_touches;
static void *mru;
static void (*after_unlock)(void);
static struct cached_inode *racing_entry;
static unsigned root_size=1U<<20;
static int counted_memcmp(const void *a,const void *b,size_t n) {
 if(n==root_size)root_compares++;
 return memcmp(a,b,n);
}
#define memcmp counted_memcmp
static void mutex_lock(struct mutex *m) { assert(!locks && !m->held); m->held=1;locks++; }
static void mutex_unlock(struct mutex *m) {
 assert(m->held&&locks==1);m->held=0;locks--;
 if(after_unlock){void (*run)(void)=after_unlock;after_unlock=NULL;run();}
}
static void list_move_tail(void *a,void *b) { (void)b;assert(locks==1);mru=a;lru_touches++; }
struct cached_inode {
 stqr_id subscription; stqr_info info; u64 cursor; bool valid,ready;
 size_t size; void *raw; unsigned lru;
};
struct ks_cache { struct mutex lock; struct cached_inode *entry; bool available; unsigned lru; };
struct ks_overlay_state {
 unsigned refs; stqr_info info; struct ks_cache_stamp root_stamp;
 bool root_stamp_valid,immutable;
 struct { void *p; size_t n; } root_head;
};
struct ks_fs { struct ks_cache *cache;struct mutex overlay_cache_lock;struct ks_overlay_state *overlay_state;struct ks_fs *lower; };
struct ks_snapshot { void *raw;size_t raw_len;stqr_info info;struct {bool inherited;unsigned kind;stqr_proof upper_absent;} node; };
static const stqr_object_id ks_root_id={{1}};
static struct cached_inode *find(struct ks_cache *c,stqr_object_id id) { (void)id;assert(locks==1);return c->entry; }
static void refcount_inc(unsigned *n) { assert(*n);++*n; }
static void ov_put(struct ks_overlay_state *s) { assert(!locks);if(s){assert(s->refs);--s->refs;} }
#ifdef LEGACY_SOURCE
static int ks_cache_peek(struct ks_fs *f,stqr_object_id id,void **raw,size_t *size,stqr_info *info) {
 (void)id;struct cached_inode *e=f->cache->entry;
 if(!f->cache->available||!e||!e->valid||!e->ready)return -ENODATA;
 *raw=malloc(e->size);assert(*raw);memcpy(*raw,e->raw,e->size);*size=e->size;
 *info=e->info;info->proof.subscription=e->subscription;info->proof.cursor=e->cursor;root_copies++;return 0;
}
#endif
static bool ov_find(struct ks_overlay_state *s,stqr_object_id id){(void)s;(void)id;return false;}
static bool ov_upper_ref(struct ks_overlay_state *s,stqr_object_id id){(void)s;(void)id;return false;}
static bool ov_absent(struct ks_fs *f,stqr_object_id id,stqr_proof p){(void)f;(void)id;assert(p.cursor);return true;}
static int ks_plain_snapshot_cached(struct ks_fs *f,stqr_object_id id,struct ks_snapshot *out){(void)f;(void)id;plain_reads++;out->node.kind=1;return 0;}
static void ks_snapshot_free(struct ks_snapshot *s){free(s->raw);memset(s,0,sizeof(*s));}
#include "overlay_stamp_actual.h"
#ifdef LEGACY_SOURCE
#include "overlay_stamp_legacy.h"
#endif
static void advance_cursor(void) { racing_entry->cursor++; }
static void capture(struct ks_fs *f,struct ks_overlay_state *s,const void *bytes,size_t size,stqr_info info) {
 s->root_stamp_valid=ks_cache_stamp_bytes(f,ks_root_id,&info,bytes,size,&s->root_stamp);
}
static void miss(struct ks_fs *f) {
 unsigned before=lru_touches;
 assert(!ov_cached_state(f));
#ifndef LEGACY_SOURCE
 struct ks_snapshot out={0};
 assert(ks_overlay_snapshot_cached(f,ks_root_id,&out)==-ENODATA);
#endif
 assert(test_foreground_fast(f,&f->overlay_state)==-ENODATA);
 assert(lru_touches==before);
}
int main(void) {
 void *bytes=malloc(root_size),*other=malloc(root_size);assert(bytes&&other);
 memset(bytes,42,root_size);memcpy(other,bytes,root_size);
 struct cached_inode e={.subscription={{7}},.info={.runtime={{8}}},.cursor=41,.valid=true,.ready=true,.size=root_size,.raw=bytes};
 struct ks_cache c={.entry=&e,.available=true};
 stqr_info observed=e.info;observed.proof.subscription=e.subscription;observed.proof.cursor=e.cursor;
 struct ks_overlay_state s={.refs=1,.info=observed,.immutable=true,.root_head={bytes,root_size}};
 struct ks_fs lower={0},f={.cache=&c,.overlay_state=&s,.lower=&lower};
 capture(&f,&s,other,root_size,observed);assert(s.root_stamp_valid&&root_compares==1);
 root_compares=0;lru_touches=0;
 unsigned other_lru;
 for(unsigned i=0;i<10000;i++) {
  /* Unrelated entries may be most recent before each root access. */
  mru=&other_lru;
  struct ks_snapshot out={0};assert(!ks_overlay_snapshot_cached(&f,ks_root_id,&out));
#ifndef LEGACY_SOURCE
  assert(mru==&e.lru);
#endif
  assert(out.node.inherited&&out.node.upper_absent.cursor==41);ks_snapshot_free(&out);
  mru=&other_lru;
  struct ks_overlay_state *held=NULL;assert(!test_foreground_fast(&f,&held));assert(held==&s);ov_put(held);
  assert(mru==&e.lru);
 }
 assert(root_copies==0);assert(root_compares==0);assert(lru_touches==20000);assert(s.refs==1&&slow_reads==0);
 /* Snapshot copied at41, same bytes changed at42: never relabel old view. */
 e.cursor++;capture(&f,&s,other,root_size,observed);assert(!s.root_stamp_valid);miss(&f);
 observed.proof.cursor=e.cursor;capture(&f,&s,other,root_size,observed);assert(s.root_stamp_valid);
 s.info=observed;e.cursor++;miss(&f);e.cursor--;
 /* Update exactly after retaining state, before validating cache coverage. */
 racing_entry=&e;after_unlock=advance_cursor;
 assert(!ov_cached_state(&f));assert(s.refs==1);e.cursor--;
 /* Same cursor/bytes after entry eviction is a distinct coverage identity. */
 e.subscription.bytes[0]++;miss(&f);e.subscription.bytes[0]--;
 c.entry=NULL;miss(&f);c.entry=&e;c.available=false;miss(&f);c.available=true;
 e.valid=false;miss(&f);e.valid=true;e.ready=false;miss(&f);e.ready=true;
 s.immutable=false;miss(&f);s.immutable=true;
 /* Transformed virtual image and runtime mismatch never acquire proof. */
 ((u8 *)other)[0]^=1;capture(&f,&s,other,root_size,observed);assert(!s.root_stamp_valid);((u8 *)other)[0]^=1;
 observed.runtime.bytes[0]++;capture(&f,&s,other,root_size,observed);assert(!s.root_stamp_valid);observed.runtime.bytes[0]--;
 capture(&f,&s,other,root_size,observed);assert(s.root_stamp_valid);
 struct ks_overlay_state *held=ov_cached_state(&f);assert(held==&s&&s.refs==2);
 struct ks_overlay_state replacement=s;replacement.refs=1;
 f.overlay_state=&replacement;ov_put(&s);assert(s.refs==1);ov_put(held);assert(!s.refs);
 held=ov_cached_state(&f);assert(held==&replacement);ov_put(held);assert(replacement.refs==1);
 assert(!locks);free(bytes);free(other);
 printf("KSTQR_OVERLAY_STAMPS_PASS warm=10000 root_copies=0 root_compares=0 slow=%u cached_inode_reads=%u\n",slow_reads,plain_reads);
 return 0;
}
