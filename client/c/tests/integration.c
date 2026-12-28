/* SPDX-License-Identifier: GPL-3.0-only */
#include "stqr.h"
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#define CHECK(x) do { if (!(x)) { fprintf(stderr, "check failed at line %d: %s\n", __LINE__, #x); exit(1); } } while (0)
static stqr_options fresh(void) {
    stqr_options o = {0}; CHECK(!stqr_request_id(&o.request_id)); return o;
}
struct observer { unsigned changes, lost; stqr_update last; unsigned char data[64]; };
static void observe(void *arg, const stqr_update *update) {
    struct observer *o = arg;
    if (!update) { o->lost++; return; }
    o->changes++; o->last = *update;
    if (update->size && update->size <= sizeof(o->data)) memcpy(o->data, update->data, update->size);
}
static void wait_change(stqr_client *c, struct observer *o, unsigned count) {
    for (unsigned j = 0; j < 30 && o->changes < count; j++) CHECK(stqr_poll(c, 100) >= 0);
    CHECK(o->changes == count);
}
struct fence_waiter { stqr_fence *fence; int error; };
static void *wait_fence(void *arg) {
 struct fence_waiter *w=arg; w->error=stqr_fence_wait(w->fence); return NULL;
}
struct async_result {
    unsigned done;
    stqr_u64 object_length;
    int error,status;
    void *data;
    size_t size;
};
static void async_completed(void *arg,int error,int status,void *data,size_t size,const stqr_info *info) {
    struct async_result *result=arg;
    if(info) result->object_length=info->length;
    result->done++;result->error=error;result->status=status;
    result->data=data;result->size=size;
}
static void async_wait(stqr_client *c,struct async_result *results,unsigned count) {
    for(unsigned tries=0;tries<300;tries++) {
        unsigned done=0;for(unsigned i=0;i<count;i++)done+=results[i].done;
        if(done==count)return;
        CHECK(stqr_poll(c,100)>=0);
    }
    CHECK(!"asynchronous completion timeout");
}
int main(void) {
    stqr_client *c = NULL;
    stqr_id bucket = {{0}};
    stqr_object_id id = {{0}};
    stqr_info info, previous;
    stqr_options o;
    void *data = NULL;
    size_t n;
    stqr_u64 offset;
    const char *url = getenv("STQR_TEST_URL"), *mode = getenv("STQR_TEST_MODE");
    CHECK(stqr_parse_id("not-an-id", &bucket) == -EINVAL);
    CHECK(stqr_parse_object_id("1234", &id) == -EINVAL);
    CHECK(stqr_dial(&c, "http://localhost", "user", "pw", bucket,"fs", 1000) == -EINVAL);
    CHECK(c == NULL);
    { stqr_fence *empty=NULL;CHECK(stqr_fence_capture(NULL,&empty)==-EINVAL && empty==NULL);stqr_fence_close(empty); }
    if (!url) { puts("local API validation passed; network tests run through STQR_TEST_C=1 go test ./server"); return 0; }
    CHECK(!stqr_parse_id(getenv("STQR_TEST_BUCKET"), &bucket));
    CHECK(!stqr_parse_object_id("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", &id));
    if(mode && !strcmp(mode,"named-invalid-response")) {
        const char *selector=getenv("STQR_TEST_SELECTOR");
        CHECK(stqr_dial_bucket(&c,url,"user","password",selector?selector:"photos","fs",3000)==-EPROTO);
        CHECK(c==NULL);puts("invalid canonical bucket response rejected");return 0;
    }
    if(mode && !strcmp(mode,"named")) {
        stqr_id canonical;
        const char *invalid[]={" c-client-named","c-client-named ","name:c-client-named ","c-client-named\r\n", "c-client-named\t", ""};
        for(size_t i=0;i<sizeof(invalid)/sizeof(invalid[0]);i++) {
            CHECK(stqr_dial_bucket(&c,url,getenv("STQR_TEST_USER"),getenv("STQR_TEST_PASSWORD"),invalid[i],"fs",3000)==-EINVAL);
            CHECK(c==NULL);
        }
        CHECK(!stqr_dial_bucket(&c,url,getenv("STQR_TEST_USER"),getenv("STQR_TEST_PASSWORD"),"c-client-named","fs",3000));
        CHECK(!stqr_bucket_id(c,&canonical) && !memcmp(canonical.bytes,bucket.bytes,16));
        CHECK(!stqr_reconnect(c));
        memset(&o,0,sizeof(o));CHECK(!stqr_request_id(&o.request_id));CHECK(!stqr_put(c,id,"named",5,&o,&info));
        CHECK(!stqr_get(c,id,&data,&n,&info) && n==5 && !memcmp(data,"named",5));
        stqr_free(data);stqr_close(c);puts("named connection canonicalization and reconnect passed");return 0;
    }
    CHECK(!stqr_dial(&c, url, getenv("STQR_TEST_USER"), getenv("STQR_TEST_PASSWORD"), bucket,"fs", 3000));
    if (mode && !strcmp(mode,"cas-lost")) {
        stqr_commit_mark mark;
        o=fresh();o.accepted=1;CHECK(!stqr_put(c,id,"head",4,&o,&info));
        CHECK(!stqr_pending_mark(c,&mark) && mark.sequence);
        o=fresh();CHECK(stqr_cas(c,id,1,0,"nope",4,"tail",4,&o,&info)==-EAGAIN);
        CHECK(stqr_status(c)==412);
        CHECK(!stqr_sync(c));
        CHECK(!stqr_pending_mark(c,&mark) && !mark.sequence);
        CHECK(!stqr_get(c,id,&data,&n,&info));
        CHECK(n==4 && !memcmp(data,"head",4));stqr_free(data);
        stqr_close(c);return 0;
    }
    if (mode && (!strcmp(mode,"append-lost") || !strcmp(mode,"append-lost-twice"))) {
        o=fresh();CHECK(!stqr_put(c,id,"head",4,&o,&info));
        o=fresh();CHECK(!stqr_append(c,id,"tail",4,&o,&info,&offset));
        CHECK(offset==4 && info.length==8);
        CHECK(!stqr_get(c,id,&data,&n,&info));
        CHECK(n==8 && !memcmp(data,"headtail",8));stqr_free(data);
        stqr_close(c);return 0;
    }
    if (mode && !strcmp(mode,"encrypted-append-lost")) {
        stqr_u64 start=0;
        o=fresh();CHECK(!stqr_put(c,id,"head",4,&o,&info));
        o=fresh();
        CHECK(stqr_append(c,id,"tail",4,&o,&info,&start)==-EINPROGRESS);
        CHECK(stqr_append(c,id,"tail",4,&o,&info,&start)==-ESTALE);
        {
            struct async_result result={0};
            CHECK(stqr_append_async(c,id,"tail",4,&o,&start,async_completed,&result)==-ESTALE);
        }
        CHECK(!stqr_reconnect(c));
        CHECK(!stqr_get(c,id,&data,&n,&info));
        CHECK(n==8 && !memcmp(data,"headtail",8));stqr_free(data);data=NULL;
        CHECK(stqr_append(c,id,"tail",4,&o,&info,&start)==-ESTALE);
        stqr_close(c);puts("encrypted append lost-response replay rejected");return 0;
    }
    if (!mode || !*mode || !strcmp(mode,"encrypted")) {
        stqr_object_id object=id;
        stqr_id sid;
        stqr_u64 generation;
        object.bytes[0]^=0x65;
        o=fresh();CHECK(!stqr_put(c,object,"base",4,&o,&info));
        CHECK(!stqr_request_id(&sid));
        CHECK(!stqr_invalidate(c,object,sid,0,0,0,NULL,&data,&n,&info,&generation));
        CHECK(n==4 && !memcmp(data,"base",4));stqr_free(data);
        CHECK(!stqr_unsubscribe(c,sid));
        o=fresh();CHECK(!stqr_put(c,object,"dirty",5,&o,&info));
        CHECK(!stqr_request_id(&sid));
        CHECK(!stqr_invalidate(c,object,sid,0,0,0,NULL,&data,&n,&info,&generation));
        CHECK(n==5 && !memcmp(data,"dirty",5));stqr_free(data);data=NULL;
        CHECK(!stqr_unsubscribe(c,sid));
        o=fresh();CHECK(!stqr_delete(c,object,&o));
    }
    if (mode && !strcmp(mode,"encrypted")) {
        /* The second writer changes the same frame between observation and CAS. */
        {
            stqr_client *peer=NULL;
            stqr_object_id key=id;
            key.bytes[0]^=0x5a;
            CHECK(!stqr_dial(&peer,url,getenv("STQR_TEST_USER"),getenv("STQR_TEST_PASSWORD"),bucket,"fs",3000));
            o=fresh();CHECK(!stqr_put(c,key,"abcd",4,&o,&info));
            for(unsigned i=0;i<20;i++){
                CHECK(!stqr_get(c,key,&data,&n,&info) && n==4);
                o=fresh();CHECK(!stqr_cas(c,key,1,0,data,n,"abcd",4,&o,&info));
                stqr_free(data);
                struct async_result read={0},write={0};
                CHECK(!stqr_get_async(c,key,async_completed,&read));
                async_wait(c,&read,1);
                CHECK(!read.error && read.size==4);
                stqr_free(read.data);
                o=fresh();CHECK(!stqr_cas_async(c,key,0,1,"bc",2,"BC",2,&o,async_completed,&write));
                async_wait(c,&write,1);
                CHECK(!write.error);
            }
            CHECK(!stqr_get(c,key,&data,&n,&info));stqr_free(data);
            o=fresh();CHECK(!stqr_put(peer,key,"zBCd",4,&o,&info));
            o=fresh();CHECK(!stqr_cas(c,key,0,1,"BC",2,"xy",2,&o,&info));
            CHECK(!stqr_get(c,key,&data,&n,&info) && n==4 && !memcmp(data,"zxyd",4));stqr_free(data);
            o=fresh();CHECK(!stqr_put(peer,key,"zzzd",4,&o,&info));
            struct async_result conflict={0};
            o=fresh();CHECK(!stqr_cas_async(c,key,0,1,"xy",2,"00",2,&o,async_completed,&conflict));
            async_wait(c,&conflict,1);
            CHECK(conflict.error==-EAGAIN && conflict.status==412);
            CHECK(!stqr_get(c,key,&data,&n,&info));stqr_free(data);
            o=fresh();CHECK(!stqr_put(peer,key,"new!",4,&o,&info));
            o=fresh();CHECK(!stqr_cas(c,key,1,0,"new!",4,"done",4,&o,&info));
            CHECK(!stqr_get(c,key,&data,&n,&info));stqr_free(data);
            CHECK(!stqr_reconnect(c));
            o=fresh();CHECK(!stqr_cas(c,key,1,0,"done",4,"last",4,&o,&info));
            stqr_close(peer);
            data=NULL;
        }
        {
            static unsigned char payload[1<<20];
            for (size_t i = 0; i < sizeof(payload); i++) payload[i] = (unsigned char)(i * 37U);
            o = fresh();
            CHECK(!stqr_put(c,id,payload,sizeof(payload),&o,&info));
            CHECK(info.length == sizeof(payload));
            CHECK(!stqr_get(c,id,&data,&n,&info));
            CHECK(n == sizeof(payload) && !memcmp(data,payload,n));
            void *reference=data;data=NULL;
            {
                static const stqr_u64 ranges[][2] = {
                    {255*4096,4096},{9,4087},{4095,8194},{12,0},{1048575,20},{1048576,1},{1048577,1}, {4095,3}, {65530,80}, {65536,4096},
                    {65536+73,1}, {65536+74,1}, {131072,1}, {5000,0},
                    {~(stqr_u64)0-1,1}, {1,~(stqr_u64)0-1}
                };
                for(size_t i=0;i<sizeof(ranges)/sizeof(ranges[0]);i++){
                    stqr_u64 off=ranges[i][0],len=ranges[i][1];
                    size_t want=off<sizeof(payload)?sizeof(payload)-off:0;
                    struct async_result result={0};
                    if(want>len)want=len;
                    CHECK(!stqr_get_range(c,id,off,len,&data,&n,&info));
                    CHECK(info.length==sizeof(payload) && n==want);
                    CHECK(!n || !memcmp(data,(unsigned char *)reference+off,n));
                    stqr_free(data);data=NULL;
                    CHECK(!stqr_get_range_async(c,id,off,len,async_completed,&result));
                    async_wait(c,&result,1);
                    CHECK(!result.error && result.done==1 && result.size==want);
                    CHECK(result.object_length==sizeof(payload));
                    CHECK(!want || !memcmp(result.data,(unsigned char *)reference+off,want));
                    stqr_free(result.data);
                }
            }
            stqr_free(reference);
        }
        unsigned char payload[65536 + 73];
        for (size_t i = 0; i < sizeof(payload); i++) payload[i] = (unsigned char)(i * 37U);
        o = fresh();
        CHECK(!stqr_put(c,id,payload,sizeof(payload),&o,&info));
        CHECK(info.length == sizeof(payload));
        CHECK(!stqr_get(c,id,&data,&n,&info));
        CHECK(n == sizeof(payload) && !memcmp(data,payload,n));
        stqr_free(data); data = NULL;
        {
            static const stqr_u64 ranges[][2] = {
                {4096,4096}, {4095,3}, {65530,80}, {65536,4096},
                {65536+73,1}, {65536+74,1}, {131072,1}, {5000,0},
                {~(stqr_u64)0-1,1}, {1,~(stqr_u64)0-1}
            };
            for(size_t i=0;i<sizeof(ranges)/sizeof(ranges[0]);i++){
                stqr_u64 off=ranges[i][0],len=ranges[i][1];
                size_t want=off<sizeof(payload)?sizeof(payload)-off:0;
                struct async_result result={0};
                if(want>len)want=len;
                CHECK(!stqr_get_range(c,id,off,len,&data,&n,&info));
                CHECK(info.length==sizeof(payload) && n==want);
                CHECK(!n || !memcmp(data,payload+off,n));
                stqr_free(data);data=NULL;
                CHECK(!stqr_get_range_async(c,id,off,len,async_completed,&result));
                async_wait(c,&result,1);
                CHECK(!result.error && result.done==1 && result.size==want);
                CHECK(result.object_length==sizeof(payload));
                CHECK(!want || !memcmp(result.data,payload+off,want));
                stqr_free(result.data);
            }
        }
        {
            unsigned char aligned[4096];memset(aligned,0x5c,sizeof(aligned));
            o=fresh();o.has_length=1;o.length=sizeof(payload);
            CHECK(!stqr_put_range(c,id,4096,aligned,sizeof(aligned),&o,&info));
            CHECK(info.length==sizeof(payload));memcpy(payload+4096,aligned,sizeof(aligned));
            memset(aligned,0x6d,sizeof(aligned));
            struct async_result result={0};
            o=fresh();o.has_length=1;o.length=sizeof(payload);
            CHECK(!stqr_put_range_result_async(c,id,8192,aligned,sizeof(aligned),&o,async_completed,&result));
            async_wait(c,&result,1);CHECK(!result.error);
            memcpy(payload+8192,aligned,sizeof(aligned));
        }
        CHECK(!stqr_get_range(c,id,65530,20,&data,&n,&info));
        CHECK(n == 20 && !memcmp(data,payload + 65530,n));
        stqr_free(data); data = NULL;
        o=fresh();o.has_length=1;o.length=sizeof(payload);
        o.has_compare=1;o.compare_offset=0;o.compare=payload;o.compare_size=4;
        CHECK(!stqr_put(c,id,payload,sizeof(payload),&o,&info));
        {
            struct async_result result={0};unsigned char compare[4];
            memcpy(compare,payload,4);
            o=fresh();o.has_length=1;o.length=sizeof(payload);
            o.has_compare=1;o.compare_offset=0;o.compare=compare;o.compare_size=4;
            CHECK(!stqr_put_result_async(c,id,payload,sizeof(payload),&o,async_completed,&result));
            memset(compare,0,sizeof(compare));
            async_wait(c,&result,1);CHECK(!result.error);
        }
        {
            stqr_id sid;stqr_u64 cursor;struct observer events={0};
            CHECK(!stqr_request_id(&sid));
            CHECK(!stqr_subscribe(c,id,sid,1,65530,20,NULL,&data,&n,&info,&cursor));
            CHECK(n==20 && !memcmp(data,payload+65530,n) && info.length==sizeof(payload));
            stqr_free(data);data=NULL;
            stqr_set_update_handler(c,observe,&events);
            o=fresh();CHECK(!stqr_put_range(c,id,65535,"ABCD",4,&o,&info));
            memcpy(payload+65535,"ABCD",4);
            wait_change(c,&events,1);
            CHECK(events.last.change==STQR_UPDATE_RESYNC && events.last.size==0);
            stqr_set_update_handler(c,NULL,NULL);
            CHECK(!stqr_unsubscribe(c,sid));
        }
        {
            stqr_id sid;stqr_u64 cursor=0;struct async_result result={0};
            CHECK(!stqr_request_id(&sid));
            CHECK(!stqr_subscribe_async(c,id,sid,&cursor,async_completed,&result));
            async_wait(c,&result,1);
            CHECK(!result.error && cursor && result.size==sizeof(payload));
            CHECK(!memcmp(result.data,payload,result.size));stqr_free(result.data);
            CHECK(!stqr_unsubscribe(c,sid));
        }
        {
            stqr_id sid;stqr_u64 cursor=0;struct async_result result={0};
            struct observer events={0};
            CHECK(!stqr_request_id(&sid));
            CHECK(!stqr_invalidate_async(c,id,sid,1,65530,20,NULL,&cursor,async_completed,&result));
            async_wait(c,&result,1);
            CHECK(!result.error && cursor && result.size==20);
            CHECK(!memcmp(result.data,payload+65530,20));stqr_free(result.data);
            stqr_set_update_handler(c,observe,&events);
            o=fresh();CHECK(!stqr_put_range(c,id,65535,"ABCD",4,&o,&info));
            wait_change(c,&events,1);
            CHECK(events.last.change==STQR_UPDATE_INVALIDATED && events.last.size==0);
            stqr_set_update_handler(c,NULL,NULL);
        }
        CHECK(!stqr_stat(c,id,&info) && info.length == sizeof(payload));
        o = fresh();
        CHECK(!stqr_cas(c,id,0,65535,payload + 65535,4,"ABCD",4,&o,&info));
        memcpy(payload + 65535,"ABCD",4);
        CHECK(info.length == sizeof(payload));
        CHECK(!stqr_get_range(c,id,65530,20,&data,&n,&info));
        CHECK(n == 20 && !memcmp(data,payload + 65530,n));
        stqr_free(data); data = NULL;
        {
            struct async_result result = {0};
            o = fresh();
            CHECK(!stqr_cas_async(c,id,0,65535,"ABCD",4,"WXYZ",4,&o,async_completed,&result));
            async_wait(c,&result,1);
            CHECK(!result.error);
            memcpy(payload + 65535,"WXYZ",4);
        }
        {
            struct async_result result = {0};
            o = fresh();
            CHECK(!stqr_put_range_result_async(c,id,65534,"123456",6,&o,async_completed,&result));
            async_wait(c,&result,1);
            CHECK(!result.error);
            memcpy(payload + 65534,"123456",6);
        }
        CHECK(!stqr_reconnect(c));
        CHECK(!stqr_get(c,id,&data,&n,&info));
        CHECK(n == sizeof(payload) && !memcmp(data,payload,n));
        stqr_free(data); data = NULL;
        {
            struct async_result result = {0}; stqr_u64 appended_at = 0;
            o = fresh();
            CHECK(!stqr_append_async(c,id,"tail",4,&o,&appended_at,async_completed,&result));
            async_wait(c,&result,1);
            CHECK(!result.error && appended_at == sizeof(payload));
            CHECK(!stqr_get_range(c,id,appended_at,4,&data,&n,&info));
            CHECK(n == 4 && !memcmp(data,"tail",4));
            stqr_free(data); data = NULL;
        }
        {
            struct async_result result = {0};
            o = fresh();
            CHECK(!stqr_trunc_async(c,id,65538,&o,async_completed,&result));
            async_wait(c,&result,1);
            CHECK(!result.error);
            CHECK(!stqr_get(c,id,&data,&n,&info));
            CHECK(n == 65538 && !memcmp(data,payload,n));
            stqr_free(data); data = NULL;
        }
        o = fresh();CHECK(!stqr_put_range(c,id,65535,"qrst",4,&o,&info));
        memcpy(payload + 65535,"qrst",4);
        o = fresh();CHECK(!stqr_append(c,id,"more",4,&o,&info,&offset));
        CHECK(offset == 65539 && info.length == 65543);
        o = fresh();CHECK(!stqr_trunc(c,id,65536,&o,&info));
        CHECK(info.length == 65536);
        CHECK(!stqr_get_range(c,id,65536,1,&data,&n,&info));
        CHECK(!n && info.length==65536);
        stqr_free(data);data=NULL;
        CHECK(!stqr_get_range(c,id,65530,6,&data,&n,&info));
        CHECK(n == 6 && !memcmp(data,payload + 65530,n));stqr_free(data);data=NULL;
        {
            stqr_object_id large_id = id;
            /* An unaligned replacement including frame overhead exceeds two
             * transfer chunks. Its compare and replacement form one CAS. */
            size_t range_n = (2U << 20) + 1, large_n = range_n + 65536;
            unsigned char *large = malloc(large_n), *old = malloc(range_n), *next = malloc(range_n);
            CHECK(large && old && next);
            large_id.bytes[0] ^= 0x5a;
            memset(large,0x31,large_n);memset(old,0x31,range_n);memset(next,0x72,range_n);
            o = fresh();CHECK(!stqr_put(c,large_id,large,large_n,&o,&info));
            o = fresh();CHECK(!stqr_cas(c,large_id,0,65530,old,range_n,next,range_n,&o,&info));
            CHECK(info.length == large_n);
            CHECK(!stqr_get_range(c,large_id,65530,range_n,&data,&n,&info));
            CHECK(n == range_n && !memcmp(data,next,n));stqr_free(data);data=NULL;
            {
                struct async_result cas={0}, put={0};
                o=fresh();CHECK(!stqr_cas_async(c,large_id,0,65530,next,range_n,old,range_n,&o,async_completed,&cas));
                async_wait(c,&cas,1);CHECK(!cas.error);
                o=fresh();o.has_compare=1;o.compare_offset=65530;o.compare=old;o.compare_size=range_n;
                CHECK(!stqr_put_range_result_async(c,large_id,65530,next,range_n,&o,async_completed,&put));
                async_wait(c,&put,1);CHECK(!put.error);
                CHECK(!stqr_get(c,large_id,&data,&n,&info));
                memcpy(large+65530,next,range_n);
                CHECK(n==large_n && !memcmp(data,large,n));
                stqr_free(data);data=NULL;
            }
            {
                struct async_result result={0};
                o=fresh();CHECK(!stqr_trunc_async(c,large_id,3U<<20,&o,async_completed,&result));
                async_wait(c,&result,1);CHECK(!result.error);
                CHECK(!stqr_stat(c,large_id,&info) && info.length==(3U<<20));
                CHECK(!stqr_get_range(c,large_id,(3U<<20)-8,8,&data,&n,&info));
                CHECK(n==8);for(size_t j=0;j<n;j++)CHECK(((unsigned char *)data)[j]==0);
                stqr_free(data);data=NULL;
            }
            o=fresh();CHECK(!stqr_trunc(c,large_id,(2U<<20)+17,&o,&info));
            CHECK(info.length==(2U<<20)+17);
            o=fresh();CHECK(!stqr_trunc(c,large_id,(3U<<20)+17,&o,&info));
            CHECK(info.length==(3U<<20)+17);
            {
                struct async_result result={0};
                o=fresh();CHECK(!stqr_trunc_async(c,large_id,4093,&o,async_completed,&result));
                async_wait(c,&result,1);CHECK(!result.error);
                CHECK(!stqr_get(c,large_id,&data,&n,&info));
                CHECK(n==4093);for(size_t j=0;j<n;j++)CHECK(((unsigned char *)data)[j]==0x31);
                stqr_free(data);data=NULL;
            }
            {
                struct async_result result={0};
                o=fresh();CHECK(!stqr_trunc_async(c,large_id,3U<<20,&o,async_completed,&result));
                async_wait(c,&result,1);CHECK(!result.error);
                CHECK(!stqr_stat(c,large_id,&info)&&info.length==(3U<<20));
            }
            o = fresh();CHECK(!stqr_delete(c,large_id,&o));
            free(large);free(old);free(next);
        }
        {
            struct async_result result={0};
            o=fresh();
            CHECK(!stqr_put(c,id,NULL,0,&o,&info));
            CHECK(!stqr_get_range(c,id,0,1,&data,&n,&info));
            CHECK(!n && !info.length);
            stqr_free(data);data=NULL;
            CHECK(!stqr_get_range_async(c,id,0,1,async_completed,&result));
            async_wait(c,&result,1);
            CHECK(!result.error && !result.size && !result.object_length);
            stqr_free(result.data);
        }
        o = fresh(); { int err = stqr_delete(c,id,&o); if (err) fprintf(stderr,"encrypted DELETE: error %d HTTP %d\n",err,stqr_status(c)); CHECK(!err); }
        CHECK(stqr_get(c,id,&data,&n,&info) == -ENOENT);
        stqr_close(c); puts("encrypted C bucket roundtrip passed"); return 0;
    }
    if (mode && !strcmp(mode,"subscription-discard")) {
        enum { CAP=2048, REPLACE=128 };
        stqr_id sid[CAP];stqr_u64 cursor;
        o=fresh();o.accepted=1;CHECK(!stqr_put(c,id,"cache",5,&o,&info));
        for(unsigned i=0;i<CAP;i++) {
            CHECK(!stqr_request_id(&sid[i]));
            CHECK(!stqr_subscribe(c,id,sid[i],0,0,0,NULL,&data,&n,&info,&cursor));
            CHECK(n==5&&cursor);stqr_free(data);
        }
        for(unsigned i=0;i<REPLACE;i++) {
            CHECK(!stqr_unsubscribe_discard(c,sid[i]));CHECK(!stqr_async_pending(c));
            CHECK(!stqr_request_id(&sid[i]));
            CHECK(!stqr_subscribe(c,id,sid[i],0,0,0,NULL,&data,&n,&info,&cursor));
            CHECK(n==5&&cursor);stqr_free(data);
        }
        for(unsigned i=0;i<CAP;i++) CHECK(!stqr_unsubscribe_discard(c,sid[i]));
        CHECK(!stqr_async_pending(c));
        CHECK(!stqr_request_id(&sid[0]));
        CHECK(!stqr_subscribe(c,id,sid[0],0,0,0,NULL,&data,&n,&info,&cursor));stqr_free(data);
        CHECK(!stqr_unsubscribe(c,sid[0]));
        CHECK(!stqr_subscribe(c,id,sid[0],0,0,0,NULL,&data,&n,&info,&cursor));stqr_free(data);
        CHECK(!stqr_unsubscribe(c,sid[0]));
        stqr_close(c);puts("C full2048 subscription capacity replaces entries without ACKs, pending requests or 507");return 0;
    }
    if (mode && !strcmp(mode,"legacy-reconnect")) {
        stqr_commit_mark mark;
        CHECK(!(stqr_capabilities(c)&STQR_CAP_CONNECTION_SYNC));
        o=fresh();o.accepted=1;CHECK(!stqr_put(c,id,"hello",5,&o,&info));
        CHECK(!stqr_pending_mark(c,&mark)&&mark.sequence==7);
        CHECK(!stqr_reconnect(c));
        CHECK(!stqr_pending_mark(c,&mark)&&mark.sequence==7);
        CHECK(!stqr_sync(c));CHECK(!stqr_pending_mark(c,&mark)&&!mark.sequence);
        stqr_close(c);puts("legacy reconnect confirms retained mark through SyncThrough");return 0;
    }
    if (mode && !strcmp(mode,"accepted-cas-reconnect")) {
        struct async_result result={0},fence={0};stqr_commit_mark mark;
        o=fresh();CHECK(!stqr_put(c,id,"before",6,&o,&info));
        o=fresh();o.accepted=1;
        CHECK(!stqr_cas_async(c,id,1,0,"before",6,"after",5,&o,async_completed,&result));
        async_wait(c,&result,1);CHECK(!result.error);CHECK(!stqr_async_pending(c));
        CHECK(!stqr_pending_mark(c,&mark)&&mark.sequence);
        CHECK(!stqr_reconnect(c));
        stqr_commit_mark retained;
        CHECK(!stqr_pending_mark(c,&retained)&&retained.sequence==mark.sequence&&!memcmp(retained.boot.bytes,mark.boot.bytes,16));
        /* The accepted result is known. Only explicit sync may recover its
         * boot-qualified old prefix and join this new socket's later work. */
        memset(&result,0,sizeof(result));o=fresh();o.accepted=1;
        CHECK(!stqr_cas_async(c,id,1,0,"after",5,"visible",7,&o,async_completed,&result));
        CHECK(!stqr_connection_sync_async(c,async_completed,&fence));
        async_wait(c,&fence,1);CHECK(!fence.error&&result.done&&!result.error);
        CHECK(!stqr_pending_mark(c,&retained)&&!retained.sequence);
        CHECK(!stqr_get(c,id,&data,&n,&info));CHECK(n==7&&!memcmp(data,"visible",7));stqr_free(data);
        CHECK(!stqr_sync(c));
        stqr_close(c);puts("accepted CAS reconnect recovers acknowledged prefix explicitly");return 0;
    }
    if (mode && !strcmp(mode,"async-close")) {
        struct async_result pending={0};
        o=fresh();CHECK(!stqr_put_async(c,id,"unfenced",8,&o));
        CHECK(!stqr_get_async(c,id,async_completed,&pending));
        stqr_close(c);CHECK(pending.done&&pending.error);stqr_free(pending.data);
        puts("C close cancelled pending work without a connection fence");return 0;
    }
    if (mode && !strcmp(mode,"async-progress")) {
        struct async_result fence={0},read={0};
        o=fresh();CHECK(!stqr_put_async(c,id,"hello",5,&o));
        CHECK(!stqr_connection_sync_async(c,async_completed,&fence));
        CHECK(!stqr_stat_async(c,id,async_completed,&read));
        async_wait(c,&read,1);CHECK(!read.error);CHECK(!fence.done);
        puts("READ_BEFORE_FENCE");fflush(stdout);
        async_wait(c,&fence,1);CHECK(!fence.error);
        stqr_close(c);puts("C same-socket read progressed during checkpoint");return 0;
    }
    if (mode && !strcmp(mode,"async")) {
        enum { N=32 };
        stqr_object_id ids[N];struct async_result result[N],fence={0};
        CHECK(stqr_capabilities(c)&STQR_CAP_CONNECTION_SYNC);
        for(unsigned i=0;i<N;i++) {
            unsigned char payload[128];memset(payload,(int)i,sizeof(payload));
            ids[i]=id;ids[i].bytes[0]=(unsigned char)i;
            o=fresh();CHECK(!stqr_put_async(c,ids[i],payload,sizeof(payload),&o));
        }
        CHECK(stqr_async_pending(c)==N);
        CHECK(!stqr_connection_sync_async(c,async_completed,&fence));
        async_wait(c,&fence,1);CHECK(!fence.error&&fence.status==200);
        CHECK(!stqr_async_pending(c));
        memset(result,0,sizeof(result));
        for(unsigned i=0;i<N;i++)CHECK(!stqr_get_async(c,ids[i],async_completed,&result[i]));
        CHECK(stqr_async_pending(c)==N);
        /* A legacy blocking wrapper must dispatch unrelated completed IDs. */
        CHECK(!stqr_stat(c,ids[0],&info));
        async_wait(c,result,N);
        for(unsigned i=0;i<N;i++) {
            unsigned char payload[128];memset(payload,(int)i,sizeof(payload));
            CHECK(!result[i].error&&result[i].size==sizeof(payload));
            CHECK(!memcmp(result[i].data,payload,sizeof(payload)));stqr_free(result[i].data);
        }
        memset(result,0,sizeof(result));
        for(unsigned i=0;i<N;i++) {
            unsigned char before[128],after[128];memset(before,(int)i,sizeof(before));memset(after,(int)(i+1),sizeof(after));
            o=fresh();o.accepted=1;
            CHECK(!stqr_cas_async(c,ids[i],1,0,before,sizeof(before),after,sizeof(after),&o,async_completed,&result[i]));
        }
        async_wait(c,result,N);
        for(unsigned i=0;i<N;i++)CHECK(!result[i].error);
        CHECK(!stqr_sync(c));
        {
            stqr_id sid[8];stqr_u64 cursor[8];
            memset(result,0,sizeof(result));
            for(unsigned i=0;i<8;i++) {
                CHECK(!stqr_request_id(&sid[i]));cursor[i]=0;
                CHECK(!stqr_subscribe_async(c,ids[i],sid[i],&cursor[i],async_completed,&result[i]));
            }
            async_wait(c,result,8);
            for(unsigned i=0;i<8;i++) {
                CHECK(!result[i].error&&cursor[i]&&result[i].size==128);
                CHECK(((unsigned char *)result[i].data)[0]==i+1);stqr_free(result[i].data);
            }
            memset(result,0,sizeof(result));
            for(unsigned i=0;i<8;i++)CHECK(!stqr_unsubscribe_async(c,sid[i],async_completed,&result[i]));
            async_wait(c,result,8);for(unsigned i=0;i<8;i++)CHECK(!result[i].error);
        }
        /* A rejected no-ACK write must remain visible at its connection fence. */
        o=fresh();o.absent=1;CHECK(!stqr_put_async(c,ids[0],"wrong",5,&o));
        memset(&fence,0,sizeof(fence));CHECK(!stqr_connection_sync_async(c,async_completed,&fence));
        async_wait(c,&fence,1);CHECK(fence.error&&fence.status>=400);
        CHECK(!stqr_async_pending(c));stqr_close(c);
        puts("C asynchronous multiplexing, no-ACK writes and connection fences passed");return 0;
    }
    if (mode && !strcmp(mode,"reuse")) {
        unsigned char before[8192], after[8192], wrong[8192];
        for (unsigned step=0;step<100;step++) {
            memset(before,(int)step,sizeof(before));
            memset(after,(int)(step^255),sizeof(after));
            memset(wrong,(int)(step^127),sizeof(wrong));
            o=fresh();CHECK(!stqr_put(c,id,before,sizeof(before),&o,&info));
            CHECK(info.length==sizeof(before));
            o=fresh();CHECK(stqr_cas(c,id,1,0,wrong,sizeof(wrong),after,sizeof(after),&o,&info)==-EAGAIN);
            CHECK(stqr_status(c)==412);
            CHECK(!stqr_get(c,id,&data,&n,&info));
            CHECK(n==sizeof(before) && !memcmp(data,before,n));stqr_free(data);
            o=fresh();CHECK(!stqr_cas(c,id,1,0,before,sizeof(before),after,sizeof(after),&o,&info));
            CHECK(!stqr_get(c,id,&data,&n,&info));
            CHECK(n==sizeof(after) && !memcmp(data,after,n));stqr_free(data);
            if (!(step%25)) CHECK(!stqr_reconnect(c));
        }
        /* Reusing a deleted address must release the old payload without
         * retaining another visible object for each generation. */
        for (unsigned step=0;step<20;step++) {
            o=fresh();CHECK(!stqr_delete(c,id,&o));
            CHECK(stqr_get(c,id,&data,&n,&info)==-ENOENT && data==NULL);
            o=fresh();o.absent=1;CHECK(!stqr_put(c,id,after,sizeof(after),&o,&info));
        }
        CHECK(!stqr_sync(c));CHECK(!stqr_reconnect(c));
        CHECK(!stqr_get(c,id,&data,&n,&info));
        CHECK(n==sizeof(after) && !memcmp(data,after,n));stqr_free(data);
        stqr_close(c);puts("C PUT/CAS address-reuse lifecycle passed");return 0;
    }
    if (mode && !strcmp(mode,"fence")) {
        stqr_fence *fence=NULL; stqr_commit_mark mark;
        struct fence_waiter waiter; pthread_t worker;
        o=fresh();o.accepted=1;{ int err=stqr_put(c,id,"hello",5,&o,&info);if(err)fprintf(stderr,"PUT: error %d HTTP %d\n",err,stqr_status(c));CHECK(!err); }
        CHECK(!stqr_fence_capture(c,&fence));
        CHECK(!stqr_fence_add(c,fence) && stqr_fence_count(fence)==1);
        waiter.fence=fence;waiter.error=1;
        CHECK(!pthread_create(&worker,NULL,wait_fence,&waiter));
        // The fixture holds SYNC until this original session reads again.
        CHECK(!stqr_stat(c,id,&info));
        CHECK(!pthread_join(worker,NULL) && !waiter.error);
        stqr_fence_apply(c,fence);
        CHECK(!stqr_pending_mark(c,&mark) && !mark.sequence);
        o=fresh();o.accepted=1;{ int err=stqr_put(c,id,"hello",5,&o,&info);if(err)fprintf(stderr,"PUT: error %d HTTP %d\n",err,stqr_status(c));CHECK(!err); }
        CHECK(!stqr_fence_capture(c,&fence));
        o=fresh();o.accepted=1;{ int err=stqr_put(c,id,"hello",5,&o,&info);if(err)fprintf(stderr,"PUT: error %d HTTP %d\n",err,stqr_status(c));CHECK(!err); }
        CHECK(!stqr_fence_wait(fence));stqr_fence_apply(c,fence);
        CHECK(!stqr_pending_mark(c,&mark) && mark.sequence==3);
        CHECK(!stqr_fence_capture(c,&fence));
        CHECK(!stqr_fence_wait(fence));stqr_fence_apply(c,fence);
        CHECK(!stqr_pending_mark(c,&mark) && !mark.sequence);
        {
            stqr_client *second=NULL,*other_bucket=NULL;stqr_id foreign=bucket;
            CHECK(!stqr_dial(&second,url,getenv("STQR_TEST_USER"),getenv("STQR_TEST_PASSWORD"),bucket,"fs",3000));
            o=fresh();o.accepted=1;CHECK(!stqr_put(second,id,"hello",5,&o,&info));
            o=fresh();o.accepted=1;{ int err=stqr_put(c,id,"hello",5,&o,&info);if(err)fprintf(stderr,"PUT: error %d HTTP %d\n",err,stqr_status(c));CHECK(!err); }
            CHECK(!stqr_fence_reset(&fence));
            CHECK(!stqr_fence_add(second,fence) && !stqr_fence_add(c,fence));
            CHECK(stqr_fence_count(fence)==1); // maximum mark for the same owner
            CHECK(!stqr_fence_wait(fence));stqr_fence_apply(c,fence);stqr_fence_apply(second,fence);
            CHECK(!stqr_pending_mark(c,&mark) && !mark.sequence);
            CHECK(!stqr_pending_mark(second,&mark) && !mark.sequence);
            foreign.bytes[0]^=2;
            CHECK(!stqr_dial(&other_bucket,url,getenv("STQR_TEST_USER"),getenv("STQR_TEST_PASSWORD"),foreign,"fs",3000));
            o=fresh();o.accepted=1;{ int err=stqr_put(c,id,"hello",5,&o,&info);if(err)fprintf(stderr,"PUT: error %d HTTP %d\n",err,stqr_status(c));CHECK(!err); }
            o=fresh();o.accepted=1;CHECK(!stqr_put(other_bucket,id,"hello",5,&o,&info));
            CHECK(!stqr_fence_capture(other_bucket,&fence));
            CHECK(!stqr_fence_wait(fence));stqr_fence_apply(c,fence);
            // Node boot IDs are shared by buckets; their sequence counters are not.
            CHECK(!stqr_pending_mark(c,&mark) && mark.sequence==6);
            stqr_fence_apply(other_bucket,fence);
            CHECK(!stqr_pending_mark(other_bucket,&mark) && !mark.sequence);
            CHECK(!stqr_fence_capture(c,&fence) && !stqr_fence_wait(fence));stqr_fence_apply(c,fence);
            CHECK(!stqr_pending_mark(c,&mark) && !mark.sequence);
            stqr_close(other_bucket);stqr_close(second);
        }
        stqr_fence_close(fence);stqr_close(c);puts("independent storage fence passed");return 0;
    }
    if (mode && (!strcmp(mode,"transient") || !strcmp(mode,"unavailable") || !strcmp(mode,"transient-stream") || !strcmp(mode,"disconnect-stream"))) {
        size_t length=strstr(mode,"-stream")?(2U<<20)+17:5;
        unsigned char *payload=malloc(length);CHECK(payload);memset(payload,'r',length);
        o=fresh();
        int err=stqr_put(c,id,payload,length,&o,&info);
        if (!strncmp(mode,"transient",9)) { CHECK(!err && info.length==length); }
        else if (!strcmp(mode,"disconnect-stream")) {CHECK(err==-EINPROGRESS);CHECK(stqr_stat(c,id,&info)==-ENOTCONN);}
        else { CHECK(err==-EHOSTUNREACH && stqr_status(c)==503); }
        free(payload);stqr_close(c); puts("transient retry test passed"); return 0;
    }
    if (mode && !strcmp(mode,"routing")) {
        for (unsigned step=0;step<8;step++) {
            memset(&id,0,sizeof(id)); id.bytes[0]=(step&1)?0x81:1;
            o=fresh();o.accepted=1;
            { int err=stqr_put(c,id,"routed",6,&o,&info);if(err)fprintf(stderr,"routed PUT: error %d HTTP %d\n",err,stqr_status(c));CHECK(!err); }
            CHECK(!stqr_get(c,id,&data,&n,&info));
            CHECK(n==6 && !memcmp(data,"routed",6));stqr_free(data);
        }
        CHECK(!stqr_sync(c));
        {
            stqr_object_id left={{1}},right={{0x81}};
            stqr_commit_mark a,b,durable;
            o=fresh();o.accepted=1;CHECK(!stqr_put(c,left,"routed",6,&o,&info));
            CHECK(!stqr_pending_mark(c,&a) && a.sequence);
            o=fresh();o.accepted=1;CHECK(!stqr_put(c,right,"routed",6,&o,&info));
            /* A scalar observation must not silently fence the other owner. */
            CHECK(stqr_pending_mark(c,&b)==-EOPNOTSUPP);
            stqr_fence *both=NULL;
            CHECK(!stqr_fence_capture(c,&both) && stqr_fence_count(both)==2);
            stqr_fence_close(both);
            CHECK(!stqr_sync_through(c,&a,&durable));
            CHECK(!memcmp(durable.boot.bytes,a.boot.bytes,16) && durable.sequence>=a.sequence);
            CHECK(!stqr_pending_mark(c,&b) && b.sequence);
            CHECK(memcmp(a.boot.bytes,b.boot.bytes,16));
            CHECK(!stqr_sync(c));
        }
        {
            /* Routing a subscription retains an accepted dependency. The format
             * client explicitly fences before publishing on another owner. */
            stqr_object_id left={{1}},right={{0x81}};
            stqr_id sid; stqr_u64 cursor; stqr_commit_mark before,after; stqr_fence *retained=NULL;
            o=fresh();o.accepted=1;CHECK(!stqr_put(c,left,"volatile",8,&o,&info));
            CHECK(!stqr_pending_mark(c,&before) && before.sequence);
            CHECK(!stqr_request_id(&sid));
            CHECK(!stqr_subscribe(c,right,sid,0,0,0,NULL,&data,&n,&info,&cursor));stqr_free(data);
            CHECK(!stqr_fence_capture(c,&retained) && stqr_fence_count(retained)==1);
            stqr_fence_close(retained);
            CHECK(!stqr_unsubscribe(c,sid));
            CHECK(!stqr_sync(c));
            o=fresh();CHECK(!stqr_put(c,right,"dependent",9,&o,&info));
            CHECK(!stqr_sync(c));
            CHECK(!stqr_pending_mark(c,&after) && !after.sequence);
        }
        {
            stqr_client *writer = NULL;
            stqr_object_id left = {{1}}, right = {{0x81}};
            stqr_id a, b; stqr_u64 cursor; struct observer events = {0};
            stqr_set_update_handler(c,observe,&events);
            CHECK(!stqr_request_id(&a));CHECK(!stqr_request_id(&b));
            CHECK(!stqr_subscribe(c,left,a,0,0,0,NULL,&data,&n,&info,&cursor));stqr_free(data);
            unsigned lost = events.lost;
            CHECK(!stqr_subscribe(c,right,b,0,0,0,NULL,&data,&n,&info,&cursor));stqr_free(data);
            CHECK(events.lost == lost); /* Routing must preserve the first subscription. */
            CHECK(stqr_subscribe(c,right,a,0,0,0,NULL,&data,&n,&info,&cursor)==-EBUSY);
            CHECK(!stqr_dial(&writer,url,getenv("STQR_TEST_USER"),getenv("STQR_TEST_PASSWORD"),bucket,"fs",3000));
            o=fresh();CHECK(!stqr_put(writer,left,"left",4,&o,&info));
            wait_change(c,&events,1);CHECK(!memcmp(events.last.subscription.bytes,a.bytes,16));
            o=fresh();CHECK(!stqr_put(writer,right,"right",5,&o,&info));
            wait_change(c,&events,2);CHECK(!memcmp(events.last.subscription.bytes,b.bytes,16));
            CHECK(!stqr_unsubscribe(c,a));
            o=fresh();CHECK(!stqr_put(writer,left,"again",5,&o,&info));CHECK(stqr_poll(c,20)==0);
            o=fresh();CHECK(!stqr_put(writer,right,"still",5,&o,&info));
            wait_change(c,&events,3);CHECK(!memcmp(events.last.subscription.bytes,b.bytes,16));
            CHECK(!stqr_unsubscribe(c,b));CHECK(events.lost==lost);stqr_close(writer);
            CHECK(!stqr_request_id(&a));CHECK(!stqr_request_id(&b));
            CHECK(!stqr_subscribe(c,left,a,0,0,0,NULL,&data,&n,&info,&cursor));stqr_free(data);
            CHECK(!stqr_subscribe(c,right,b,0,0,0,NULL,&data,&n,&info,&cursor));stqr_free(data);
            CHECK(!stqr_reconnect(c));CHECK(events.lost==lost+1);
            CHECK(!stqr_subscribe(c,left,a,0,0,0,NULL,&data,&n,&info,&cursor));stqr_free(data);
            CHECK(!stqr_subscribe(c,right,b,0,0,0,NULL,&data,&n,&info,&cursor));stqr_free(data);
            CHECK(events.lost==lost+1);
            CHECK(!stqr_unsubscribe(c,a));CHECK(!stqr_unsubscribe(c,b));
            stqr_set_update_handler(c,NULL,NULL);
        }
        {
            /* Streamed writes must use the same owner redirect path as small
             * operations. Start on the wrong owner and alternate both ranges. */
            size_t length=(2U<<20)+17;
            unsigned char *payload=malloc(length);CHECK(payload);memset(payload,0x5a,length);
            for (unsigned side=0;side<2;side++) {
                memset(&id,0,sizeof(id));id.bytes[0]=side?0xa1:0x21;
                o=fresh();CHECK(!stqr_put(c,id,payload,length,&o,&info));CHECK(info.length==length);
                CHECK(!stqr_get(c,id,&data,&n,&info));
                CHECK(n==length && !memcmp(data,payload,n));stqr_free(data);
            }
            memset(payload,0x37,length);
            for (unsigned side=0;side<2;side++) {
                stqr_object_id other={{0}};other.bytes[0]=side?1:0x81;
                memset(&id,0,sizeof(id));id.bytes[0]=side?0xa1:0x21;
                /* Force a redirect for both ranged writes and append, too.
                 * Check the preserved prefix and the returned append offset. */
                CHECK(!stqr_stat(c,other,&info));
                o=fresh();CHECK(!stqr_put_range(c,id,17,payload,length-17,&o,&info));
                CHECK(info.length==length);
                CHECK(!stqr_get(c,id,&data,&n,&info));
                CHECK(n==length);
                for (unsigned j=0;j<17;j++) CHECK(((unsigned char *)data)[j]==0x5a);
                CHECK(!memcmp((unsigned char *)data+17,payload,n-17));stqr_free(data);
                CHECK(!stqr_stat(c,other,&info));
                o=fresh();CHECK(!stqr_append(c,id,payload,length,&o,&info,&offset));
                CHECK(offset==length && info.length==2*length);
                CHECK(!stqr_get(c,id,&data,&n,&info));
                CHECK(n==2*length);
                for (unsigned j=0;j<17;j++) CHECK(((unsigned char *)data)[j]==0x5a);
                CHECK(!memcmp((unsigned char *)data+17,payload,length-17));
                CHECK(!memcmp((unsigned char *)data+length,payload,length));stqr_free(data);
            }
            free(payload);
        }
        stqr_close(c);puts("cluster routing and independent subscriptions passed");return 0;
    }
    if (mode) {
        if (!strcmp(mode,"disconnect")) {
            o = fresh(); CHECK(stqr_append(c,id,"x",1,&o,&info,&offset) == -EINPROGRESS);
            CHECK(stqr_stat(c,id,&info) == -ENOTCONN);
        } else if (!strcmp(mode,"subscription-length")) {
            struct observer events = {0}; stqr_set_update_handler(c,observe,&events);
            CHECK(stqr_stat(c,id,&info) == -EPROTO);
            CHECK(events.lost == 1 && !events.changes);
            CHECK(stqr_stat(c,id,&info) == -ENOTCONN);
            stqr_set_update_handler(c,NULL,NULL);
        } else if (!strcmp(mode,"length")) {
            CHECK(stqr_get(c,id,&data,&n,&info) == -EPROTO); CHECK(data == NULL);
            CHECK(stqr_stat(c,id,&info) == -ENOTCONN);
        } else if (!strcmp(mode,"malformed")) {
            CHECK(stqr_stat(c,id,&info) == -EPROTO);
            CHECK(stqr_stat(c,id,&info) == -ENOTCONN);
        } else CHECK(0);
        stqr_close(c); puts("fault test passed"); return 0;
    }
    CHECK(stqr_stat(c,id,&info) == -ENOENT); CHECK(stqr_status(c) == 404);
    {
        stqr_space space;
        CHECK(!stqr_bucket_space(c,&space));
        CHECK(!space.quota_limited && space.total > 0 && space.available > 0);
        CHECK(space.total-space.free == space.used && space.available <= space.free);
    }
    o = fresh(); o.absent = 1;
    { int err=stqr_put(c,id,"hello",5,&o,&info);if(err)fprintf(stderr,"PUT: error %d HTTP %d\n",err,stqr_status(c));CHECK(!err); } CHECK(info.length == 5);
    CHECK(!stqr_get(c,id,&data,&n,&info)); CHECK(n == 5 && !memcmp(data,"hello",5)); stqr_free(data);
    {
        stqr_commit_mark mark, wrong, durable;
        o = fresh(); o.accepted = 1;
        { int err=stqr_put(c,id,"hello",5,&o,&info);if(err)fprintf(stderr,"PUT: error %d HTTP %d\n",err,stqr_status(c));CHECK(!err); }
        CHECK(!stqr_pending_mark(c,&mark) && mark.sequence);
        wrong = mark; wrong.boot.bytes[0] ^= 1;
        CHECK(stqr_sync_through(c,&wrong,&durable) == -ESTALE);
        CHECK(!stqr_pending_mark(c,&wrong) && wrong.sequence == mark.sequence);
        CHECK(!stqr_sync(c)); CHECK(!stqr_pending_mark(c,&mark) && !mark.sequence);
    }
    {
        stqr_client *watch = NULL; stqr_id sid; stqr_u64 cursor;
        struct observer events = {0};
        CHECK(!stqr_dial(&watch,url,getenv("STQR_TEST_USER"),getenv("STQR_TEST_PASSWORD"),bucket,"fs",3000));
        CHECK(stqr_capabilities(watch) & STQR_CAP_SUBSCRIPTIONS);
        stqr_set_update_handler(watch,observe,&events);
        CHECK(!stqr_request_id(&sid));
        CHECK(!stqr_subscribe(watch,id,sid,1,1,3,NULL,&data,&n,&info,&cursor));
        CHECK(n == 3 && !memcmp(data,"ell",3)); stqr_free(data);
        o = fresh(); CHECK(!stqr_put(c,id,"HELLO",5,&o,&info));
        wait_change(watch,&events,1);
        CHECK(events.last.cursor == cursor+1 && events.last.length == info.length);
        CHECK(events.last.change == STQR_UPDATE_REPLACE && events.last.size == 3 && !memcmp(events.data,"ELL",3));
        CHECK(!stqr_unsubscribe(watch,sid));
        o = fresh(); { int err=stqr_put(c,id,"hello",5,&o,&info);if(err)fprintf(stderr,"PUT: error %d HTTP %d\n",err,stqr_status(c));CHECK(!err); }
        CHECK(stqr_poll(watch,20) == 0);
        CHECK(!stqr_request_id(&sid));
        CHECK(!stqr_subscribe(watch,id,sid,0,0,0,NULL,&data,&n,&info,&cursor)); stqr_free(data);
        o = fresh(); CHECK(!stqr_delete(c,id,&o)); wait_change(watch,&events,2);
        CHECK(events.last.change == STQR_UPDATE_DELETE);
        o = fresh(); { int err=stqr_put(c,id,"hello",5,&o,&info);if(err)fprintf(stderr,"PUT: error %d HTTP %d\n",err,stqr_status(c));CHECK(!err); } wait_change(watch,&events,3);
        CHECK(events.last.change == STQR_UPDATE_REPLACE && events.last.size == 5);
        cursor = events.last.cursor;
        CHECK(!stqr_reconnect(watch)); CHECK(events.lost == 1);
        CHECK(!stqr_subscribe(watch,id,sid,0,0,0,&cursor,&data,&n,&info,&offset));
        CHECK(offset > cursor && n == 5 && !memcmp(data,"hello",5)); stqr_free(data);
        CHECK(stqr_subscribe(watch,id,sid,0,0,0,NULL,&data,&n,&info,&offset) == -EBUSY);
        CHECK(!stqr_unsubscribe(watch,sid));
        for (int ranged = 0; ranged <= 1; ranged++) {
            unsigned before = events.changes;
            CHECK(!stqr_request_id(&sid));
            CHECK(!stqr_invalidate(watch,id,sid,ranged,ranged ? 1 : 0,
                                   ranged ? 3 : 0,NULL,&data,&n,&info,&cursor));
            CHECK(n == (size_t)(ranged ? 3 : 5));
            CHECK(!memcmp(data,ranged ? "ell" : "hello",n));stqr_free(data);
            o=fresh();CHECK(!stqr_put(c,id,"HELLO",5,&o,&info));
            wait_change(watch,&events,before+1);
            CHECK(events.last.change == STQR_UPDATE_INVALIDATED && events.last.size == 0);
            CHECK(!stqr_unsubscribe(watch,sid));
            o=fresh();CHECK(!stqr_put(c,id,"hello",5,&o,&info));
            CHECK(!stqr_poll(watch,10));
            CHECK(events.changes == before+1);
        }
        {
            struct async_result result={0};unsigned before=events.changes;
            CHECK(!stqr_request_id(&sid));
            CHECK(!stqr_invalidate_async(watch,id,sid,1,1,3,NULL,&cursor,async_completed,&result));
            async_wait(watch,&result,1);
            CHECK(!result.error && result.size==3 && !memcmp(result.data,"ell",3));
            stqr_free(result.data);
            o=fresh();CHECK(!stqr_put(c,id,"HELLO",5,&o,&info));
            wait_change(watch,&events,before+1);
            CHECK(events.last.change == STQR_UPDATE_INVALIDATED && events.last.size == 0);
            o=fresh();CHECK(!stqr_put(c,id,"hello",5,&o,&info));
        }
        stqr_close(watch); CHECK(events.lost == 2);
    }
    o = fresh();
    CHECK(!stqr_append(c,id," world",6,&o,&info,&offset)); CHECK(offset == 5 && info.length == 11);
    previous = info;
    CHECK(!stqr_append(c,id," world",6,&o,&info,&offset)); CHECK(offset == 5 && info.length == previous.length && info.length == 11);
    CHECK(!stqr_get_range(c,id,6,5,&data,&n,&info)); CHECK(n == 5 && !memcmp(data,"world",5)); stqr_free(data);
    o = fresh();
    CHECK(!stqr_cas(c,id,0,6,"world",5,"STQR!",5,&o,&info));
    o = fresh(); o.has_compare = 1; o.compare = "hello world"; o.compare_size = 11;
    CHECK(stqr_put(c,id,"bad",3,&o,&info) == -EAGAIN); CHECK(stqr_status(c) == 412);
    CHECK(!stqr_stat(c,id,&info));
    o = fresh();
    CHECK(!stqr_cas(c,id,1,0,"hello STQR!",11,"new",3,&o,&info)); CHECK(info.length == 3);
    o = fresh(); CHECK(!stqr_put_range(c,id,1,"XX",2,&o,&info));
    CHECK(!stqr_get(c,id,&data,&n,&info)); CHECK(n == 3 && !memcmp(data,"nXX",3)); stqr_free(data);
    o = fresh(); CHECK(!stqr_trunc(c,id,1,&o,&info)); CHECK(info.length == 1);
    CHECK(!stqr_reconnect(c)); CHECK(!stqr_get(c,id,&data,&n,&info)); CHECK(n == 1 && !memcmp(data,"n",1)); stqr_free(data);
    {
        size_t length = (5U << 19) + 17, j;
        unsigned char *big = malloc(length); CHECK(big);
        for (j = 0; j < length; j++) big[j] = (unsigned char)(j*13);
        o = fresh(); CHECK(!stqr_put(c,id,big,length,&o,&info)); CHECK(info.length == length);
        CHECK(!stqr_get(c,id,&data,&n,&info)); CHECK(n == length && !memcmp(data,big,n)); stqr_free(data);
        {
            stqr_id sid; stqr_u64 cursor;
            CHECK(!stqr_request_id(&sid));
            CHECK(!stqr_subscribe(c,id,sid,0,0,0,NULL,&data,&n,&info,&cursor));
            CHECK(n == length && !memcmp(data,big,n)); stqr_free(data);
            CHECK(!stqr_unsubscribe(c,sid));
        }
        o = fresh(); CHECK(!stqr_append(c,id,big,length,&o,&info,&offset)); CHECK(offset == length && info.length == 2*length);
        CHECK(!stqr_get_range(c,id,length,length,&data,&n,&info)); CHECK(n == length && !memcmp(data,big,n)); stqr_free(data);
        free(big);
    }
    o = fresh(); CHECK(!stqr_put(c,id,NULL,0,&o,&info));
    CHECK(!stqr_get(c,id,&data,&n,&info)); CHECK(n == 0); stqr_free(data);
    o = fresh(); CHECK(!stqr_delete(c,id,&o)); CHECK(stqr_get(c,id,&data,&n,&info) == -ENOENT);
    stqr_close(c); stqr_close(NULL);
    CHECK(stqr_dial(&c,url,getenv("STQR_TEST_USER"),"wrong-password",bucket,"fs",3000) == -EACCES);
    CHECK(!c);
    puts("C client integration passed");
    return 0;
}
