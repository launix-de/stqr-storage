/* SPDX-License-Identifier: GPL-3.0-only */
#include "stqr.h"
#include <stdio.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#define CHECK(x) do {int e=(x);if(e){fprintf(stderr,"line %d: error %d: %s\n",__LINE__,e,#x);return 1;}}while(0)
int main(void){
 stqr_client *c=NULL;stqr_fence *fence=NULL;stqr_request_owner owner;stqr_id bucket;stqr_object_id oid={{1}};stqr_options o={0};stqr_info info;void *data=NULL;size_t n=0;char line[32];
 CHECK(stqr_parse_id(getenv("STQR_TEST_BUCKET"),&bucket));
 CHECK(stqr_dial(&c,getenv("STQR_TEST_URL"),getenv("STQR_TEST_USER"),getenv("STQR_TEST_PASSWORD"),bucket,"opaque-recovery",15000));
 int lease_error=stqr_object_lease(c,0);
 if(getenv("STQR_TEST_BAD_GRANT")){
  if(lease_error!=-EPROTO){fprintf(stderr,"invalid grant error %d\n",lease_error);return 1;}
  stqr_close(c);puts("GRANT_REJECTED");return 0;
 }
 CHECK(lease_error);CHECK(stqr_current_owner(c,&owner));CHECK(stqr_request_id(&o.request_id));
 if(getenv("STQR_TEST_PENDING_ACK"))o.accepted=1;
 CHECK(stqr_put(c,oid,"before",6,&o,&info));
 if(getenv("STQR_TEST_PENDING_ACK")){CHECK(stqr_fence_capture(c,&fence));}
 else{CHECK(stqr_sync(c));}
 puts("LEASE_READY");fflush(stdout);if(!fgets(line,sizeof(line),stdin))return 1;
 if(getenv("STQR_TEST_PENDING_ACK")){CHECK(stqr_sync(c));CHECK(stqr_fence_wait(fence));stqr_fence_close(fence);}
 if(getenv("STQR_TEST_OWNER_WORKER")){
  stqr_owner_reconnect *attempt=NULL;
  if(stqr_poll(c,100)>=0){fprintf(stderr,"old owner did not disconnect\n");return 1;}
  CHECK(stqr_owner_reconnect_begin(c,&owner,&attempt));
  if(!attempt){fprintf(stderr,"owner reconnect not started\n");return 1;}
  CHECK(stqr_owner_reconnect_wait(attempt));
  CHECK(stqr_owner_reconnect_finish(c,attempt));
 }
 /* The data API must proceed without a consumer-side retry loop. */
 if(getenv("STQR_TEST_BAD_HELLO")){
  int failed=stqr_get(c,oid,&data,&n,&info);
  if(failed!=-ESTALE){fprintf(stderr,"bad HELLO accepted: %d\n",failed);return 1;}
 }

 CHECK(stqr_get(c,oid,&data,&n,&info));
 if(n!=6 || memcmp(data,"before",6))return 1;
 stqr_free(data);
 CHECK(stqr_request_id(&o.request_id));CHECK(stqr_put(c,oid,"after",5,&o,&info));CHECK(stqr_sync(c));
 CHECK(stqr_object_lease_end(c));stqr_close(c);puts("CLIENT_RESUMED");return 0;
}
