/* SPDX-License-Identifier: GPL-3.0-only */
#include "stqr.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
int main(void) {
 stqr_client *c=NULL;stqr_id bucket;
 const char *mode=getenv("STQR_TEST_MODE");
 if(stqr_parse_id(getenv("STQR_TEST_BUCKET"),&bucket))return 1;
 int err=stqr_dial(&c,getenv("STQR_TEST_URL"),getenv("STQR_TEST_USER"),getenv("STQR_TEST_PASSWORD"),bucket,getenv("STQR_TEST_FORMAT"),!strcmp(mode,"cancel")?150:20000);
 if(!strcmp(mode,"cancel")){if(err!=-ETIMEDOUT&&err!=-EHOSTUNREACH&&err!=-EAGAIN)goto fail;}
 else if(!strcmp(mode,"auth")){if(err!=-EACCES)goto fail;}
 else if(!strcmp(mode,"format")){if(err!=-EBUSY)goto fail;}
 else if(err)goto fail;
 if(!err&&!strcmp(mode,"acquire")){err=stqr_object_lease(c,0);if(err)goto fail;}
 stqr_close(c);puts("TEMPORARY_EXCLUSION_VERIFIED");return 0;
fail: fprintf(stderr,"unexpected dial result %d in %s\n",err,mode);stqr_close(c);return 1;
}
