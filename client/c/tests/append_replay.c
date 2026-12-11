/* SPDX-License-Identifier: GPL-3.0-only */
/* Model a lost append acknowledgement: the attempted request identity remains
 * reserved, so neither sync nor async retry may reread and append again. */
#include "../src/core.c"
#include <assert.h>
#include <stdio.h>

static void completed(void *arg,int error,int status,void *data,size_t n,
                      const stqr_info *info){
    (void)arg;(void)error;(void)status;(void)data;(void)n;(void)info;
    assert(!"replayed append must not reach completion");
}
int main(void){
    stqr_client *c=sq_alloc(sizeof(*c));
    stqr_object_id id={{1}};stqr_options o={.request_id={{2}}};
    stqr_info info={0};stqr_u64 start=0;
    assert(c);c->encrypted=1;c->encryption_ready=1;
    assert(!sq_append_attempt_record(c,o.request_id));
    assert(stqr_append(c,id,"x",1,&o,&info,&start)==-ESTALE);
    assert(stqr_append_async(c,id,"x",1,&o,&start,completed,NULL)==-ESTALE);
    assert(sq_append_attempt_present(c,o.request_id));
    stqr_close(c);
    puts("encrypted append replay blocked before reread");
    return 0;
}
