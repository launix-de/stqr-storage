/* SPDX-License-Identifier: GPL-3.0-only */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#include "subscription_wait.h"
#define CHECK(x) do { if (!(x)) { fprintf(stderr,"buffered line %d: %s (%s)\n",__LINE__,#x,strerror(errno)); exit(1); } } while(0)
static void control(const char *endpoint, const char *action)
{
    char url[512]; int status;
    CHECK(snprintf(url,sizeof(url),"%s/__kstqr_test/%s",endpoint,action)<(int)sizeof(url));
    pid_t child=fork(); CHECK(child>=0);
    if(!child){execl("/bin/wget","wget","-q","-O","/dev/null",url,(char *)NULL);_exit(127);}
    CHECK(waitpid(child,&status,0)==child && WIFEXITED(status) && !WEXITSTATUS(status));
}
static void contents(int fd, const char *expected, size_t length)
{
    char *actual=malloc(length); CHECK(actual);
    CHECK(pread(fd,actual,length,0)==(ssize_t)length);
    CHECK(!memcmp(actual,expected,length)); free(actual);
}
int main(int argc,char **argv)
{
    const size_t length=3*4096+37;
    char *expected=calloc(1,length); CHECK(expected); CHECK(argc==2);
    setvbuf(stdout,NULL,_IOLBF,0);
    int fd=open("/mnt/buffered-write",O_CREAT|O_TRUNC|O_RDWR,0600); CHECK(fd>=0);
    /* Decisive negative control: a write-through implementation receives an
     * immediate EREMOTEIO here. Buffered writes must succeed even while the
     * server refuses object mutations; the explicit fsync reports the error. */
    control(argv[1],"writeback-fail");
    for(unsigned n=0;n<64;n++) {
        char data[64]; memset(data,'A'+n%26,sizeof(data));
        CHECK(write(fd,data,sizeof(data))==(ssize_t)sizeof(data));
        memcpy(expected+n*sizeof(data),data,sizeof(data));
    }
    CHECK(pwrite(fd,"tail",4,length-4)==4); memcpy(expected+length-4,"tail",4);
    struct stat st; CHECK(!fstat(fd,&st)); CHECK(st.st_size==(off_t)length);
    CHECK(lseek(fd,0,SEEK_END)==(off_t)length);
    contents(fd,expected,length);
    CHECK(fsync(fd)<0 && errno==EREMOTEIO);
    contents(fd,expected,length);
    control(argv[1],"writeback-retry");
    int err=-1;
    for(unsigned attempt=0;attempt<3;attempt++) {
        err=fsync(fd); if(!err)break; CHECK(errno==EREMOTEIO);
    }
    CHECK(!err); control(argv[1],"writeback-verified");
    int other=test_open_eventually("/other/buffered-write",O_RDONLY); CHECK(other>=0);
    char *observed=malloc(length); CHECK(observed);
    CHECK(test_pread_eventually(other,observed,length,0,expected)==(ssize_t)length);
    CHECK(!close(other)); free(observed);
    /* An uncached partial page retains its old prefix/suffix. Local extension
     * and sparse zeroes survive subsequent metadata refreshes and writeback. */
    CHECK(!posix_fadvise(fd,0,length,POSIX_FADV_DONTNEED));
    CHECK(pwrite(fd,"patch",5,127)==5); memcpy(expected+127,"patch",5);
    contents(fd,expected,length);
    /* An explicit timestamp following buffered writes must win over the
     * backend publication's automatic mtime update. */
    struct timespec times[2]={{.tv_sec=1000000000,.tv_nsec=123456789},
                            {.tv_sec=1000000001,.tv_nsec=987654321}};
    CHECK(!futimens(fd,times)); CHECK(!fsync(fd)); CHECK(!fstat(fd,&st));
    CHECK(st.st_mtim.tv_sec==times[1].tv_sec && st.st_mtim.tv_nsec==times[1].tv_nsec);
    contents(fd,expected,length);
    CHECK(!ftruncate(fd,4096+19)); CHECK(!ftruncate(fd,length));
    memset(expected+4096+19,0,length-4096-19); contents(fd,expected,length);
    CHECK(!close(fd));
    fd=open("/mnt/buffered-write",O_RDONLY); CHECK(fd>=0); contents(fd,expected,length); CHECK(!close(fd));
    free(expected);
    puts("KSTQR_BUFFERED_WRITE_PASS");
    return 0;
}
