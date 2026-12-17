/* SPDX-License-Identifier: GPL-3.0-only */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/mount.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/xattr.h>
#include <unistd.h>
#define CHECK(x) do {if(!(x)){fprintf(stderr,"native overlay check failed: %s:%d %s (errno=%d)\n",__FILE__,__LINE__,#x,errno);exit(1);}}while(0)
#include "acl.h"
static unsigned long long writeback_batches(void)
{
 char *line=NULL;size_t size=0;int mounted=0,found=0;unsigned long long count=0;
 FILE *f=fopen("/proc/self/mountstats","r");CHECK(f);
 while(getline(&line,&size,f)>0){
  if(strstr(line," mounted on /mnt "))mounted=1;
  else if(strstr(line,"device "))mounted=0;
  if(mounted&&strstr(line,"stqr:")){
   char *field=strstr(line,"writeback_batches=");CHECK(field);
   count=strtoull(field+strlen("writeback_batches="),NULL,10);found=1;break;
  }
 }
 free(line);CHECK(!fclose(f));CHECK(found);return count;
}
static void mutable_sparse_read(void)
{
 int fd=open("/mnt/mutable-sparse-read",O_CREAT|O_EXCL|O_RDWR,0600);CHECK(fd>=0);
 char original[4096];memset(original,'A',sizeof original);
 CHECK(write(fd,original,sizeof original)==(ssize_t)sizeof original);
 CHECK(!ftruncate(fd,8192));
 char *p=mmap(NULL,4096,PROT_READ|PROT_WRITE,MAP_SHARED,fd,0);CHECK(p!=MAP_FAILED);
 p[0]='Z';CHECK(!msync(p,4096,MS_SYNC));CHECK(!fsync(fd));
 char data[8192];ssize_t got=pread(fd,data,sizeof data,0);
 printf("KSTQR_MUTABLE_SPARSE_READ bytes=%zd errno=%d\n",got,errno);
 CHECK(got==(ssize_t)sizeof data);CHECK(data[0]=='Z'&&data[4095]=='A');
 for(unsigned i=4096;i<sizeof data;i++)CHECK(!data[i]);
 CHECK(!posix_fadvise(fd,4096,4096,POSIX_FADV_DONTNEED));
 memset(data,0x5a,4096);got=pread(fd,data,4096,4096);
 CHECK(got==4096);for(unsigned i=0;i<4096;i++)CHECK(!data[i]);
 CHECK(!munmap(p,4096));CHECK(!close(fd));CHECK(!unlink("/mnt/mutable-sparse-read"));
}
/* Dirty disjoint pages like a sparse journal. Every other page is a hole,
 * forcing multiple batches on one inode. Verify the published bytes after
 * releasing the mapping and discarding the local page cache. */
static void sparse_writeback(void)
{
 enum { pages = 192, length = pages * 4096 };
 int fd=open("/mnt/sparse-writeback",O_CREAT|O_EXCL|O_RDWR,0600);CHECK(fd>=0);
 CHECK(!ftruncate(fd,length));
 unsigned char *p=mmap(NULL,length,PROT_READ|PROT_WRITE,MAP_SHARED,fd,0);
 CHECK(p!=MAP_FAILED);
 unsigned long long before=writeback_batches();
 for(unsigned i=0;i<pages;i+=2)p[i*4096]=(unsigned char)(i+1);
 CHECK(!msync(p,length,MS_SYNC));CHECK(!fsync(fd));
 CHECK(writeback_batches()>before+1);
 CHECK(!munmap(p,length));
 CHECK(!posix_fadvise(fd,0,length,POSIX_FADV_DONTNEED));
 unsigned char *data=malloc(length);CHECK(data);
 CHECK(pread(fd,data,length,0)==length);
 for(unsigned i=0;i<length;i++)
  CHECK(data[i]==(i%8192==0?i/4096+1:0));
 free(data);CHECK(!close(fd));CHECK(!unlink("/mnt/sparse-writeback"));
 puts("KSTQR_SPARSE_WRITEBACK_PASS");
}
static void mmap_growth(void)
{
 int fd=open("/mnt/mmap-grow",O_CREAT|O_EXCL|O_RDWR,0600);CHECK(fd>=0);
 CHECK(!ftruncate(fd,4096));
 char *p=mmap(NULL,4096,PROT_READ|PROT_WRITE,MAP_SHARED,fd,0);CHECK(p!=MAP_FAILED);
 p[0]='A';p[2047]='B';p[3072]='C';
 unsigned long long before=writeback_batches();
 CHECK(!ftruncate(fd,8192));
 CHECK(writeback_batches()==before); /* Growth must not force dirty mmap I/O. */
 struct stat st;CHECK(!fstat(fd,&st)&&st.st_size==8192);
 CHECK(p[0]=='A'&&p[2047]=='B'&&p[3072]=='C');
 CHECK(!msync(p,4096,MS_SYNC));CHECK(!fsync(fd));
 char data[8192];CHECK(pread(fd,data,sizeof data,0)==(ssize_t)sizeof data);
 CHECK(data[0]=='A'&&data[2047]=='B'&&data[3072]=='C');
 for(unsigned i=4096;i<sizeof data;i++)CHECK(!data[i]);
 p[0]='D';p[2047]='E';
 CHECK(!ftruncate(fd,2048)); /* Shrink must still drain pending writeback. */
 CHECK(!fstat(fd,&st)&&st.st_size==2048);
 CHECK(!ftruncate(fd,8192));CHECK(!fsync(fd));
 CHECK(pread(fd,data,sizeof data,0)==(ssize_t)sizeof data);
 CHECK(data[0]=='D'&&data[2047]=='E');
 for(unsigned i=2048;i<sizeof data;i++)CHECK(!data[i]);
 CHECK(!munmap(p,4096));CHECK(!close(fd));CHECK(!unlink("/mnt/mmap-grow"));
 puts("KSTQR_OVERLAY_MMAP_GROWTH_PASS");
}
static void legacy_local_index(void)
{
 const char *paths[]={"/fresh/legacy-local-index","/mnt/legacy-local-index"};
 for(unsigned n=0;n<2;n++){
  int fd=open(paths[n],O_RDONLY);CHECK(fd>=0);
  char data[32768];CHECK(pread(fd,data,sizeof data,0)==(ssize_t)sizeof data);
  CHECK(!memcmp(data,"\xda\x1ajour",6));
  for(unsigned i=6;i<16384;i++)CHECK(data[i]=='J');
  for(unsigned i=16384;i<sizeof data;i++)CHECK(!data[i]);
  CHECK(!posix_fadvise(fd,0,sizeof data,POSIX_FADV_DONTNEED));
  char *p=mmap(NULL,sizeof data,PROT_READ,MAP_SHARED,fd,0);CHECK(p!=MAP_FAILED);
  CHECK(!memcmp(p,data,sizeof data));CHECK(!munmap(p,sizeof data));CHECK(!close(fd));
 }
 int fd=open("/fresh/legacy-historical-index",O_RDONLY);CHECK(fd>=0);char c;
 errno=0;CHECK(pread(fd,&c,1,0)==-1&&errno==EIO);CHECK(!close(fd));
 puts("KSTQR_LEGACY_LOCAL_INDEX_PASS");
}
/* snapd checkpoints state.json by syncing a newly created temporary file,
 * renaming it over the old file, and syncing the parent directory. */
static void atomic_checkpoint(void)
{
 const char *dir="/mnt/live-directory";
 char tmp[96];
 const char *state="/mnt/live-directory/state.json";
 const size_t size=512 * 1024; /* larger than the published Snap state (~300 KiB) */
 char *data=malloc(size);CHECK(data);memset(data,'S',size);
 /* Model /run on a PXE root. Check every checkpoint still resolves
  * through the same mounted tmpfs after changes to the overlay index. */
 const char *run="/mnt/run-test";
 struct stat mounted;
 CHECK(!mkdir(run,0755));
 CHECK(!mount("tmpfs",run,"tmpfs",MS_NODEV|MS_NOSUID,"size=1m"));
 CHECK(!stat(run,&mounted));
 /* The initramfs update policy replaces the inherited state before PID1. */
 int policy=open("/mnt/live-directory/state.json.policy",O_CREAT|O_EXCL|O_WRONLY,0600);
 CHECK(policy>=0);CHECK(write(policy,"policy",6)==6);CHECK(!close(policy));
 CHECK(!rename("/mnt/live-directory/state.json.policy",state));
 /* Exercise fresh negative lookups as well as reuse of an old name. */
 for(unsigned pass=0;pass<16;pass++){
  int n=snprintf(tmp,sizeof(tmp),"%s/state.json.%010u~",dir,pass<3?0:pass);
  CHECK(n>0&&(size_t)n<sizeof(tmp));
  int fd=open(tmp,O_CREAT|O_EXCL|O_WRONLY|O_CLOEXEC,0600);CHECK(fd>=0);
  CHECK(!fchmod(fd,0600)); /* snapd's AtomicFile sets mode after CreateTemp */
  data[0]=(char)('0'+pass);
  CHECK(write(fd,data,size)==(ssize_t)size);
  CHECK(!fsync(fd));
  CHECK(!close(fd));
  CHECK(!rename(tmp,state));
  fd=open(dir,O_RDONLY|O_DIRECTORY);CHECK(fd>=0);
  CHECK(!fsync(fd));
  CHECK(!close(fd));
  CHECK(access(tmp,F_OK)<0&&errno==ENOENT);
  fd=open(state,O_RDONLY);CHECK(fd>=0);
  struct stat st;CHECK(!fstat(fd,&st)&&st.st_size==(off_t)size);
  char first=0;CHECK(read(fd,&first,1)==1&&first==data[0]);
  CHECK(!stat(run,&st)&&st.st_dev==mounted.st_dev);
  CHECK(!close(fd));
 }
 CHECK(!unlink(state));
 CHECK(!umount(run));
 CHECK(!rmdir(run));
 free(data);
 puts("KSTQR_ATOMIC_CHECKPOINT_PASS");
}
static void links(const char *root, const char *alias, int changed)
{
 struct stat st, other;
 char buf[64]={0};
 CHECK(!chdir(root));
 CHECK(!stat("go.txt",&st));
 fprintf(stderr,"overlay-links root=%s alias=%s got nlink=%lu expected=%d\n",
         root,alias?alias:"-", (unsigned long)st.st_nlink,alias?2:1);
 CHECK(st.st_nlink==(alias?2u:1u));
 if(alias){
  CHECK(!stat(alias,&other));
  CHECK(st.st_ino==other.st_ino && other.st_nlink==2);
 }
 CHECK(getxattr("go.txt","user.from-go",buf,sizeof buf)==11);
 CHECK(!memcmp(buf,changed?"VM metadata":"Go metadata",11));
 CHECK(readlink("go-link",buf,sizeof buf)==6 && !memcmp(buf,"go.txt",6));
 int fd=open("go-link",O_RDONLY);
 CHECK(fd>=0 && read(fd,buf,sizeof buf)==13);
 CHECK(!memcmp(buf,changed?"Hello from Go":"hello from Go",13));
 CHECK(!close(fd));
 CHECK(!chdir("/"));
}

int main(int argc,char **argv){
 if(argc==2){
  if(!strcmp(argv[1],"edit")){
   links("/mnt","go-alias",0);
   int fd=open("/mnt/go-alias",O_WRONLY);
   CHECK(fd>=0 && write(fd,"H",1)==1 && !fsync(fd) && !close(fd));
   CHECK(!setxattr("/mnt/go.txt","user.from-go","VM metadata",11,XATTR_REPLACE));
   links("/mnt","go-alias",1);
   CHECK(!rename("/mnt/go-alias","/mnt/moved-alias"));
   links("/mnt","moved-alias",1);
   CHECK(!unlink("/mnt/moved-alias"));
  } else if(!strcmp(argv[1],"sibling")){
   links("/fresh","go-alias",0);
   return 0;
  }
  links("/mnt",NULL,1);
  links("/readonly","go-alias",0);
  return 0;
 }
 test_acl(0);
 legacy_local_index();
 atomic_checkpoint();
 mutable_sparse_read();
 sparse_writeback();
 mmap_growth();
 char value[64];
 CHECK(!setxattr("/mnt","user.native","directory",9,0));
 CHECK(getxattr("/mnt","user.native",value,sizeof value)==9&&!memcmp(value,"directory",9));
 CHECK(!setxattr("/mnt/new-file","user.native","regular",7,0));
 int fd=open("/mnt/overlay-source",O_RDWR);CHECK(fd>=0);
 char *map=mmap(NULL,2U<<20,PROT_READ|PROT_WRITE,MAP_SHARED,fd,0);CHECK(map!=MAP_FAILED);
 CHECK(map[4096]=='L'&&map[1048580]=='Q');memcpy(map+4096,"MM",2);
 CHECK(!msync(map,2U<<20,MS_SYNC));CHECK(!munmap(map,2U<<20));CHECK(!close(fd));
 fd=open("/fresh/go.txt",O_RDWR);CHECK(fd>=0);errno=0;
 map=mmap(NULL,4096,PROT_READ|PROT_WRITE,MAP_SHARED,fd,0);CHECK(map==MAP_FAILED&&errno==EROFS);close(fd);
 fd=open("/mnt/orphan",O_CREAT|O_RDWR|O_EXCL,0600);CHECK(fd>=0);CHECK(write(fd,"before",6)==6);
 CHECK(!unlink("/mnt/orphan"));CHECK(pwrite(fd,"after!",6,0)==6);CHECK(!fsync(fd));CHECK(pread(fd,value,6,0)==6&&!memcmp(value,"after!",6));close(fd);CHECK(access("/mnt/orphan",F_OK)<0&&errno==ENOENT);
 CHECK(!mkfifo("/mnt/fifo",0600));CHECK(!unlink("/mnt/fifo"));
 puts("KSTQR_NATIVE_OVERLAY_MMAP_XATTR_PASS");return 0;
}
