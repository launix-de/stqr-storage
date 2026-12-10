// SPDX-License-Identifier: GPL-3.0-only
#include "port.h"
#include "kstqr.h"
#include <crypto/hash.h>
#include "ed25519/ed25519.h"
#include <linux/in.h>
#include <linux/delay.h>
#include <linux/ktime.h>
#include <linux/in6.h>
#include <linux/inet.h>
#include <linux/net.h>
#include <linux/tcp.h>
#include <linux/random.h>
#include <linux/sched/signal.h>
#include <linux/sched/mm.h>
#include <linux/slab.h>
#include <linux/vmalloc.h>
#include <linux/wait.h>
#include <linux/workqueue.h>
#include <linux/timer.h>
#include <linux/version.h>
#include <linux/completion.h>
#include <net/net_namespace.h>
#include <net/sock.h>
/* Unkeyed transforms are immutable after module initialization. Every caller
 * owns a distinct descriptor; sharing a transform never serializes hash work.
 * Module/fs/block lifetimes exclude direct callers at stop, and transport work
 * is drained before the algorithm references below are released.
 */
static struct crypto_shash *sq_sha1, *sq_sha256;

static void sq_hash_stop(void)
{
	if (sq_sha256)
		crypto_free_shash(sq_sha256);
	if (sq_sha1)
		crypto_free_shash(sq_sha1);
	sq_sha1 = sq_sha256 = NULL;
}

static int sq_hash_start(void)
{
	int err;

	sq_sha1 = crypto_alloc_shash("sha1", 0, 0);
	if (IS_ERR(sq_sha1)) {
		err = PTR_ERR(sq_sha1);
		sq_sha1 = NULL;
		return err;
	}
	sq_sha256 = crypto_alloc_shash("sha256", 0, 0);
	if (IS_ERR(sq_sha256)) {
		err = PTR_ERR(sq_sha256);
		sq_sha256 = NULL;
		sq_hash_stop();
		return err;
	}
	return 0;
}

/* Filesystem reclaim/read-ahead and writeback may synchronously wait for
 * these jobs. Both levels need reclaim rescuers; fences use a separate queue
 * because their workers themselves wait for transport jobs. Never flush work
 * on system_unbound_wq from a WQ_MEM_RECLAIM caller.
 */
static struct workqueue_struct *sq_transport_wq, *sq_fence_wq;
int ks_transport_start(void)
{
	int err = sq_hash_start();

	if (err)
		return err;
	sq_transport_wq = alloc_workqueue("kstqr-net", WQ_UNBOUND | WQ_MEM_RECLAIM, 0);
	if (!sq_transport_wq) {
		sq_hash_stop();
		return -ENOMEM;
	}
	sq_fence_wq = alloc_workqueue("kstqr-fence", WQ_UNBOUND | WQ_MEM_RECLAIM, 0);
	if (!sq_fence_wq) {
		destroy_workqueue(sq_transport_wq);
		sq_transport_wq = NULL;
		sq_hash_stop();
		return -ENOMEM;
	}
	return 0;
}
void ks_transport_stop(void)
{
	/* Fence jobs must finish while their transport dependency is still live. */
	destroy_workqueue(sq_fence_wq);
	destroy_workqueue(sq_transport_wq);
	sq_fence_wq = sq_transport_wq = NULL;
	sq_hash_stop();
}
void ks_queue_fence_work(struct work_struct *work)
{
	queue_work(sq_fence_wq, work);
}
struct stqr_socket {
	struct socket *sock;
	struct timer_list receive_deadline;
	void (*ready)(void *);
	void *ready_arg;
	void (*previous_ready)(struct sock *);
	void (*previous_state_change)(struct sock *);
	void (*previous_error_report)(struct sock *);
};
/* A partial frame has no further TCP edge when the peer stalls. Wake only the
 * existing receive work, never read/socket-fail in timer context. The parser
 * checks its inactivity clock and classifies the actual owner normally. */
static void sq_receive_timer(struct timer_list *timer)
{
#if LINUX_VERSION_CODE < KERNEL_VERSION(6, 9, 0)
    struct stqr_socket *s=from_timer(s,timer,receive_deadline);
#else
    struct stqr_socket *s=timer_container_of(s,timer,receive_deadline);
#endif
    struct sock *sk=s->sock->sk;
    read_lock_bh(&sk->sk_callback_lock);
    if(s->ready)s->ready(s->ready_arg);
    read_unlock_bh(&sk->sk_callback_lock);
}
void sq_receive_deadline(struct stqr_socket *s,unsigned ms)
{
    /* Include the current fractional tick. An early one-shot wake could
     * precede the parser's millisecond deadline and strand its next timeout. */
    if(ms)mod_timer(&s->receive_deadline,jiffies+msecs_to_jiffies(ms)+1);
    else timer_delete_sync(&s->receive_deadline);
}
static void sq_data_ready(struct sock *sk)
{
	struct stqr_socket *s;
    void (*previous)(struct sock *) = NULL;
	read_lock_bh(&sk->sk_callback_lock);
	s = sk->sk_user_data;
	if (s) {
        previous=s->previous_ready;
        if(s->ready)s->ready(s->ready_arg);
    }
	read_unlock_bh(&sk->sk_callback_lock);
    /* Keep the normal socket wakeups: a fragmented frame or legacy wrapper
     * can be blocked in kernel_recvmsg while the readiness worker is queued. */
    if(previous)previous(sk);
}
/* EOF and connection errors may arrive without payload bytes. Wake the same
 * event worker so outstanding asynchronous requests complete and reconnect.
 * Preserve socket waiters used by synchronous frame transfers as well. */
static void sq_socket_event(struct sock *sk, bool error)
{
    struct stqr_socket *s;
    void (*previous)(struct sock *) = NULL;
    read_lock_bh(&sk->sk_callback_lock);
    s = sk->sk_user_data;
    if (s) {
        previous = error ? s->previous_error_report : s->previous_state_change;
        if (s->ready)
            s->ready(s->ready_arg);
    }
    read_unlock_bh(&sk->sk_callback_lock);
    if (previous)
        previous(sk);
}
static void sq_state_change(struct sock *sk) { sq_socket_event(sk, false); }
static void sq_error_report(struct sock *sk) { sq_socket_event(sk, true); }
void sq_set_readable(struct stqr_socket *s, void (*ready)(void *), void *arg)
{
	struct sock *sk;
	if (!s)
		return;
	sk = s->sock->sk;
	write_lock_bh(&sk->sk_callback_lock);
	if (ready && !s->previous_ready) {
		s->previous_ready = sk->sk_data_ready;
		s->previous_state_change = sk->sk_state_change;
		s->previous_error_report = sk->sk_error_report;
		sk->sk_user_data = s;
		sk->sk_data_ready = sq_data_ready;
		sk->sk_state_change = sq_state_change;
		sk->sk_error_report = sq_error_report;
	}
	s->ready = ready;
	s->ready_arg = arg;
	if (!ready && s->previous_ready) {
		sk->sk_data_ready = s->previous_ready;
		sk->sk_state_change = s->previous_state_change;
		sk->sk_error_report = s->previous_error_report;
		sk->sk_user_data = NULL;
		s->previous_ready = NULL;
		s->previous_state_change = NULL;
		s->previous_error_report = NULL;
	}
	write_unlock_bh(&sk->sk_callback_lock);
}
void *sq_alloc(size_t n) { return kvzalloc(n ? n : 1, GFP_NOFS); }
void sq_free(void *p) { kvfree(p); }
void sq_secret_free(void *p, size_t n)
{
	if (p) {
		memzero_explicit(p, n);
		kvfree(p);
	}
}
int sq_random(void *p, size_t n)
{
	get_random_bytes(p, n);
	return 0;
}
int sq_hash(unsigned bits, const void *p, size_t n, stqr_u8 *out)
{
	struct crypto_shash *tfm = bits == 160 ? sq_sha1 : sq_sha256;

	if (!tfm)
		return -ENODEV;
	{
		SHASH_DESC_ON_STACK(desc, tfm);
		int err;

		desc->tfm = tfm;
		err = crypto_shash_digest(desc, p, n, out);
		shash_desc_zero(desc);
		return err;
	}
}

int sq_auth_sign(const char *password, const stqr_u8 salt[16],
                 const void *message, size_t message_len, stqr_u8 signature[64])
{
	static const u8 domain[] = "STQR public credential v1";
	struct crypto_shash *tfm;
	struct shash_desc *desc;
	u8 kdf_salt[sizeof(domain) + 16 + 4], material[64], u[32], next[32];
	u8 public_key[32], private_key[64];
	size_t password_len = strlen(password);
	int err = 0;
	unsigned int block, round, j;

	if (password_len > 4096 || message_len > 256)
		return -EINVAL;
	tfm = crypto_alloc_shash("hmac(sha256)", 0, 0);
	if (IS_ERR(tfm))
		return PTR_ERR(tfm);
	desc = kmalloc(sizeof(*desc) + crypto_shash_descsize(tfm), GFP_NOFS);
	if (!desc) { err = -ENOMEM; goto free_tfm; }
	desc->tfm = tfm;
	err = crypto_shash_setkey(tfm, password, password_len);
	if (err) goto free_desc;
	memcpy(kdf_salt, domain, sizeof(domain));
	memcpy(kdf_salt + sizeof(domain), salt, 16);
	for (block = 0; block < 2; block++) {
		memset(kdf_salt + sizeof(domain) + 16, 0, 4);
		kdf_salt[sizeof(kdf_salt)-1] = block + 1;
		err = crypto_shash_digest(desc, kdf_salt, sizeof(kdf_salt), u);
		if (err) goto free_desc;
		memcpy(material + block*32, u, 32);
		for (round = 1; round < 200000; round++) {
			err = crypto_shash_digest(desc, u, 32, next);
			if (err) goto free_desc;
			memcpy(u, next, 32);
			for (j = 0; j < 32; j++) material[block*32+j] ^= u[j];
		}
	}
	ed25519_create_keypair(public_key, private_key, material);
	ed25519_sign(signature, message, message_len, public_key, private_key);
free_desc:
	memzero_explicit(material, sizeof(material));
	memzero_explicit(private_key, sizeof(private_key));
	memzero_explicit(u, sizeof(u));
	memzero_explicit(next, sizeof(next));
	memzero_explicit(public_key, sizeof(public_key));
	kfree_sensitive(desc);
free_tfm:
	crypto_free_shash(tfm);
	return err;
}

static int sq_connect_direct(struct stqr_socket **out, const char *host, unsigned port,
			     unsigned ms)
{
	struct sockaddr_storage address = {0};
	struct sockaddr_in *v4 = (struct sockaddr_in *)&address;
	struct sockaddr_in6 *v6 = (struct sockaddr_in6 *)&address;
	struct stqr_socket *s;
	int family, len, err;
	*out = NULL;
	if (in4_pton(host, -1, (u8 *)&v4->sin_addr, -1, NULL)) {
		family = AF_INET;
		len = sizeof(*v4);
		v4->sin_family = family;
		v4->sin_port = htons(port);
	} else {
		/* A failed IPv4 parse may have touched the overlapping storage. */
		memset(&address, 0, sizeof(address));
		if (!in6_pton(host, -1, (u8 *)&v6->sin6_addr, -1, NULL))
			return -EINVAL; /* Resolve hostnames in the mount helper. */
		family = AF_INET6;
		len = sizeof(*v6);
		v6->sin6_family = family;
		v6->sin6_port = htons(port);
	}
	s = kzalloc(sizeof(*s), GFP_NOFS);
	if (!s)
		return -ENOMEM;
	timer_setup(&s->receive_deadline,sq_receive_timer,0);
	err = sock_create_kern(&init_net, family, SOCK_STREAM, IPPROTO_TCP, &s->sock);
	if (err) {
		kfree(s);
		return err;
	}
	s->sock->sk->sk_rcvtimeo = msecs_to_jiffies(ms);
	s->sock->sk->sk_sndtimeo = msecs_to_jiffies(ms);
	sk_set_memalloc(s->sock->sk);
	/* Push ACKs and the next small request independently of delayed ACKs. */
	tcp_sock_set_nodelay(s->sock->sk);
#if LINUX_VERSION_CODE < KERNEL_VERSION(6, 9, 0)
	err = kernel_connect(s->sock, (struct sockaddr *)&address, len, 0);
#else
	err = kernel_connect(s->sock, (struct sockaddr_unsized *)&address, len, 0);
#endif
	if (err) {
		sock_release(s->sock);
		kfree(s);
		return err;
	}
	*out = s;
	return 0;
}
/* A mount is a storage connection, independent of the task doing I/O.
 * sock_create_kern(init_net) alone does not provide that isolation: sockets
 * still inherit the allocating task's cgroup. In particular, systemd services
 * with IPAddressDeny=any would poison shared RPC slots on a redirect/reconnect,
 * blocking unrelated tasks too. Allocate AND connect in a kernel worker, with
 * neither the caller's cgroup nor its network namespace or security context.
 * Service sandboxing remains effective for the service's own sockets.
 */
struct sq_connect_work {
	struct work_struct work;
	struct completion done;
	struct stqr_socket **out;
	const char *host;
	unsigned port, ms;
	int result;
};
static void sq_connect_worker(struct work_struct *work)
{
	struct sq_connect_work *job = container_of(work, struct sq_connect_work, work);
	unsigned nofs = memalloc_nofs_save();

	/* Do not re-enter filesystem reclaim while the caller holds RPC locks. */
	job->result = sq_connect_direct(job->out, job->host, job->port, job->ms);
	memalloc_nofs_restore(nofs);
	complete(&job->done);
}
int sq_connect(struct stqr_socket **out, const char *host, unsigned port, unsigned ms)
{
	struct sq_connect_work job = {.out = out, .host = host, .port = port, .ms = ms};

	INIT_WORK(&job.work, sq_connect_worker);
	init_completion(&job.done);
	queue_work(sq_transport_wq, &job.work);
	/* The worker owns pointers into this frame. Even on a fatal signal we must
	 * wait for its bounded connect to finish before returning/unloading code.
	 * flush_work also waits past complete(), until the callback has returned.
	 */
	wait_for_completion(&job.done);
	flush_work(&job.work);
	return job.result;
}
static int sq_send_direct(struct stqr_socket *s, const void *p, size_t n)
{
	struct msghdr msg = {.msg_flags = MSG_NOSIGNAL};
	struct kvec vec;
	while (n) {
		int k;
		vec.iov_base = (void *)p;
		vec.iov_len = n;
		k = kernel_sendmsg(s->sock, &msg, &vec, 1, n);
		if (k <= 0)
			return k ? k : -EPIPE;
		p = (const char *)p + k;
		n -= k;
	}
	return 0;
}
static int sq_recv_direct(struct stqr_socket *s, void *p, size_t n)
{
	struct msghdr msg = {0};
	struct kvec vec;
	while (n) {
		int k;
		vec.iov_base = p;
		vec.iov_len = n;
		k = kernel_recvmsg(s->sock, &msg, &vec, 1, n, 0);
		if (k <= 0)
			return k ? k : -ECONNRESET;
		p = (char *)p + k;
		n -= k;
	}
	return 0;
}
/* A shared filesystem RPC is not a process socket. SIGCHLD, timers and
 * service signals must not interrupt a partially transferred frame and poison
 * another task's session. Finish each transfer in a NOFS worker, then return to
 * the caller. Socket timeouts still bound stalled transfers. A fatal signal
 * before dispatch can cancel the operation; an already dispatched job owns
 * pointers into the caller's frame until it has fully returned.
 */
struct sq_transfer_work {
	struct work_struct work;
	struct completion done;
	struct stqr_socket *socket;
	void *data;
	size_t length;
	bool send, nonblocking;
	int result;
};
static void sq_transfer_worker(struct work_struct *work)
{
	struct sq_transfer_work *job = container_of(work, struct sq_transfer_work, work);
	unsigned nofs = memalloc_nofs_save();
	if(job->nonblocking) {
        struct msghdr msg={.msg_flags=MSG_DONTWAIT};
        struct kvec vec={.iov_base=job->data,.iov_len=job->length};
        int n=kernel_recvmsg(job->socket->sock,&msg,&vec,1,job->length,MSG_DONTWAIT);
        job->result=n?n:-ECONNRESET;
    }else job->result = job->send ? sq_send_direct(job->socket, job->data, job->length)
                               : sq_recv_direct(job->socket, job->data, job->length);
	memalloc_nofs_restore(nofs);
	complete(&job->done);
}
static int sq_transfer(struct stqr_socket *s, void *p, size_t n, bool send, bool nonblocking)
{
	struct sq_transfer_work job = {.socket = s, .data = p, .length = n, .send = send, .nonblocking=nonblocking};
	if (fatal_signal_pending(current))
		return send ? SQ_SEND_NOT_SUBMITTED : -EINTR;
	INIT_WORK(&job.work, sq_transfer_worker);
	init_completion(&job.done);
	queue_work(sq_transport_wq, &job.work);
	wait_for_completion(&job.done);
	flush_work(&job.work);
	return job.result;
}
int sq_send(struct stqr_socket *s, const void *p, size_t n)
{
	return sq_transfer(s, (void *)p, n, true, false);
}
int sq_recv(struct stqr_socket *s, void *p, size_t n)
{
	return sq_transfer(s, p, n, false, false);
}
int sq_recv_some(struct stqr_socket *s,void *p,size_t n)
{
    if(!n || n>INT_MAX)return -EINVAL;
    return sq_transfer(s,p,n,false,true);
}
void sq_disconnect(struct stqr_socket *s)
{
	if (s) {
		timer_delete_sync(&s->receive_deadline);
		sq_set_readable(s, NULL, NULL);
		kernel_sock_shutdown(s->sock, SHUT_RDWR);
		sock_release(s->sock);
		kfree(s);
	}
}

/* Wait without consuming a partial frame. The core applies the socket timeout
 * once readable data starts a frame. No userspace poll helper is involved. */
int sq_wait(struct stqr_socket *s, unsigned ms)
{
	long left = msecs_to_jiffies(ms);
	DEFINE_WAIT_FUNC(wait, woken_wake_function);
	int ready;
	add_wait_queue(sk_sleep(s->sock->sk), &wait);
	for (;;) {
		ready = !skb_queue_empty_lockless(&s->sock->sk->sk_receive_queue) ||
			READ_ONCE(s->sock->sk->sk_err) ||
			(READ_ONCE(s->sock->sk->sk_shutdown) & RCV_SHUTDOWN);
		if (ready || !left || signal_pending(current))
			break;
		left = wait_woken(&wait, TASK_INTERRUPTIBLE, left);
	}
	remove_wait_queue(sk_sleep(s->sock->sk), &wait);
	return ready ? 1 : signal_pending(current) ? -EINTR : 0;
}

stqr_u64 sq_now_ms(void) { return ktime_get_boottime_ns()/1000000; }
int sq_pause(unsigned ms)
{
	/* Nonfatal process signals must not abort the shared transport's bounded
	 * retry delay. Fatal signals are observed between transfer attempts. */
	if (fatal_signal_pending(current))
		return -EINTR;
	msleep(ms);
	return fatal_signal_pending(current) ? -EINTR : 0;
}
