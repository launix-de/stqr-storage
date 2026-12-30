// SPDX-License-Identifier: GPL-3.0-only
/* Included by port.c. The same worker and receive state serve TCP and UDP. */
#include <linux/moduleparam.h>
#include <linux/udp.h>
#include <net/dst.h>
#include "../../client/c/src/udp.h"

static bool udp_get;
module_param(udp_get, bool, 0444);
MODULE_PARM_DESC(udp_get, "Negotiate direct UDP GET replies for native IPv4 sockets");
int sq_udp_enabled(void) { return udp_get; }

static int udp_mac(struct sq_udp *u, const void *a, size_t n,
		   const void *b, size_t len, stqr_u8 *digest)
{
	int err = crypto_shash_init(u->mac);

	if (!err && len)
		err = crypto_shash_update(u->mac, (const u8 *)"\1", 1);
	if (!err)
		err = crypto_shash_update(u->mac, a, n);
	if (!err && len)
		err = crypto_shash_update(u->mac, b, len);
	return err ? err : crypto_shash_final(u->mac, digest);
}

static int udp_write(struct sq_udp *u, void *p, size_t n)
{
	struct msghdr msg = { .msg_flags = MSG_DONTWAIT | MSG_NOSIGNAL };
	struct kvec v = {p, n};

	return kernel_sendmsg(u->sock, &msg, &v, 1, n) == n ? 0 : -EIO;
}

static int udp_read(struct sq_udp *u, void *h, size_t n,
		    void *p, size_t len, int peek)
{
	struct msghdr msg = {};
	struct kvec v[] = {{h, n}, {p, len}};

	return kernel_recvmsg(u->sock, &msg, v, len ? 2 : 1, n+len,
			      MSG_DONTWAIT | MSG_TRUNC | (peek ? MSG_PEEK : 0));
}

static void udp_ready(struct sock *sk)
{
	struct sq_udp *u;
	void (*previous)(struct sock *) = NULL;

	read_lock_bh(&sk->sk_callback_lock);
	u = sk->sk_user_data;
	if (u) {
		previous = u->previous;
		wake_up_interruptible_all(u->wait);
		if (u->ready)
			u->ready(u->arg);
	}
	read_unlock_bh(&sk->sk_callback_lock);
	if (previous)
		previous(sk);
}

static void udp_close(struct sq_udp *u)
{
	if (!u)
		return;
	if (u->sock) {
		struct sock *sk = u->sock->sk;

		write_lock_bh(&sk->sk_callback_lock);
		if (u->previous) {
			sk->sk_data_ready = u->previous;
			sk->sk_user_data = NULL;
		}
		write_unlock_bh(&sk->sk_callback_lock);
		sock_release(u->sock);
	}
	if (u->mac) {
		crypto_free_shash(u->mac->tfm);
		kfree_sensitive(u->mac);
	}
	udp_free(u);
}

int sq_udp_start(struct stqr_socket *s, unsigned port, const stqr_u8 key[32])
{
	struct sockaddr_storage peer;
	struct sockaddr_in *address = (struct sockaddr_in *)&peer;
	struct crypto_shash *mac;
	struct sq_udp *u;
	struct sock *sk;
	struct dst_entry *dst;
	unsigned mtu = 0;
	int bytes = 4 << 20;
	int err;

	if (s->udp || kernel_getpeername(s->sock, (struct sockaddr *)&peer) < 0 ||
	    address->sin_family != AF_INET)
		return -EINVAL;
	address->sin_port = htons(port);
	u = sq_alloc(sizeof(*u));
	if (!u)
		return -ENOMEM;
	mac = crypto_alloc_shash("hmac(sha256)", 0, 0);
	if (IS_ERR(mac)) {
		err = PTR_ERR(mac);
		goto fail;
	}
	u->mac = kmalloc(sizeof(*u->mac)+crypto_shash_descsize(mac), GFP_NOFS);
	if (!u->mac) {
		crypto_free_shash(mac);
		err = -ENOMEM;
		goto fail;
	}
	u->mac->tfm = mac;
	err = crypto_shash_setkey(mac, key, 32);
	if (err)
		goto fail;
	err = sock_create_kern(sock_net(s->sock->sk), AF_INET, SOCK_DGRAM, IPPROTO_UDP, &u->sock);
	if (err)
		goto fail;
	sk = u->sock->sk;
	sk_set_memalloc(sk);
	sock_setsockopt(u->sock, SOL_SOCKET, SO_RCVBUF, KERNEL_SOCKPTR(&bytes), sizeof(bytes));
#if LINUX_VERSION_CODE < KERNEL_VERSION(6, 9, 0)
	err = kernel_connect(u->sock, (struct sockaddr *)address, sizeof(*address), 0);
#else
	err = kernel_connect(u->sock, (struct sockaddr_unsized *)address, sizeof(*address), 0);
#endif
	if (err)
		goto fail;
	write_lock_bh(&sk->sk_callback_lock);
	u->wait = sk_sleep(s->sock->sk);
	u->previous = sk->sk_data_ready;
	sk->sk_user_data = u;
	sk->sk_data_ready = udp_ready;
	write_unlock_bh(&sk->sk_callback_lock);
	dst = sk_dst_get(sk);
	if (dst) {
		mtu = dst_mtu(dst);
		dst_release(dst);
	}
	err = udp_hello(u, mtu);
	if (err)
		goto fail;
	s->udp = u;
	return 0;
fail:
	udp_close(u);
	return err;
}
