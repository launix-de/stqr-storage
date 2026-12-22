/* SPDX-License-Identifier: GPL-3.0-only */
#ifndef KSTQR_WRITEBACK_RETRY_H
#define KSTQR_WRITEBACK_RETRY_H

/* Per-inode, protected by writeback_lock. Use monotonic milliseconds so
 * the policy can also be exercised without loading a kernel module. */
struct ks_writeback_retry {
	unsigned long long until;
	unsigned int delay;
	int error;
};

static inline int ks_writeback_blocked(const struct ks_writeback_retry *state,
				       unsigned long long now)
{
	return now < state->until ? state->error : 0;
}

static inline void ks_writeback_result(struct ks_writeback_retry *state,
				       unsigned long long now, int error)
{
	if (!error) {
		*state = (struct ks_writeback_retry){0};
		return;
	}
	/* Space, access and structural failures need outside intervention.
	 * Retry occasionally so an administrative repair can take effect. */
	unsigned int initial;
	switch (error) {
	case -EAGAIN:
	case -ENOMEM:
	case -ENOBUFS:
	case -ETIMEDOUT:
	case -ENOTCONN:
	case -ECONNRESET:
	case -EINTR:
		initial = 100;
		break;
	default:
		initial = 5000;
	}
	unsigned int delay = state->delay * 2;
	if (delay < initial)
		delay = initial;
	state->delay = delay > 30000 ? 30000 : delay;
	state->until = now + state->delay;
	state->error = error;
}
#endif
