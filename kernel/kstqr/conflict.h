/* SPDX-License-Identifier: GPL-3.0-only */
#ifndef KSTQR_CONFLICT_H
#define KSTQR_CONFLICT_H
#ifdef __KERNEL__
#include <linux/delay.h>
#include <linux/sched/signal.h>
#endif

/* Only after a definite conflict, never for a write of unknown outcome.
 * Call after dropping the old snapshot. Bound the delay, not the number
 * of generations a concurrent writer may publish. */
static inline int ks_conflict_wait(struct ks_fs *f, unsigned *delay)
{
	if (READ_ONCE(f->stopping))
		return -ESHUTDOWN;
	if (fatal_signal_pending(current))
		return -EINTR;
	if (*delay)
		usleep_range(*delay, *delay * 2);
	else
		cond_resched();
	if (*delay < 16384)
		*delay = *delay ? *delay * 2 : 256;
	if (READ_ONCE(f->stopping))
		return -ESHUTDOWN;
	return fatal_signal_pending(current) ? -EINTR : 0;
}
#endif
