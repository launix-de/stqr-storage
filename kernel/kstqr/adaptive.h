/* SPDX-License-Identifier: GPL-3.0-only */
#ifndef KSTQR_ADAPTIVE_H
#define KSTQR_ADAPTIVE_H

/* Inputs use pages for host memory, bytes for the per-bucket cache. Leave
 * a dead band between growth and reclaim to avoid repeatedly re-subscribing. */
static inline size_t ks_cache_target(size_t budget, size_t used, u64 misses,
				     unsigned long available, unsigned long total)
{
	size_t limit = min_t(unsigned long, total / 32, (64U << 20) / PAGE_SIZE) * PAGE_SIZE;

	if (available < total / 8)
		return max_t(size_t, 1U << 20, budget / 2);
	if (available >= total / 4 && used >= budget - budget / 8 && misses >= 8)
		return min_t(size_t, budget * 2, max_t(size_t, limit, 8U << 20));
	return budget;
}

/* Linux already tracks consumption for buffered reads. Keep read-around
 * for faults within or just beyond the last window. A distant fault fetches
 * one page until we observe adjacent accesses again. */
static inline unsigned ks_fault_pages(unsigned long index, unsigned long start,
				       unsigned size, bool pressure)
{
	unsigned cap = (pressure ? 64U << 10 : 1U << 20) / PAGE_SIZE;
	unsigned initial = max_t(unsigned, 1, (32U << 10) / PAGE_SIZE);

	/* A first fault at offset zero is common for header-only probes.
	 * Wait for evidence of sequential access before growing the window. */
	if (!size)
		return initial;
	if (index >= start && index - start <= size)
		return cap;
	return 1;
}
#endif
