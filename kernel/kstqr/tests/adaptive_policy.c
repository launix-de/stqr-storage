/* SPDX-License-Identifier: GPL-3.0-only */
#include <assert.h>
#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>
typedef uint64_t u64;
#define PAGE_SIZE 4096U
#define min_t(t,a,b) ((t)(a) < (t)(b) ? (t)(a) : (t)(b))
#define max_t(t,a,b) ((t)(a) > (t)(b) ? (t)(a) : (t)(b))
#include "../adaptive.h"

int main(void)
{
	const size_t mib = 1U << 20;
	const unsigned long total = (1U << 30) / PAGE_SIZE;
	size_t budget = 8 * mib;

	/* Spare capacity, low activity and intermediate pressure never grow. */
	assert(ks_cache_target(budget, mib, 100, total, total) == budget);
	assert(ks_cache_target(budget, budget, 7, total, total) == budget);
	assert(ks_cache_target(budget, budget, 100, total / 5, total) == budget);
	for (int i = 0; i < 10; i++)
		budget = ks_cache_target(budget, budget, 8, total, total);
	assert(budget == 32 * mib);
	assert(ks_cache_target(64 * mib, 64 * mib, 100, total * 8, total * 8) == 64 * mib);
	for (int i = 0; i < 10; i++)
		budget = ks_cache_target(budget, budget, 100, total / 10, total);
	assert(budget == mib);

	unsigned pages = ks_fault_pages(123, 0, 0, false);
	assert(pages == 8);
	for (int i = 0; i < 10; i++)
		pages = ks_fault_pages(123 + pages, 123, pages, false);
	assert(pages == 256);
	assert(ks_fault_pages(123 + pages, 123, pages, true) == 16);
	assert(ks_fault_pages(900, 123, pages, false) == 1);
	assert(ks_fault_pages(1, 123, pages, false) == 1);
	/* A cold mapping may only need the ELF header. A sequential reader
	 * still gets the full window when it reaches the next page range. */
	unsigned first = ks_fault_pages(0, 0, 0, false);
	assert(first == 8);
	assert(ks_fault_pages(0, 0, 0, true) == first);
	assert(ks_fault_pages(first, 0, first, false) == 256);
	assert(ks_fault_pages(first, 0, first, true) == 16);
	return 0;
}
