/* SPDX-License-Identifier: GPL-3.0-only */
#include <assert.h>
#include <errno.h>
#include "../writeback_retry.h"

int main(void)
{
	struct ks_writeback_retry state = {0};
	int attempts = 0;
	for (unsigned long long now = 0; now < 60000; now++) {
		if (ks_writeback_blocked(&state, now))
			continue;
		attempts++;
		ks_writeback_result(&state, now, -EUCLEAN);
	}
	assert(attempts == 4 && state.delay == 30000);
	assert(ks_writeback_blocked(&state, 60000) == -EUCLEAN);
	assert(!ks_writeback_blocked(&state, state.until));
	ks_writeback_result(&state, state.until, 0);
	assert(!state.error && !state.delay);
	ks_writeback_result(&state, 0, -ENOMEM);
	assert(ks_writeback_blocked(&state, 99) == -ENOMEM);
	assert(!ks_writeback_blocked(&state, 100));
	ks_writeback_result(&state, 100, -EAGAIN);
	assert(state.until == 300);
	ks_writeback_result(&state, 300, -ENOSPC);
	assert(state.until == 5300);
}
