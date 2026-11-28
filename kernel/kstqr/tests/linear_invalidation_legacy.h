/* SPDX-License-Identifier: GPL-3.0-only */
/* Exact pre-change sweep for the complexity negative control. */
		for (;;) {
			struct inode *batch[32];
			struct ks_inode *ki;
			unsigned n = 0;
			spin_lock(&f->inode_lock);
			list_for_each_entry(ki, &f->inodes, mount_list)
			{
				bool match = all;
				if (inode_state_read_once(&ki->inode) & I_NEW)
					continue;
				if (ki->invalidated_generation == generation)
					continue;
				ki->invalidated_generation = generation;
				for (unsigned k = 0; !match && k < count; k++)
					match = !memcmp(ki->id.bytes, ids[k].bytes, 32);
				if (match) {
					struct inode *i = igrab(&ki->inode);
					if (i)
						batch[n++] = i;
					if (n == ARRAY_SIZE(batch))
						break;
				}
			}
			spin_unlock(&f->inode_lock);
			if (!n)
				break;
			for (unsigned k = 0; k < n; k++) {
				ks_invalidate_one(batch[k]);
				iput(batch[k]);
			}
			cond_resched();
		}
