// SPDX-License-Identifier: GPL-3.0-only
/* Generic object operations, multiplexed on the mount's existing receiver.
 * Mutation identity is generated once and survives reconnect/retry. No sync is
 * implied by submission, completion, close, or a bucket switch. */
int ks_log_rpc(struct ks_fs *f, unsigned op, stqr_object_id id, u64 offset, void *data,
	       size_t length, stqr_options *options, void *out, stqr_info *info)
{
	struct ks_rpc *rpc = ks_rpc_lock(f, id);
	stqr_options mutation = options ? *options : (stqr_options){0};
	int err;
	if (op == 3 || op == 4 || op == 5 || op == 6) {
		mutation.accepted = 1;
		err = sq_random(mutation.request_id.bytes, 16);
		if (err) {
			mutex_unlock(&rpc->lock);
			return err;
		}
	}
	for (;;) {
		struct ks_async_result result = {.client = rpc->client};
		u64 epoch = rpc->reconnect_epoch;
		init_completion(&result.done);
		switch (op) {
		case 0:
			err =
			    stqr_bucket_access_async(rpc->client, out, ks_async_completed, &result);
			break;
		case 1:
			err = stqr_stat_async(rpc->client, id, ks_async_completed, &result);
			break;
		case 2:
			err = stqr_get_range_async(rpc->client, id, offset, length,
						   ks_async_completed, &result);
			break;
		case 3:
			err = stqr_put_range_result_async(rpc->client, id, offset, data, length,
							  &mutation, ks_async_completed, &result);
			break;
		case 4:
			err = stqr_append_async(rpc->client, id, data, length, &mutation, out,
						ks_async_completed, &result);
			break;
		case 5:
			err = stqr_trunc_async(rpc->client, id, offset, &mutation,
					       ks_async_completed, &result);
			break;
		case 6:
			err = stqr_delete_async(rpc->client, id, &mutation, ks_async_completed,
						&result);
			break;
		case 7:
			err = stqr_scan_objects_async(rpc->client, offset ? &id : NULL, length, out,
						      ks_async_completed, &result);
			break;
		default:
			err = -EINVAL;
		}
		mutex_unlock(&rpc->lock);
		if (!err) {
			wait_for_completion(&result.done);
			err = result.error;
		}
		if (!err && info)
			*info = result.info;
		if (!err && op == 2) {
			*(void **)out = result.data;
			result.data = NULL;
			err = result.length;
		}
		sq_free(result.data);
		mutex_lock(&rpc->lock);
		if (result.owner.owner)
			rpc->client->failed_owner = result.owner;
		if (!(err == -EAGAIN ? (result.status == 0 || result.status == 503)
				     : ks_transport_retryable(NULL, err)))
			break;
		err = ks_rpc_retry(f, rpc, epoch, err == -ENOBUFS ? -ENOBUFS : result.status);
		if (err)
			break;
	}
	mutex_unlock(&rpc->lock);
	return err;
}
