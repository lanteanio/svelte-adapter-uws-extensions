import { scanEach, escapeScanLiteral } from '../shared/redis-scan.js';
import { topicInTenant } from '../shared/tenant-topic.js';
import { isTenantId } from '../shared/forget-identity.js';
import { incompleteReplayErasure } from '../shared/replay-helpers.js';
import { eraseReplayMembers } from './_replay-sequence.js';

export const REPLAY_PAGE = 256;

// SCAN takes a physical glob and returns physical keys. Subsequent commands
// take logical keys, which ioredis prefixes itself.
export async function eachReplayTopic(client, prefix, visit) {
	const physical = (client.redis.options?.keyPrefix ?? '') + client.key(prefix);
	await scanEach(client.redis, escapeScanLiteral(physical) + '*}', async keys => {
		for (const key of keys) {
			if (key.startsWith(physical) && key.endsWith('}')) await visit(key.slice(physical.length, -1));
		}
	});
}

async function* erasurePages(redis, key, stream) {
	if (stream) {
		let from = '-';
		let remaining = await redis.xlen(key);
		while (remaining > 0) {
			const entries = await redis.xrange(key, from, '+', 'COUNT', Math.min(remaining, REPLAY_PAGE));
			if (!entries.length) return;
			from = '(' + entries.at(-1)[0];
			remaining -= entries.length;
			yield entries;
		}
	} else {
		// Deleting matches in a higher rank page does not move earlier ranks.
		// The initial cardinality also bounds a continuously appended topic.
		let end = await redis.zcard(key);
		while (end > 0) {
			const start = Math.max(0, end - REPLAY_PAGE);
			const members = await redis.zrange(key, start, end - 1);
			end = start;
			if (members.length) yield members;
		}
	}
}

export async function eraseReplayUser(client, tenantId, userId, forgetUserId, inputDropped, vacantKey, stream, decode) {
	if (!isTenantId(tenantId)) {
		throw new TypeError('redis replay: purgeUser tenant id must be null or 1-64 characters of [a-zA-Z0-9_.:-]');
	}
	if (!forgetUserId || typeof userId !== 'string' || userId.length === 0) return 0;
	let removed = 0, incomplete = false;
	const failure = reason => { incomplete = true; inputDropped(reason, 'erase'); };
	const prefix = stream ? 'replay:streambuf:{' : 'replay:buf:{';
	try {
		await eachReplayTopic(client, prefix, async topic => {
			if (!topicInTenant(tenantId, topic)) return;
			const key = client.key(prefix + topic + '}');
			try {
				for await (const page of erasurePages(client.redis, key, stream)) {
					const matches = [];
					for (const entry of page) {
						const decoded = decode(entry, topic);
						if (decoded === null) { failure('corrupt_entry'); continue; }
						let owner;
						try { owner = forgetUserId({ topic: decoded.topic, event: decoded.event, data: decoded.data }); }
						catch { failure('extractor_failed'); continue; }
						if (owner === userId) matches.push(stream ? entry[0] : entry);
					}
					if (matches.length) {
						try { removed += await eraseReplayMembers(client.redis, key, vacantKey(topic), stream ? 'stream' : 'zset', matches); }
						catch { failure('delete_failed'); return; }
					}
				}
			} catch { failure('read_failed'); }
		});
	} catch { failure('scan_failed'); }
	if (incomplete) throw incompleteReplayErasure(removed);
	return removed;
}
