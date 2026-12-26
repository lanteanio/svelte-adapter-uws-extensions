import { execMultiSlot, firstCommandError } from '../shared/cluster.js';
import { scanEach, escapeScanLiteral } from '../shared/redis-scan.js';
import { SHARED_TOPIC_NS, topicInTenant } from '../shared/tenant-topic.js';
import { isTenantId } from '../shared/forget-identity.js';
import { OWNER_TOPIC_SUFFIX, isRoomOwnerEvent, roomOwnerKey } from '../shared/room-owner-event.js';
import { incompleteReplayErasure, ownsEvent, unscopedReplayErasure } from '../shared/replay-helpers.js';
import { eraseReplayMembers } from './_replay-sequence.js';

export const REPLAY_PAGE = 256;

// SCAN takes a physical glob and returns physical keys. Subsequent commands
// take logical keys, which ioredis prefixes itself.
export async function eachReplayTopic(client, prefix, visit, suffix = '') {
	const physical = (client.redis.options?.keyPrefix ?? '') + client.key(prefix);
	await scanEach(client.redis, escapeScanLiteral(physical) + '*' + suffix + '}', async keys => {
		for (const key of keys) {
			if (key.startsWith(physical) && key.endsWith('}')) await visit(key.slice(physical.length, -1));
		}
	});
}

// 0.5 named its keys without the hash tag. A name with one belongs to this
// version, whatever the topic was called then.
const isTagged = name => name.startsWith('{') && name.endsWith('}');

/** Visit the buffers of this version and those that 0.5 left, in one scan. */
async function eachReplayBuffer(client, prefix, visit, suffix) {
	const physical = (client.redis.options?.keyPrefix ?? '') + client.key(prefix);
	await scanEach(client.redis, escapeScanLiteral(physical) + '*' + (suffix && suffix + '*'), async keys => {
		for (const key of keys) {
			if (!key.startsWith(physical)) continue;
			const name = key.slice(physical.length), old = !isTagged(name);
			const topic = old ? name : name.slice(1, -1);
			if (topic.endsWith(suffix)) await visit(topic, client.key(prefix + name), old);
		}
	});
}

/** Remove what 0.5 stored for a topic: its buffer and its counter. */
export async function clearOldTopic(client, prefix, topic) {
	if (isTagged(topic)) return;
	const replies = await execMultiSlot(client.redis, [
		['unlink', client.key(prefix + topic)],
		['unlink', client.key('replay:seq:' + topic)]
	]);
	const error = firstCommandError(replies);
	if (error) throw error;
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

export async function eraseReplayUser(client, tenantId, userId, forgetUserId, forgetTenantId, inputDropped, vacantKey, stream, decode) {
	if (!isTenantId(tenantId)) {
		throw new TypeError('redis replay: purgeUser tenant id must be null or 1-64 characters of [a-zA-Z0-9_.:-]');
	}
	if (typeof userId !== 'string' || userId.length === 0) return 0;
	let removed = 0, incomplete = false, unscoped = false;
	const failure = reason => { incomplete = true; inputDropped(reason, 'erase'); };
	const prefix = stream ? 'replay:streambuf:' : 'replay:buf:';
	try {
		await eachReplayBuffer(client, prefix, async (topic, key, old) => {
			const shared = topic.startsWith(SHARED_TOPIC_NS);
			if (!shared && !topicInTenant(tenantId, topic)) return;
			const roomOwner = roomOwnerKey(shared, tenantId, userId);
			try {
				for await (const page of erasurePages(client.redis, key, stream)) {
					const matches = [];
					for (const entry of page) {
						const decoded = decode(entry, topic);
						if (decoded === null) { failure('corrupt_entry'); continue; }
						const message = { topic: decoded.topic, event: decoded.event, data: decoded.data };
						if (isRoomOwnerEvent(topic, decoded.event, decoded.data)) {
							if (decoded.data.key === roomOwner) matches.push(stream ? entry[0] : entry);
							continue;
						}
						if (!forgetUserId) continue;
						let owns;
						try { owns = ownsEvent(message, tenantId, userId, forgetUserId, forgetTenantId); }
						catch { failure('extractor_failed'); continue; }
						if (owns) matches.push(stream ? entry[0] : entry);
						else if (owns === null) {
							unscoped = true;
							inputDropped('tenant_unknown', 'erase');
						}
					}
					if (matches.length) {
						try {
							removed += old ? await client.redis[stream ? 'xdel' : 'zrem'](key, ...matches)
								: await eraseReplayMembers(client.redis, key, vacantKey(topic), stream ? 'stream' : 'zset', matches);
						}
						catch { failure('delete_failed'); return; }
					}
				}
			} catch (err) {
				// A key of the application can look like one of 0.5.
				if (!old || !err?.message?.startsWith('WRONGTYPE')) failure('read_failed');
			}
		}, forgetUserId ? '' : OWNER_TOPIC_SUFFIX);
	} catch { failure('scan_failed'); }
	if (incomplete) throw incompleteReplayErasure(removed);
	if (unscoped) throw unscopedReplayErasure('redis replay', removed);
	return removed;
}
