/**
 * Redis key + channel builders for the Redis-backed presence tracker.
 *
 * The `{topic}` brace in the hash keys is a Redis Cluster hash tag: it
 * colocates a topic's per-topic hash and every per-user hash for that topic
 * onto a single slot, so the JOIN/LEAVE Lua evals stay on one node.
 * The `:userKey` suffix sits OUTSIDE the brace on purpose - it must not widen
 * the tag. `eventChannel` is deliberately NOT tagged: cross-instance pub/sub
 * fans out across the cluster rather than colocating with a topic's slot. Keep
 * these formats byte-identical and in lockstep with the KEYS arity documented
 * in lua.js.
 *
 * @module svelte-adapter-uws-extensions/redis/presence/keys
 */

import { needsClusterTag, clusterTag } from '../../shared/cluster.js';

/**
 * Build the per-tracker key + channel helpers bound to a Redis client.
 *
 * @param {import('../index.js').RedisClient} client
 * @returns {{
 *   topicHashKey: (topic: string) => string,
 *   pendingHashKey: (topic: string) => string,
 *   leaseHashKey: (topic: string, userKey: string) => string,
 *   userHashKey: (topic: string, userKey: string) => string,
 *   eventChannel: (topic: string) => string
 * }}
 */
export function makeKeys(client) {
	const tagRequired = needsClusterTag(client);
	// Per-topic hash: one field per unique user on the topic. Backs list() / count().
	function topicHashKey(topic) {
		return client.key('presence:topic:{' + clusterTag(topic, tagRequired) + '}');
	}

	// Per-user hash for a topic: one field per instance currently presenting this
	// user. Its live fields decide when the final membership leaves.
	function userHashKey(topic, userKey) {
		return client.key('presence:user:{' + clusterTag(topic, tagRequired) + '}:' + userKey);
	}

	// Private identity generations never enlarge the public UPDATE payload.
	function pendingHashKey(topic) {
		return client.key('presence:pending:{' + clusterTag(topic, tagRequired) + '}');
	}

	// Lease witness hash for held grace generations. Shares the {topic} slot.
	function leaseHashKey(topic, userKey) {
		return client.key('presence:grace:{' + clusterTag(topic, tagRequired) + '}:' + userKey);
	}

	function eventChannel(topic) {
		return client.key('presence:events:' + topic);
	}

	return { topicHashKey, userHashKey, pendingHashKey, leaseHashKey, eventChannel };
}
