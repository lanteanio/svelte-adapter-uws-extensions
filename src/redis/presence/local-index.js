/**
 * Local reverse index for the Redis-backed presence tracker.
 *
 * Maps each topic and user key to the set of ws connections tracking that
 * (topic, key) on this instance, so the leave path can find another live
 * connection for the same user without scanning every ws. Purely local
 * bookkeeping - no Redis, no slot concerns. findOtherWsData reads the shared
 * wsTopics map to recover the surviving connection's data.
 *
 * @module svelte-adapter-uws-extensions/redis/presence/local-index
 */

/**
 * Create the per-instance (topic, key) -> ws reverse index.
 *
 * @param {Map<any, Map<string, { key: string, data: Record<string, any>, committed?: boolean }>>} wsTopics
 *   The shared per-connection topic map, read by findOtherWsData to recover a
 *   surviving connection's data. Passed by reference; mutated elsewhere.
 * @returns {{
 *   indexAdd: (topic: string, userKey: string, ws: any) => void,
 *   indexRemove: (topic: string, userKey: string, ws: any) => void,
 *   takeSockets: (topic: string, userKey: string) => Set<any> | undefined,
 *   findOtherWsData: (topic: string, userKey: string, exceptWs: any) => (Record<string, any> | null),
 *   topicKeyCount: (topic: string) => number,
 *   clear: () => void
 * }}
 */
export function createLocalIndex(wsTopics) {
	/** @type {Map<string, Map<string, Set<any>>>} */
	const members = new Map();

	function indexAdd(topic, userKey, ws) {
		let topicMembers = members.get(topic);
		if (!topicMembers) members.set(topic, topicMembers = new Map());
		let sockets = topicMembers.get(userKey);
		if (!sockets) topicMembers.set(userKey, sockets = new Set());
		sockets.add(ws);
	}

	function indexRemove(topic, userKey, ws) {
		const topicMembers = members.get(topic);
		const sockets = topicMembers?.get(userKey);
		if (!sockets) return;
		sockets.delete(ws);
		if (sockets.size === 0) topicMembers.delete(userKey);
		if (topicMembers.size === 0) members.delete(topic);
	}

	// Erasure retires every tab at once. Detach the set before touching the
	// sockets so a later join for the same key gets an independent set.
	function takeSockets(topic, userKey) {
		const topicMembers = members.get(topic);
		const sockets = topicMembers?.get(userKey);
		if (!sockets) return;
		topicMembers.delete(userKey);
		if (topicMembers.size === 0) members.delete(topic);
		return sockets;
	}

	function findOtherWsData(topic, userKey, exceptWs) {
		const set = members.get(topic)?.get(userKey);
		if (!set) return null;
		let newest = null;
		for (const ws of set) {
			if (ws === exceptWs) continue;
			const entry = wsTopics.get(ws)?.get(topic);
			if (entry && entry.committed !== false && entry.key === userKey) newest = entry.data;
		}
		return newest;
	}

	/**
	 * Distinct local user keys currently indexed for a topic (O(1)). The presence
	 * consistency auditor compares this against the per-topic member-count map.
	 * @param {string} topic
	 * @returns {number}
	 */
	function topicKeyCount(topic) {
		return members.get(topic)?.size ?? 0;
	}

	/**
	 * Drop the entire index. The presence tracker's `clear()` resets its
	 * member-count and data maps in one shot; the index MUST be reset alongside
	 * them or `topicKeyCount` would keep reporting stale per-topic keys after a
	 * clear (and the consistency auditor would then see a phantom divergence).
	 */
	function clear() {
		members.clear();
	}

	return { indexAdd, indexRemove, takeSockets, findOtherWsData, topicKeyCount, clear };
}
