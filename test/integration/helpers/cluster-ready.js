/**
 * Wait until every node of the cluster stack answers with the whole slot map:
 * all slots served, all members reachable, a replica behind each master.
 *
 * Redis and Valkey leave a replica out of CLUSTER SLOTS while its last known
 * replication offset is zero. After a start or a role change each of the
 * other nodes learns the offset on its own, up to a few seconds after the
 * pair itself reports a healthy link. A client that reads the map before
 * then does not know the replica, or drops a connection it already opened
 * to it, with the commands queued there.
 *
 * Reads the addresses the global setup put into the environment.
 */
export async function clusterReady(timeoutMs = 60_000) {
	const { default: Redis } = await import('ioredis');
	const nodes = process.env.INTEGRATION_REDIS_CLUSTER_NODES.split(',');
	const natMap = JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP);
	const deadline = Date.now() + timeoutMs;
	let lastError;
	async function checkNode(address) {
		const redis = new Redis('redis://' + address, {
			lazyConnect: true, retryStrategy: null, connectTimeout: 1500, commandTimeout: 1500
		});
		redis.on('error', () => {});
		try {
			await redis.connect();
			const [info, slots] = await Promise.all([redis.cluster('INFO'), redis.cluster('SLOTS')]);
			const members = new Set();
			for (const range of slots) {
				if (range.length < 4) throw new Error('a slot range has no replica');
				for (const [host, port] of range.slice(2)) {
					const member = host + ':' + port;
					if (!natMap[member]) throw new Error('unmapped cluster address ' + member);
					members.add(member);
				}
			}
			if (!/cluster_state:ok\b/.test(info) || !/cluster_slots_ok:16384\b/.test(info) || members.size !== nodes.length) {
				throw new Error('incomplete slot map (' + members.size + ' reachable members)');
			}
		} catch (error) {
			throw new Error(address + ': ' + error.message, { cause: error });
		} finally { redis.disconnect(); }
	}
	while (Date.now() < deadline) {
		const checks = await Promise.allSettled(nodes.map(checkNode));
		const failed = checks.find(result => result.status === 'rejected');
		if (!failed) return;
		lastError = failed.reason;
		await new Promise(resolve => setTimeout(resolve, 250));
	}
	throw new Error('The cluster was not ready on all ' + nodes.length + ' nodes within ' + timeoutMs / 1000 + 's', { cause: lastError });
}
