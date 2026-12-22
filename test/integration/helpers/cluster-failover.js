import { setTimeout as delay } from 'node:timers/promises';
import { expect } from 'vitest';
import Redis from 'ioredis';

/** The address of a node in a CLUSTER SLOTS reply, as the natMap spells it. */
export const address = node => node[0] + ':' + node[1];
export const rangeOf = (slots, slot) => slots.find(([first, last]) => first <= slot && slot <= last);

/** The CLUSTER SLOTS range that holds `slot`. A failover leaves it without a replica for a moment. */
export async function replicatedRange(redis, slot) {
	let range;
	await expect.poll(async () => (range = rangeOf(await redis.cluster('SLOTS'), slot)).length, { timeout: 20000 }).toBeGreaterThan(3);
	return range;
}

/**
 * Make `replica` the master of `slot` and wait until every node says so. The other
 * masters refuse their vote for a shard that failed over within twice the node
 * timeout, and Redis gives a manual failover up after 5 seconds, so ask again.
 * Resolves the name under which an ioredis Cluster lists it in `slots`.
 */
export async function promote(replica, slot) {
	const natMap = JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP);
	const target = natMap[address(replica)];
	const nodes = [...new Set(Object.values(natMap).map(({ port }) => port))].map(port => new Redis(port, '127.0.0.1'));
	const heir = nodes.find(node => node.options.port === target.port);
	try {
		await expect.poll(() => heir.info('replication'), { timeout: 20000 }).toContain('master_link_status:up');
		let asked = -Infinity;
		await expect.poll(async () => {
			if (Date.now() - asked > 6000) {
				asked = Date.now();
				// Refused once it is the master.
				await heir.cluster('FAILOVER').catch(() => {});
			}
			return Promise.all(nodes.map(async node => address(rangeOf(await node.cluster('SLOTS'), slot)[2])));
		}, { timeout: 45000 }).toEqual(nodes.map(() => address(replica)));
	} finally { for (const node of nodes) node.disconnect(); }
	return target.host + ':' + target.port;
}

/**
 * Plain subscribers of `channel` on every node. While the link between two nodes is
 * down, Redis drops each PUBLISH from one for the other, which a failover can cause at
 * any moment. So a test cannot expect that everything arrives, only what a plain
 * subscriber on the same node gets. `read` turns a message into [phase, number].
 */
export async function witnesses(channel, read) {
	const natMap = JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP), heard = new Map(), open = [];
	for (const port of new Set(Object.values(natMap).map(target => target.port))) {
		const ear = new Redis(port, '127.0.0.1', { retryStrategy: () => 250 }), node = new Redis(port, '127.0.0.1', { retryStrategy: () => 250, commandTimeout: 2000 });
		// So that a dead node answers at once.
		node.once('ready', () => { node.options.enableOfflineQueue = false; });
		for (const connection of [ear, node]) { connection.on('error', () => {}); open.push(connection); }
		const got = [];
		ear.on('message', (_channel, raw) => { const message = read(JSON.parse(raw)); if (message) got.push(message); });
		await ear.subscribe(channel);
		heard.set(port, { got, node });
	}
	const at = (port, phase) => heard.get(port).got.filter(([name]) => name === phase).map(([, i]) => i);
	return {
		stop() { for (const connection of open) connection.disconnect(); },
		/**
		 * Expect that the messages 0 to `count` - 1 of `phase` left through the master `owner`
		 * (host:port) in this order, or with null all of them through any one node, and that
		 * `arrived` is what reached the node of the subscriber.
		 */
		async compare(phase, count, owner, arrived) {
			let ports, last = -1, since = Date.now();
			const all = () => arrived().length + [...heard.keys()].reduce((sum, port) => sum + at(port, phase).length, 0);
			// Everything came, or nothing has for a while.
			while (all() < count * (heard.size + 1) && Date.now() - since < 1500) {
				if (all() !== last) { last = all(); since = Date.now(); }
				await delay(20);
			}
			if (owner !== null) expect(at(Number(owner.split(':').at(-1)), phase), phase + ' at the owner').toEqual(Array.from({ length: count }, (_, i) => i));
			else expect(Math.max(...[...heard.keys()].map(port => new Set(at(port, phase)).size)), phase + ' at the node in use').toBe(count);
			// Every node has the plain subscriber, the one of the receiver a second.
			await expect.poll(async () => {
				ports = [];
				for (const [port, { node }] of heard) if ((await node.pubsub('NUMSUB', channel).catch(() => [channel, 0]))[1] > 1) ports.push(port);
				return ports.length;
			}, { timeout: 10000 }).toBe(1);
			expect(arrived(), phase + ' at the subscriber').toEqual(at(ports[0], phase));
		}
	};
}
