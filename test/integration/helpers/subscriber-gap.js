import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { SUBSCRIBER_RESTORED } from '../../../src/shared/redis-subscriber.js';
import { isClusterBackend } from './backend.js';

// A PUBLISH reaches the nodes of a Cluster at different times. A subscriber that
// moves to another node could still receive messages from before its gap there.
export async function publishesDelivered(redis) {
	if (!isClusterBackend()) return;
	const channel = 'delivered:' + randomUUID(), masters = redis.nodes('master');
	const readers = redis.nodes('all').map(node => node.duplicate());
	try {
		const seen = Promise.all(readers.map(reader => new Promise(resolve => {
			const from = new Set();
			reader.on('message', (_channel, id) => { if (from.add(id).size === masters.length) resolve(true); });
		})));
		await Promise.all(readers.map(reader => reader.subscribe(channel)));
		// Redis loses a PUBLISH when the link between two nodes breaks.
		do await Promise.all(masters.map((node, id) => node.publish(channel, id)));
		while (!await Promise.race([seen, delay(250)]));
	} finally {
		await Promise.all(readers.map(reader => reader.quit().catch(() => reader.disconnect())));
	}
}

// Cut the actual subscription socket. Delay the next SUBSCRIBE so the
// caller can make changes while the worker has no broker deliveries.
export function subscriberGap(client) {
	let socket, subscriber, gate;
	const wrap = conn => {
		const subscribe = conn.subscribe.bind(conn);
		conn.subscribe = async (...args) => {
			socket = conn;
			if (gate) {
				gate.waiting.resolve();
				await gate.resume.promise;
			}
			return subscribe(...args);
		};
		return conn;
	};
	const duplicate = client.duplicate.bind(client);
	client.duplicate = (...args) => {
		subscriber = duplicate(...args);
		if (!isClusterBackend()) return wrap(subscriber);
		// On Cluster the guard uses a new node connection on each attempt.
		const nodes = subscriber.nodes.bind(subscriber), seen = new WeakSet();
		subscriber.nodes = (...params) => {
			const list = nodes(...params);
			for (const node of list) {
				if (seen.has(node)) continue;
				seen.add(node);
				const open = node.duplicate.bind(node);
				node.duplicate = (...opts) => wrap(open(...opts));
			}
			return list;
		};
		return subscriber;
	};
	return {
		async reconnect(during) {
			const restored = once(subscriber, SUBSCRIBER_RESTORED);
			gate = { waiting: Promise.withResolvers(), resume: Promise.withResolvers() };
			socket.stream.destroy();
			try {
				await gate.waiting.promise;
				await during?.();
				await publishesDelivered(client.redis);
			} finally {
				gate.resume.resolve();
				gate = null;
			}
			await restored;
		},
		message(matches) {
			return new Promise(resolve => {
				function received(channel, raw) {
					if (!matches(JSON.parse(raw))) return;
					subscriber.off('message', received);
					resolve();
				}
				subscriber.on('message', received);
			});
		}
	};
}
