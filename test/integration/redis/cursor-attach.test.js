/**
 * Who receives cursor frames, on two real servers that share a real Redis.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { randomUUID } from 'node:crypto';
import { createRedisClient } from '../../../redis/index.js';
import { createCursor } from '../../../redis/cursor.js';
import { nativeServer, upgradeById } from '../helpers/native-server.js';

const url = process.env.INTEGRATION_REDIS_URL;

describe('cursor attach on real servers', () => {
	let keyPrefix;
	let instances;

	beforeEach(() => {
		keyPrefix = 'cursor-attach:' + randomUUID() + ':';
		instances = [];
	});

	afterEach(async () => {
		while (instances.length) await stop(instances.at(-1));
	});

	async function stop(instance) {
		instances.splice(instances.indexOf(instance), 1);
		await instance.server.close();
		instance.cursor.destroy();
		await instance.client.quit();
	}

	async function start(redisOptions, serverOptions) {
		const client = createRedisClient({ url, keyPrefix, autoShutdown: false, options: redisOptions });
		const cursor = createCursor(client, { select: ({ id }) => ({ id }) });
		const server = await nativeServer({
			upgrade: upgradeById,
			message(ws, { msg, platform }) {
				if (msg?.type === 'ping') platform.send(ws, 'test', 'pong', msg.n);
				else cursor.hooks.message(ws, { data: msg, platform });
			},
			close: cursor.hooks.close
		}, serverOptions);
		const instance = { client, cursor, server, attach: (user, topic) => cursor.attach(user.ws, topic, server.platform) };
		instances.push(instance);
		return instance;
	}

	async function listening({ client }) {
		const [, count] = await client.redis.pubsub('NUMSUB', client.key('cursor:events'));
		return Number(count);
	}

	const move = (topic, x) => ({ type: 'cursor', topic, data: { x } });
	const xs = (user) => user.of('__cursor:canvas').flatMap(({ event, data }) =>
		event === 'update' ? [data.data.x] : event === 'bulk' ? data.map((entry) => entry.data.x) : []);
	/** Everything the server sent this client before now has arrived. */
	async function drain(user) {
		const n = randomUUID();
		user.send({ type: 'ping', n });
		await user.until({ topic: 'test', event: 'pong', data: n });
	}

	it('shows the moves of another instance to a viewer that never moves', async () => {
		const [a, b] = [await start(), await start()];
		const mover = await a.server.connect('mover');
		const viewer = await b.server.connect('viewer');
		const outsider = await b.server.connect('outsider');
		await a.attach(mover, 'canvas');
		await b.attach(viewer, 'canvas');
		expect(await listening(a)).toBe(2);

		// Neither a move nor a request from outside the topic has an effect.
		outsider.send(move('canvas', 99));
		outsider.send({ type: 'cursor-snapshot', topic: 'canvas' });
		await drain(outsider);

		mover.send(move(['canvas'], 98));
		mover.send(move('canvas', 17));
		await vi.waitFor(() => expect(xs(viewer)).toEqual([17]));
		expect(a.cursor.stats().activeTopicsTotal).toBe(1);
		const [join] = viewer.of('__cursor:canvas', 'join');
		expect(join.data.user).toEqual({ id: 'mover' });
		await vi.waitFor(async () => expect(await b.cursor.list('canvas')).toHaveLength(1));
		await drain(outsider);
		expect(outsider.of('__cursor:canvas')).toEqual([]);

		b.cursor.destroy();
		a.cursor.destroy();
		await vi.waitFor(async () => expect(await listening(a)).toBe(0));
	});

	it('sends nothing to a connection that is detached while attach waits', async () => {
		const [a, b] = [await start(), await start()];
		const mover = await a.server.connect('mover');
		await a.attach(mover, 'canvas');
		mover.send(move('canvas', 17));
		await vi.waitFor(async () => expect(await b.cursor.list('canvas')).toHaveLength(1));

		const viewer = await b.server.connect('viewer');
		const attaching = b.attach(viewer, 'canvas');
		b.cursor.detach(viewer.ws, 'canvas', b.server.platform);
		await attaching;
		await drain(viewer);
		expect(viewer.of('__cursor:canvas')).toEqual([]);
	});

	it('settles when the client closes while attach waits', async () => {
		const { attach, cursor, server } = await start();
		const viewer = await server.connect('viewer');
		const attaching = attach(viewer, 'canvas');
		viewer.ws.close();
		await expect(attaching).resolves.toBeUndefined();
		expect(() => cursor.detach(viewer.ws, 'canvas', server.platform)).not.toThrow();
	});

	it('releases a detached connection, leaves its neighbour alone and lets it attach again', async () => {
		const { attach, cursor, server } = await start();
		const [mover, leaver] = [await server.connect('mover'), await server.connect('leaver')];
		await attach(mover, 'canvas');
		await attach(leaver, 'canvas');
		mover.send(move('canvas', 1));
		await vi.waitFor(() => expect(xs(leaver)).toEqual([1]));

		cursor.detach(leaver.ws, 'canvas', server.platform);
		expect(leaver.ws.isSubscribed('__cursor:canvas')).toBe(false);
		cursor.detach(leaver.ws, 'canvas', server.platform);
		leaver.send(move('canvas', 99));
		await drain(leaver);
		mover.send(move('canvas', 2));
		await vi.waitFor(() => expect(xs(mover)).toEqual([1, 2]));
		await drain(leaver);
		expect(xs(leaver)).toEqual([1]);

		await attach(leaver, 'canvas');
		mover.send(move('canvas', 3));
		await vi.waitFor(() => expect(xs(leaver)).toContain(3));
	});

	it('also releases a subscription that the client made itself', async () => {
		const { cursor, server } = await start(undefined, { allowSystemTopicSubscribe: true });
		const viewer = await server.connect('viewer');
		viewer.send({ type: 'subscribe', topic: '__cursor:canvas', ref: 1 });
		await viewer.until({ type: 'subscribed', topic: '__cursor:canvas' });
		cursor.detach(viewer.ws, 'canvas', server.platform);
		expect(viewer.ws.isSubscribed('__cursor:canvas')).toBe(false);
		expect(server.platform.unsubscribe(viewer.ws, '__cursor:canvas')).toBe(false);
	});

	it('works on its own instance while Redis refuses the subscription, and listens once it is allowed', async () => {
		const username = 'cursor-' + randomUUID();
		const a = await start();
		const acl = (...args) => a.client.redis.call('ACL', ...args);
		await acl('SETUSER', username, 'on', '>secret', '~*', '&*', '+@all', '-subscribe');
		const b = await start({ username, password: 'secret' });
		try {
			const viewer = await b.server.connect('viewer');
			const neighbour = await b.server.connect('neighbour');
			await b.attach(viewer, 'canvas');
			await b.attach(neighbour, 'canvas');
			neighbour.send(move('canvas', 5));
			await vi.waitFor(() => expect(xs(viewer)).toContain(5));

			await acl('SETUSER', username, '+subscribe');
			const third = await b.server.connect('third');
			await b.attach(third, 'canvas');
			const mover = await a.server.connect('mover');
			await a.attach(mover, 'canvas');
			mover.send(move('canvas', 17));
			await vi.waitFor(() => expect(xs(viewer)).toContain(17));
		} finally {
			await stop(b);
			await acl('DELUSER', username);
		}
	});
});
