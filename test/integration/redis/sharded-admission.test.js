import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { describe, expect, it, vi } from 'vitest';
import { createRedisClient } from '../../../src/redis/index.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { createBackendClient, isClusterBackend } from '../helpers/backend.js';
import { shardedPubsub } from '../helpers/capabilities.js';

const until = check => vi.waitFor(check, { interval: 10, timeout: 4000 });
const topics = count => Array.from({ length: count }, (_, i) => 'ok:' + i);

async function withSubscriber(run, rawTimeout = false) {
	const admin = createBackendClient();
	const username = 'sub-' + randomUUID(), password = randomUUID();
	const prefix = username + ':';
	const acl = (...rules) => admin.redis.acl('SETUSER', username, ...rules);
	const platform = mockPlatform();
	platform.subscribers = () => 1;
	const sent = [], undone = [];
	let client, sub, bus;
	try {
		await acl('on', '>' + password, '+@all', '~*', '&' + prefix + 'ok:*');
		client = createRedisClient({ url: process.env.INTEGRATION_REDIS_URL, autoShutdown: false, options: { username, password } });
		const duplicate = client.duplicate.bind(client);
		client.duplicate = options => {
			// A raw command timeout leaves the accepted request on this socket.
			sub = rawTimeout ? client.redis.duplicate({ ...options, enableOfflineQueue: true }) : duplicate(options);
			for (const [name, calls] of [['ssubscribe', sent], ['sunsubscribe', undone]]) {
				const send = sub[name].bind(sub);
				sub[name] = (...names) => {
					calls.push(names);
					return send(...names);
				};
			}
			return sub;
		};
		bus = createShardedBus(client, { channelPrefix: prefix });
		await bus.activate(platform);
		await bus.follow('ok:live');
		sent.length = 0;
		const channels = () => admin.redis.pubsub('SHARDCHANNELS', prefix + '*');
		async function delivered(topic) {
			const message = JSON.stringify({ instanceId: 'peer', topic, event: 'msg', data: 17 });
			expect(await admin.redis.spublish(prefix + topic, message)).toBe(1);
			await until(() => expect(platform.published.some(p => p.topic === topic && p.data === 17)).toBe(true));
		}
		await run({ bus, sub, prefix, sent, undone, acl, channels, delivered, wanted: () => bus.localSubjects(platform).map(s => s.topic) });
	} finally {
		sub?.stream?.resume();
		await bus?.deactivate();
		await client?.quit();
		await admin.redis.acl('DELUSER', username);
		await admin.quit();
	}
}

describe.skipIf(!shardedPubsub || isClusterBackend())('standalone sharded admission', () => {
	it('retries a refused topic while the previous socket releases its count', async () => {
		await withSubscriber(async ({ bus, sub, prefix, wanted, channels, sent, acl, delivered }) => {
			const leaving = {};
			await bus.hooks.subscribe(leaving, 'ok:old');
			// Deliver both replies in one read. The close completes between
			// the failed admission and its owner's release.
			sub.stream.pause();
			sub.stream.cork();
			const denied = Promise.allSettled([bus.hooks.subscribe({}, 'denied')]);
			const closing = bus.hooks.close(leaving);
			sub.stream.uncork();
			await until(() => expect(sub.stream.readableLength).toBeGreaterThan(0));
			sub.stream.resume();
			await closing;
			await Promise.resolve();
			await Promise.resolve();
			const second = Promise.allSettled([bus.hooks.subscribe({}, 'denied')]);
			for (const result of [...await denied, ...await second]) expect(result.reason?.message).toMatch(/NOPERM/);
			expect(wanted()).toEqual(['ok:live']);
			expect(await channels()).toEqual([prefix + 'ok:live']);
			await expect(bus.follow('denied')).rejects.toThrow(/NOPERM/);
			await expect(bus.followBatch(['denied'])).rejects.toThrow(/NOPERM/);
			expect(sent.slice(-2)).toEqual([[prefix + 'denied'], [prefix + 'denied']]);
			await acl('&' + prefix + 'denied');
			await bus.follow('denied');
			await delivered('denied');
		});
	});

	it('rejects a fresh follow after Redis refused repair behind a slow close', async () => {
		await withSubscriber(async ({ bus, sub, sent, prefix, channels, wanted }) => {
			const socket = {};
			await bus.hooks.subscribeBatch(socket, topics(512));
			sub.stream.destroy();
			await once(sub, 'close');
			await bus.hooks.subscribe(socket, 'denied');
			await until(() => expect(sent.flat()).toContain(prefix + 'denied'));
			await sub.ping();
			sub.stream.pause();
			const closing = bus.hooks.close(socket);
			const retry = Promise.allSettled([bus.follow('denied')]);
			sub.stream.resume();
			await closing;
			expect((await retry)[0].reason?.message).toMatch(/NOPERM/);
			expect(sent.flat().filter(name => name === prefix + 'denied')).toHaveLength(2);
			expect(wanted()).toEqual(['ok:live']);
			expect(await channels()).toEqual([prefix + 'ok:live']);
		});
	});

	it.each([false, true])('skips released channels on a disconnect during cleanup (live sibling=%s)', async live => {
		await withSubscriber(async ({ bus, sub, sent, undone, prefix, channels, delivered }) => {
			const socket = {};
			if (!live) await bus.unfollow('ok:live');
			undone.length = 0;
			await bus.hooks.subscribeBatch(socket, topics(1600));
			sent.length = 0;
			sub.stream.pause();
			const closing = bus.hooks.close(socket);
			const first = undone.map(names => names.length);
			sub.stream.destroy();
			await once(sub, 'ready');
			await closing;
			await sub.ping();
			expect(sent.map(names => names.length)).toEqual(live ? [1] : []);
			expect(first).toEqual([512]);
			const held = live ? [prefix + 'ok:live'] : [];
			expect(sent.flat()).toEqual(held);
			expect(await channels()).toEqual(held);
			if (!live) await bus.follow('ok:live');
			await delivered('ok:live');
		});
	});

	it('rejects admission on deactivation during cleanup of an accepted timeout', async () => {
		await withSubscriber(async ({ bus, sub, undone, channels, wanted }) => {
			const socket = {};
			sub.options.commandTimeout = 200;
			sub.stream.pause();
			let settled = false;
			const pending = Promise.allSettled([bus.hooks.subscribeBatch(socket, topics(2))]);
			pending.then(() => { settled = true; });
			await until(async () => expect(await channels()).toHaveLength(3));
			await bus.hooks.unsubscribe(socket, 'ok:0');
			await until(() => expect(undone.length).toBe(1));
			expect(settled).toBe(false);
			await bus.deactivate();
			expect((await pending)[0].reason?.code).toBe('BUS_DEACTIVATED');
			expect(wanted()).toEqual([]);
			await until(async () => expect(await channels()).toEqual([]));
		}, true);
	});

	it('keeps a returning follower and an acknowledged sibling during abandoned cleanup', async () => {
		await withSubscriber(async ({ bus, sub, sent, undone, acl, channels, delivered }) => {
			const socket = {};
			const original = sub.sunsubscribe.bind(sub);
			sub.sunsubscribe = (...args) => {
				if (!undone.length) sub.stream.pause();
				return original(...args);
			};
			const pending = bus.hooks.subscribeBatch(socket, topics(514));
			await bus.hooks.close(socket);
			const sibling = bus.follow('ok:513');
			await until(() => expect(undone.length).toBe(1));
			await acl('-ssubscribe');
			const late = bus.hooks.subscribe({}, 'ok:512');
			const results = Promise.allSettled([pending, sibling, late]);
			sub.stream.resume();
			expect((await results).map(r => r.status)).toEqual(['fulfilled', 'fulfilled', 'fulfilled']);
			expect(undone.map(names => names.length)).toEqual([512]);
			expect(sent.map(names => names.length)).toEqual([512, 2]);
			expect(await channels()).toHaveLength(3);
			await delivered('ok:512');
			await delivered('ok:513');
		});
	});
});
