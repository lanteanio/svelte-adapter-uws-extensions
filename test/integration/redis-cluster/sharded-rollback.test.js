import { randomUUID } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';
import { describe, expect, it } from 'vitest';
import { shardedPubsub } from '../helpers/capabilities.js';
import { clusterClient } from '../helpers/cluster-client.js';
import { finishSlotMigration, importSlotKeys, slotOwner } from '../helpers/cluster-reshard.js';
import { keySlot } from '../../../src/shared/cluster.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

async function until(check) {
	const deadline = Date.now() + 3000;
	while (!await check()) {
		if (Date.now() > deadline) throw new Error('subscription barrier timed out');
		await wait(5);
	}
}

// A paused socket can already contain all the replies. Let the parser
// consume exactly the first complete acknowledgement after the held topic.
async function readFirst(cleanup, name) {
	const frame = '*3\r\n$10\r\nssubscribe\r\n$' + name.length + '\r\n' + name + '\r\n:2\r\n';
	await until(() => cleanup.stream.readableLength >= frame.length);
	expect(cleanup.stream.read(frame.length).toString()).toBe(frame);
}

// Use separate masters for the ACL refusal, the blocked cleanup and a
// channel whose subscriber can disconnect independently of both.
async function withRollback(run, options = {}, redisOptions = {}) {
	const admin = clusterClient();
	const username = 'inttest-rollback-' + randomUUID();
	const password = randomUUID();
	const prefix = username + ':';
	const subscribers = new Map();
	const undoMoves = [];
	let redis, bus;
	try {
		await admin.ping();
		const nodes = admin.nodes('master');
		const ids = await Promise.all(nodes.map(node => node.cluster('MYID')));
		const slots = await admin.cluster('SLOTS');
		function topics(index, count) {
			const distinct = new Map();
			for (let i = 0; i < 16384 && distinct.size < count; i++) {
				const topic = (index === 0 ? 'deny:' : 'ok:') + i;
				const slot = keySlot(prefix + topic);
				if (slotOwner(slots, slot) === ids[index]) distinct.set(slot, topic);
			}
			expect(distinct.size).toBe(count);
			return [...distinct.values()];
		}
		const [denied] = topics(0, 1);
		const [held, spare, ...fresh] = topics(1, 130);
		const [marker, last] = topics(2, 2);
		await Promise.all(nodes.map(node => node.acl('SETUSER', username, 'on', '>' + password, '+@all', '~*', '&' + prefix + 'ok:*')));
		redis = clusterClient({ redisOptions: { username, password, ...redisOptions } });
		await redis.ping();
		for (const node of redis.nodes('master')) {
			const id = await node.cluster('MYID');
			const duplicate = node.duplicate.bind(node);
			node.duplicate = overrides => {
				const sub = duplicate(overrides);
				if (overrides?.enableReadyCheck === false) subscribers.set(id, sub);
				return sub;
			};
		}
		const platform = mockPlatform();
		bus = createShardedBus({ redis, key: k => k }, { channelPrefix: prefix, ...options });
		await bus.activate(platform);
		await bus.followBatch([held, marker]);
		const [refusal, cleanup, other] = ids.map(id => subscribers.get(id));
		await refusal.ping();
		async function overlap(channels) {
			refusal.stream.pause();
			const first = bus.follow(denied);
			const second = bus.followBatch([denied, ...channels]);
			const results = Promise.allSettled([first, second]);
			// Share the pending admission so all new channels are live before
			// allowing Redis's refusal to reach the first caller.
			await bus.followBatch(channels);
			await Promise.all(channels.map(channel => bus.unfollow(channel)));
			return { results };
		}
		async function delivered(index, topic) {
			const payload = JSON.stringify({ instanceId: 'peer', topic, event: 'msg', data: 42 });
			expect(await nodes[index].spublish(prefix + topic, payload)).toBe(1);
			await until(() => platform.published.some(p => p.topic === topic && p.data === 42));
		}
		const channels = index => nodes[index].pubsub('SHARDCHANNELS', prefix + '*');
		const allowSlots = allow => Promise.all(nodes.map(node =>
			node.acl('SETUSER', username, (allow ? '+' : '-') + 'cluster|slots')));
		const masters = new Map(ids.map((id, i) => [id, nodes[i]]));
		async function transfer(slot, from, to) {
			await importSlotKeys(masters, slot, ids[from], ids[to]);
			await finishSlotMigration(masters, slot, ids[from], ids[to]);
		}
		async function move(topic, from, to) {
			const slot = keySlot(prefix + topic);
			await transfer(slot, from, to);
			undoMoves.unshift(() => transfer(slot, to, from));
		}
		const tag = '{' + prefix + spare + '}';
		// Observe the bus's own topology read before canceling a repair.
		let refreshed;
		const discovered = topic => refreshed && slotOwner(refreshed, keySlot(prefix + topic)) === ids[1];
		for (const node of redis.nodes('master')) {
			const query = node.cluster.bind(node);
			node.cluster = async (...args) => {
				const reply = await query(...args);
				if (args[0] === 'SLOTS') refreshed = reply;
				return reply;
			};
		}
		async function followUnassigned(beforeRestore) {
			const slot = keySlot(prefix + spare);
			const node = nodes[1];
			expect(await node.cluster('COUNTKEYSINSLOT', slot)).toBe(0);
			await node.cluster('DELSLOTS', slot);
			try {
				await bus.follow(spare);
				await beforeRestore();
			} finally {
				await node.cluster('ADDSLOTS', slot);
			}
			refreshed = null;
			await until(async () => (await node.cluster('INFO')).includes('cluster_state:ok'));
		}
		async function count(index) {
			const stats = await nodes[index].info('commandstats');
			return [...stats.matchAll(/cmdstat_s(?:un)?subscribe:calls=(\d+)/g)].reduce((sum, match) => sum + Number(match[1]), 0);
		}
		await run({ bus, prefix, denied, held, fresh, marker, last, refusal, cleanup, other, overlap, delivered,
			channels, allowSlots, move, discovered, followUnassigned, spare, count, tag: 'ok:' + tag, deny: 'deny:' + tag });
	} finally {
		for (const sub of subscribers.values()) sub.stream?.resume();
		await bus?.deactivate();
		redis?.disconnect();
		for (const undo of undoMoves) await undo();
		await Promise.allSettled(admin.nodes('master').map(node => node.acl('DELUSER', username)));
		admin.disconnect();
	}
}

function traceChannel(sub, channel) {
	const requests = [];
	for (const name of ['ssubscribe', 'sunsubscribe']) {
		const send = sub[name].bind(sub);
		sub[name] = (...names) => {
			const reply = send(...names);
			if (names.includes(channel)) {
				requests.push(name);
				reply.catch(err => requests.push(err.message.split(' ')[0]));
			}
			return reply;
		};
	}
	return requests;
}

function refused(results) {
	for (const result of results) expect(result.reason?.message).toMatch(/NOPERM/);
}

describe.skipIf(!shardedPubsub)('sharded rollback on Redis Cluster', () => {
	it.each(['notification', 'redirect'])('takes over the last channel on its new master after a %s', async refresh => {
		await withRollback(async ({ bus, prefix, fresh, marker, last, cleanup, channels, delivered, move }) => {
			const socket = {}, moved = fresh[64];
			await bus.hooks.subscribeBatch(socket, fresh.slice(0, 65));
			cleanup.stream.pause();
			const closing = bus.hooks.close(socket);
			try {
				expect(cleanup.commandQueue.length).toBe(64);
				await move(moved, 1, 0);
				// Refresh through a different subscriber, without reading
				// the migration notice on the paused one.
				if (refresh === 'notification') {
					await move(marker, 2, 0);
					await until(async () => (await channels(0)).includes(prefix + marker));
				} else {
					await move(last, 2, 0);
					await bus.follow(last);
				}
				await bus.follow(moved);
				await delivered(0, moved);
			} finally {
				cleanup.stream.resume();
				await closing;
			}
			await bus.unfollow(moved);
			expect(await channels(0)).toEqual([prefix + (refresh === 'notification' ? marker : last)]);
		});
	});

	it.each(['CLUSTERDOWN', 'slot move'])('drops repair canceled behind a full master after %s', async mode => {
		await withRollback(async ({ bus, prefix, fresh, marker, cleanup, channels, move, discovered, delivered, followUnassigned, spare }) => {
			const topic = mode === 'CLUSTERDOWN' ? spare : marker;
			const requests = traceChannel(cleanup, prefix + topic);
			let full;
			async function fill() {
				// Fill the connection before making repair possible. Buffer the
				// writes until Redis serves every slot again.
				cleanup.stream.pause();
				cleanup.stream.cork();
				full = bus.followBatch(fresh.slice(0, 64));
				await until(() => cleanup.commandQueue.length === 64);
			}
			try {
				if (mode === 'CLUSTERDOWN') {
					await followUnassigned(async () => {
						expect(requests).toContain('CLUSTERDOWN');
						requests.length = 0;
						await fill();
					});
				} else {
					await fill();
					await move(topic, 2, 1);
				}
				await until(() => discovered(topic));
				await bus.unfollow(topic);
			} finally {
				cleanup.stream.uncork();
				cleanup.stream.resume();
			}
			await full;
			await cleanup.ping();
			await delivered(1, fresh[0]);
			expect(requests).toEqual([]);
			expect(await channels(1)).not.toContain(prefix + topic);
			await bus.follow(topic);
			await delivered(1, topic);
			await bus.unfollow(topic);
			expect(await channels(1)).not.toContain(prefix + topic);
		});
	});

	it.each([false, true])('admits one more command when one timed-out reply arrives (auto pipeline=%s)', async auto => {
		await withRollback(async ({ bus, prefix, held, fresh, cleanup, channels, delivered, count }) => {
			const before = await count(1);
			cleanup.options.commandTimeout = 100;
			cleanup.stream.pause();
			cleanup.stream.cork();
			const socket = {};
			const following = bus.hooks.subscribeBatch(socket, fresh);
			await until(() => cleanup.commandQueue.length >= 64);
			await wait(200);
			cleanup.stream.uncork();
			await until(async () => await count(1) - before >= 64);
			await readFirst(cleanup, prefix + fresh[0]);
			await until(async () => await count(1) - before > 64);
			await wait(40);
			const outstanding = await count(1) - before - 1;
			cleanup.stream.resume();
			await following;
			expect(outstanding).toBe(64);
			expect(cleanup.status).toBe('ready');
			await until(async () => (await channels(1)).length === fresh.length + 1);
			await delivered(1, fresh[0]);
			await bus.hooks.close(socket);
			expect(await channels(1)).toEqual([prefix + held]);
		}, {}, { enableAutoPipelining: auto });
	});

	it.each(['admit', 'release'])('keeps 64 migration notices separate from outstanding commands during %s', async mode => {
		await withRollback(async ({ bus, prefix, held, fresh, cleanup, move, channels, delivered, count, tag }) => {
			const moving = Array.from({ length: 64 }, (_, i) => tag + i);
			await bus.followBatch(moving);
			const socket = {};
			if (mode === 'release') await bus.hooks.subscribeBatch(socket, fresh);
			const before = await count(1);
			// Hold real writes until the old master has pushed all 64
			// SUNSUBSCRIBE notifications for a different slot.
			const stream = cleanup.stream;
			stream.cork();
			const pending = mode === 'release' ? bus.hooks.close(socket) : bus.hooks.subscribeBatch(socket, fresh);
			try {
				expect(cleanup.commandQueue.length).toBe(64);
				await move(moving[0], 1, 0);
				await until(() => !cleanup.condition.subscriber.channels('ssubscribe').includes(prefix + moving[0]));
				stream.pause();
			} finally {
				stream.uncork();
			}
			await until(async () => await count(1) - before >= 64);
			await wait(40);
			const outstanding = await count(1) - before;
			stream.resume();
			await pending;
			expect(outstanding).toBe(64);
			await until(async () => (await channels(0)).length === moving.length);
			await delivered(0, moving[0]);
			if (mode === 'admit') {
				await delivered(1, fresh.at(-1));
				await bus.hooks.close(socket);
			}
			expect(await channels(1)).toEqual([prefix + held]);
		});
	});

	it('keeps a cleanup command queued when its own slot moves ahead of a refusal', async () => {
		await withRollback(async ({ bus, held, cleanup, move, channels, deny }) => {
			const stream = cleanup.stream;
			stream.cork();
			const leaving = bus.unfollow(held);
			const results = Promise.allSettled([bus.follow(deny), bus.followBatch([deny])]);
			try {
				await move(held, 1, 0);
				await until(() => !cleanup.condition.subscriber.channels('ssubscribe').length);
				expect(cleanup.commandQueue.length).toBe(2);
			} finally {
				stream.uncork();
			}
			await leaving;
			refused(await results);
			expect(await channels(1)).toEqual([]);
			expect(await channels(0)).toEqual([]);
		});
	});

	it('preserves a follower returning while abandoned cleanup waits for a permit', async () => {
		await withRollback(async ({ bus, prefix, fresh, cleanup, delivered, channels }) => {
			const socket = {}, topic = fresh[0];
			const requests = traceChannel(cleanup, prefix + topic);
			cleanup.stream.pause();
			const first = bus.hooks.subscribe(socket, topic);
			await bus.hooks.close(socket);
			const full = bus.followBatch(fresh.slice(1, 65));
			await readFirst(cleanup, prefix + topic);
			// The last follow occupies the free permit before cleanup starts.
			await until(async () => (await channels(1)).length === 66);
			expect(cleanup.commandQueue.length).toBe(64);
			const returning = bus.follow(topic);
			cleanup.stream.resume();
			await Promise.all([first, full, returning]);
			expect(requests).toEqual(['ssubscribe']);
			await delivered(1, topic);
		});
	});

	it('reports a real refusal behind a migration notice to both callers', async () => {
		await withRollback(async ({ bus, prefix, held, cleanup, move, channels, delivered, deny }) => {
			const stream = cleanup.stream;
			stream.cork();
			const results = Promise.allSettled([bus.follow(deny), bus.followBatch([deny])]);
			try {
				await move(held, 1, 0);
				await until(() => !cleanup.condition.subscriber.channels('ssubscribe').length);
			} finally {
				stream.uncork();
			}
			refused(await results);
			await expect(bus.follow(deny)).rejects.toThrow(/NOPERM/);
			await until(async () => (await channels(0)).includes(prefix + held));
			await delivered(0, held);
			expect(await channels(1)).toEqual([]);
		});
	});

	it('delivers to a follower taking over after its subscriber was replaced during cleanup', async () => {
		await withRollback(async ({ bus, prefix, fresh, marker, last, refusal, cleanup, other, overlap, delivered, channels }) => {
			const { results } = await overlap([...fresh.slice(0, 64), last]);
			cleanup.stream.pause();
			refusal.stream.resume();
			await until(() => cleanup.commandQueue.length === 64);
			other.disconnect();
			await until(() => other.status === 'end');
			await until(async () => (await channels(2)).includes(prefix + marker));
			await delivered(2, marker);
			await bus.follow(last);
			cleanup.stream.resume();
			refused(await results);
			await delivered(2, last);
		});
	});

	it.each([false, true])('bounds the physical command queue past the cleanup deadline (early client timeout=%s)', async early => {
		await withRollback(async ({ prefix, held, fresh, refusal, cleanup, overlap, delivered, channels }) => {
			const { results } = await overlap(fresh);
			if (early) cleanup.options.commandTimeout = 100;
			let peak = 0;
			const undo = cleanup.sunsubscribe.bind(cleanup);
			cleanup.sunsubscribe = (...args) => {
				const reply = undo(...args);
				peak = Math.max(peak, cleanup.commandQueue.length);
				return reply;
			};
			cleanup.stream.pause();
			refusal.stream.resume();
			await until(() => peak >= 64);
			await wait(early ? 300 : 5250);
			cleanup.stream.resume();
			refused(await results);
			expect(peak).toBe(64);
			if (early) expect(cleanup.status).toBe('ready');
			await until(async () => {
				const active = await channels(1);
				return active.length === 1 && active[0] === prefix + held;
			});
			await delivered(1, held);
		});
	});

	it.each([false, true])('bounds cleanup after Redis accepts a timed-out subscription (socket left=%s)', async left => {
		await withRollback(async ({ bus, prefix, held, fresh, cleanup, channels, delivered }) => {
			const socket = {};
			let peak = 0, undos = 0, timeouts = 0;
			for (const name of ['ssubscribe', 'sunsubscribe']) {
				const send = cleanup[name].bind(cleanup);
				cleanup[name] = (...args) => {
					if (name === 'sunsubscribe') undos++;
					const reply = send(...args);
					peak = Math.max(peak, cleanup.commandQueue.length);
					reply.catch(error => {
						if (name === 'ssubscribe' && error.message === 'Command timed out') timeouts++;
					});
					return reply;
				};
			}
			cleanup.options.commandTimeout = 150;
			cleanup.stream.pause();
			const pending = bus.hooks.subscribeBatch(socket, fresh);
			await until(async () => (await channels(1)).length === 65);
			await until(() => timeouts === 64);
			expect(cleanup.commandQueue.length).toBe(64);
			if (left) await bus.hooks.close(socket);
			cleanup.stream.resume();
			await pending;
			expect(peak).toBe(64);
			expect(undos).toBeGreaterThanOrEqual(64);
			expect(cleanup.status).toBe('ready');
			if (left) {
				expect(await channels(1)).toEqual([prefix + held]);
				await bus.follow(fresh[0]);
			} else {
				expect(await channels(1)).toHaveLength(fresh.length + 1);
			}
			await delivered(1, fresh[0]);
			await delivered(1, held);
			if (left) await bus.unfollow(fresh[0]);
			else await bus.hooks.close(socket);
			expect(peak).toBe(64);
			expect(await channels(1)).toEqual([prefix + held]);
		});
	});

	it('drains independent masters when a socket closes during a stall', async () => {
		await withRollback(async ({ bus, prefix, held, fresh, marker, last, cleanup, channels, delivered }) => {
			const socket = {};
			await bus.hooks.subscribeBatch(socket, [...fresh, last]);
			cleanup.stream.pause();
			const closing = bus.hooks.close(socket);
			try {
				await until(async () => (await channels(2)).length === 1);
				expect(await channels(2)).toEqual([prefix + marker]);
				expect(cleanup.commandQueue.length).toBe(64);
				await delivered(2, marker);
			} finally {
				cleanup.stream.resume();
				await closing;
			}
			expect(await channels(1)).toEqual([prefix + held]);
			await delivered(1, held);
		});
	});

	it('counts unanswered commands during cleanup when Redis refuses the slot lookup', async () => {
		await withRollback(async ({ bus, prefix, held, fresh, cleanup, channels, delivered, allowSlots }) => {
			const socket = {};
			await bus.hooks.subscribeBatch(socket, fresh.slice(0, 64));
			let peak = 0;
			const undo = cleanup.sunsubscribe.bind(cleanup);
			cleanup.sunsubscribe = (...names) => {
				const reply = undo(...names);
				peak = Math.max(peak, cleanup.commandQueue.length);
				return reply;
			};
			await allowSlots(false);
			cleanup.stream.pause();
			const admission = bus.followBatch(fresh.slice(64));
			await until(async () => (await channels(1)).length === fresh.length + 1);
			await expect(admission).rejects.toThrow(/NOPERM/);
			expect(cleanup.commandQueue.length).toBe(64);
			const closing = bus.hooks.close(socket);
			expect(cleanup.commandQueue.length).toBe(64);
			cleanup.stream.resume();
			await allowSlots(true);
			await closing;
			await until(async () => (await channels(1)).length === 1);
			expect(peak).toBe(64);
			expect(cleanup.status).toBe('ready');
			expect(await channels(1)).toEqual([prefix + held]);
			await delivered(1, held);
		});
	});

	it('shares the limit when a refusal arrives before the overlapping follows finish', async () => {
		await withRollback(async ({ bus, prefix, denied, fresh, held, cleanup, channels }) => {
			const undo = cleanup.sunsubscribe.bind(cleanup);
			let peak = 0, total = 0;
			cleanup.sunsubscribe = async (...args) => {
				// Stop reading on the first undo. Later subscriptions and
				// cleanup now compete for space on the same socket.
				if (!peak) cleanup.stream.pause();
				const reply = undo(...args);
				peak = Math.max(peak, cleanup.commandQueue.length);
				await reply;
				total++;
			};
			cleanup.stream.pause();
			const first = bus.follow(denied);
			const rest = fresh.slice(0, 100).map(topic => bus.followBatch([denied, topic]));
			const results = Promise.allSettled([first, ...rest]);
			await expect(first).rejects.toThrow(/NOPERM/);
			cleanup.stream.resume();
			await until(() => peak > 0);
			cleanup.stream.resume();
			refused(await results);
			await until(() => total === 100);
			expect(peak).toBeLessThanOrEqual(64);
			expect(await channels(1)).toEqual([prefix + held]);
		});
	});

	it('releases all channels and preserves the refusal when shardKey starts throwing', async () => {
		let invalid;
		await withRollback(async ({ prefix, fresh, held, refusal, cleanup, overlap, channels }) => {
			const { results } = await overlap(fresh.slice(0, 3));
			invalid = fresh[1];
			refusal.stream.resume();
			const outcomes = await results;
			await cleanup.ping();
			expect(await channels(1)).toEqual([prefix + held]);
			refused(outcomes);
		}, { shardKey(topic) {
			if (topic === invalid) throw new Error('mapping unavailable');
			return topic;
		} });
	});
});
