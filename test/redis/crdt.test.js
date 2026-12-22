// Unit tests for the CRDT cluster coordinator (redis/crdt.js): the relay
// transport (publish/subscribe with echo suppression), the cold-join sync
// request/reply roundtrip (targeted at the requester), and the per-topic
// persist lease (one writer at a time). Two coordinators share ONE mock Redis
// client so a publish on one reaches the other's subscriber - the same
// single-process two-instance shape the cursor/pubsub unit tests use. The
// true multi-instance convergence is covered on real Redis in
// test/integration/redis/crdt.test.js.

import { describe, it, expect, beforeEach, afterEach, afterAll, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createCrdtCluster } from '../../src/redis/crdt.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { createMetrics } from '../../src/prometheus/index.js';
import { keySlot } from '../../src/shared/cluster.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { SUBSCRIBER_RESTORED } from '../../src/shared/redis-subscriber.js';
import { createDocInstance, createBackend, itemsOf } from '../helpers/crdt-replica-harness.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';

/** Let the deferred subscribe + publish + synchronous delivery settle. */
const settle = async () => {
	for (let i = 0; i < 5; i++) await Promise.resolve();
	await new Promise((r) => setTimeout(r, 0));
	for (let i = 0; i < 5; i++) await Promise.resolve();
};

// Drive Redis' mock clock, lease accounting and the relay timers together.
async function withLeaseClock(run) {
	vi.useFakeTimers();
	setRuntimeEnv({ clock: { monotonic: () => Date.now() } });
	try { await run(); }
	finally { resetRuntimeEnv(); vi.useRealTimers(); }
}

/** A recording handler set for one coordinator. */
function recorder() {
	const updates = [];
	const syncRequests = [];
	const syncReplies = [];
	return {
		updates, syncRequests, syncReplies,
		handlers: {
			onUpdate: (declKey, topic, bytes) => updates.push({ declKey, topic, bytes }),
			onSyncRequest: (declKey, topic, sv, from) => syncRequests.push({ declKey, topic, sv, from }),
			onSyncReply: (declKey, topic, bytes) => syncReplies.push({ declKey, topic, bytes })
		}
	};
}

describe('createCrdtCluster relay', () => {
	let client;
	let a;
	let b;
	let ra;
	let rb;

	beforeEach(() => {
		client = mockRedisClient('crdttest:');
		a = createCrdtCluster(client);
		b = createCrdtCluster(client);
		ra = recorder();
		rb = recorder();
		a.onMessage(ra.handlers);
		b.onMessage(rb.handlers);
	});
	afterEach(() => {
		a.destroy();
		b.destroy();
	});

	it('gives each instance a distinct relay identity', () => {
		expect(typeof a.instanceId).toBe('string');
		expect(a.instanceId).not.toBe(b.instanceId);
	});

	it('relays an applied update to the OTHER instance and echo-suppresses its own', async () => {
		a.relayUpdate('dk1', 'board:1', [1, 2, 3]);
		await settle();
		expect(rb.updates).toEqual([{ declKey: 'dk1', topic: 'board:1', bytes: new Uint8Array([1, 2, 3]) }]);
		expect(ra.updates).toEqual([]); // sender does not receive its own relay
	});

	it('routes a cold-join sync request to peers and a targeted reply back to the requester only', async () => {
		// B cold-joins: broadcasts a sync request carrying its state vector.
		b.requestSync('dk1', 'board:1', [7]);
		await settle();
		expect(ra.syncRequests).toEqual([{ declKey: 'dk1', topic: 'board:1', sv: new Uint8Array([7]), from: b.instanceId }]);
		expect(rb.syncRequests).toEqual([]); // requester does not answer itself

		// A replies with the missing structs, targeted at B.
		a.sendSyncReply('dk1', 'board:1', [9, 9], b.instanceId);
		await settle();
		expect(rb.syncReplies).toEqual([{ declKey: 'dk1', topic: 'board:1', bytes: new Uint8Array([9, 9]) }]);
		expect(ra.syncReplies).toEqual([]); // not addressed to A
	});

	it('does not deliver a sync reply addressed to a different instance', async () => {
		a.sendSyncReply('dk1', 'board:1', [1], 'some-other-instance');
		await settle();
		expect(rb.syncReplies).toEqual([]);
		expect(ra.syncReplies).toEqual([]);
	});

	it('stops delivering after destroy', async () => {
		b.destroy();
		a.relayUpdate('dk1', 'board:1', [1]);
		await settle();
		expect(rb.updates).toEqual([]);
	});
});

describe('createCrdtCluster per-topic persist lease', () => {
	let client;
	let a;
	let b;

	beforeEach(() => {
		client = mockRedisClient('leasetest:');
		a = createCrdtCluster(client);
		b = createCrdtCluster(client);
	});
	afterEach(() => {
		a.destroy();
		b.destroy();
	});

	it('grants the lease to one instance and denies the other (one writer per topic)', async () => {
		expect(await a.acquirePersist('board:1')).toBe(true); // first acquires
		expect(await b.acquirePersist('board:1')).toBe(false); // someone else holds it
		expect(await a.acquirePersist('board:1')).toBe(true); // holder renews
	});

	it('refuses an acquisition reply delayed beyond the lease deadline', async () => {
		let elapsed = 0;
		setRuntimeEnv({ clock: { monotonic: () => elapsed } });
		const set = client.redis.set.bind(client.redis);
		client.redis.set = async (...args) => {
			const reply = await set(...args);
			elapsed += 120_000;
			return reply;
		};
		try { expect(await a.acquirePersist('board:1')).toBe(false); }
		finally { resetRuntimeEnv(); }
	});

	it('reports a fresh lease only for a new acquisition, never a renewal or denial', async () => {
		expect(await a.acquirePersistDetailed('board:1')).toEqual({ acquired: true, fresh: true });
		expect(await b.acquirePersistDetailed('board:1')).toEqual({ acquired: false, fresh: false });
		expect(await a.acquirePersistDetailed('board:1')).toEqual({ acquired: true, fresh: false });
		await client.redis.del(client.key('crdt:persist:board:1'));
		expect(await b.acquirePersistDetailed('board:1')).toEqual({ acquired: true, fresh: true });
		a.destroy();
		expect(await a.acquirePersistDetailed('board:1')).toEqual({ acquired: false, fresh: false });
	});

	it('leaves the fresh flag pending through boolean acquisitions', async () => {
		expect(await a.acquirePersist('board:1')).toBe(true);
		expect(await a.acquirePersist('board:1')).toBe(true);
		expect(await a.acquirePersistDetailed('board:1')).toEqual({ acquired: true, fresh: true });
		expect(await a.acquirePersistDetailed('board:1')).toEqual({ acquired: true, fresh: false });
	});

	it('drops the pending fresh flag of a topic it stops holding after a rejected barrier', () => withLeaseClock(async () => {
		const c = createCrdtCluster(client, { persistLeaseMs: 900 });
		const held = new Set(['doc:f']);
		c.onMessage({ onSyncRequest: (declKey, topic, sv, from) => { if (held.has(topic)) c.sendSyncReply(declKey, topic, [1], from); } });
		const publish = client.redis.publish;
		try {
			await vi.advanceTimersByTimeAsync(0);
			c.relayUpdate('dk1', 'doc:f', [1]);
			await vi.advanceTimersByTimeAsync(0);
			// The fresh lease's sync request never gets confirmed: the barrier
			// rejects after the lease was taken, leaving the flag pending.
			client.redis.publish = function (channel, message) {
				if (message.includes('"k":"sreq"')) return new Promise(() => {});
				return publish.call(this, channel, message);
			};
			const rejected = expect(c.acquirePersistDetailed('doc:f')).rejects.toMatchObject({ code: 'CRDT_RELAY_PENDING' });
			// Let the 300 ms sync window elapse with the 900 ms lease still live.
			await vi.advanceTimersByTimeAsync(301);
			await rejected;
			client.redis.publish = publish;
			// The replica is gone; the next round finds nothing held and forgets
			// the topic, pending flag included. The lease itself is still ours.
			held.delete('doc:f');
			expect(await c.acquirePersistDetailed('doc:f')).toEqual({ acquired: true, fresh: false });
		} finally {
			client.redis.publish = publish;
			c.destroy();
		}
	}));

	it('leases are per-topic (one instance can hold different topics independently)', async () => {
		expect(await a.acquirePersist('board:1')).toBe(true);
		expect(await b.acquirePersist('board:2')).toBe(true); // a different topic, free
		expect(await b.acquirePersist('board:1')).toBe(false); // still held by a
	});

	it('a destroyed coordinator declines to write', async () => {
		a.destroy();
		expect(await a.acquirePersist('board:1')).toBe(false);
	});
});

describe('createCrdtCluster repair after a lost relay', () => {
	const TOPIC = 'doc:1';
	/** @type {any[]} */
	let instances;
	let client;
	let backend;

	const wait = (ms) => new Promise((r) => setTimeout(r, ms));
	async function until(fn, timeoutMs = 3000) {
		const start = Date.now();
		while (!(await fn())) {
			if (Date.now() - start > timeoutMs) throw new Error('condition not met within ' + timeoutMs + 'ms');
			await wait(5);
		}
	}
	function instance(options, schedule) {
		const inst = createDocInstance(client, backend, { persistLeaseMs: 600, ...options }, schedule);
		instances.push(inst);
		return inst;
	}
	/** Cut an instance's relay subscriber off the channel while `fn` runs. */
	async function deaf(inst, fn) {
		const channels = inst.subscribers[0]._subscribedChannels;
		const held = [...channels];
		channels.clear();
		try { await fn(); } finally { for (const ch of held) channels.add(ch); }
	}

	beforeEach(() => {
		client = mockRedisClient('crdtrepair:');
		backend = createBackend();
		instances = [];
	});
	afterEach(() => {
		for (const inst of instances) inst.destroy();
	});

	it('delivers an edit the open breaker refused once the breaker closes, so the persister stores both edits', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
		// a stores nothing during the test, so b is the sole persister.
		const a = instance({ breaker }, { debounceWait: 60000, debounceMaxWait: 60000 });
		const b = instance();
		await a.join(TOPIC);
		await b.join(TOPIC);
		await settle();
		expect(await b.crdt.acquirePersist(TOPIC)).toBe(true);

		breaker.failure(new Error('redis down'));
		a.edit(TOPIC, 'u1', 1); // relay refused by the open breaker
		b.edit(TOPIC, 'u2', 2);
		await settle();
		expect(b.items(TOPIC)).toEqual({ u2: 2 });

		breaker.reset();
		await until(() => 'u1' in b.items(TOPIC));
		await b.authority.persistNow(TOPIC);
		expect(itemsOf(backend.blob)).toEqual({ u1: 1, u2: 2 });
	});

	it('retries a relay Redis failed without any breaker until the peers have it', async () => {
		// A persistence attempt also initiates repair. Exercise the relay retry alone.
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const a = instance({}, quiet);
		const b = instance({}, quiet);
		await a.join(TOPIC);
		await b.join(TOPIC);
		await settle();
		const publish = client.redis.publish;
		let failures = 0;
		client.redis.publish = function (channel, message) {
			if (failures === 0 && message.includes(a.crdt.instanceId) && message.includes('"k":"u"')) {
				failures++;
				return Promise.reject(new Error('connection lost'));
			}
			return publish.call(this, channel, message);
		};
		a.edit(TOPIC, 'u1', 1);
		await settle();
		expect(failures).toBe(1);
		expect(b.items(TOPIC)).toEqual({});
		await until(() => 'u1' in b.items(TOPIC));
		await b.authority.persistNow(TOPIC);
		expect(itemsOf(backend.blob)).toEqual({ u1: 1 });
	});

	it('syncs a freshly acquired persist lease with the peers before the write is allowed', async () => {
		// Neither instance stores during the test, so only the lease decides.
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const a = instance({}, quiet);
		const b = instance({}, quiet);
		await a.join(TOPIC);
		await b.join(TOPIC);
		await settle();
		await deaf(b, async () => {
			a.edit(TOPIC, 'u1', 1);
			await settle();
		});
		expect(b.items(TOPIC)).toEqual({}); // b never received u1
		expect(await b.crdt.acquirePersist(TOPIC)).toBe(true); // fresh lease
		expect(b.items(TOPIC)).toEqual({ u1: 1 }); // merged before the write
		// A renewal with nothing to repair does not wait for a round.
		const started = Date.now();
		expect(await b.crdt.acquirePersist(TOPIC)).toBe(true);
		expect(Date.now() - started).toBeLessThan(100);
	});

	it('confirms it still owns a fresh lease after synchronizing the replica', async () => {
		const a = instance({}, { debounceWait: 60000, debounceMaxWait: 60000 });
		await a.join(TOPIC);
		await settle();
		const key = client.key('crdt:persist:' + TOPIC);
		const publish = client.redis.publish.bind(client.redis);
		client.redis.publish = async (channel, message) => {
			if (JSON.parse(message).k === 'sreq') await client.redis.set(key, 'replacement', 'PX', 60000);
			return publish(channel, message);
		};
		expect(await a.crdt.acquirePersistDetailed(TOPIC)).toEqual({ acquired: false, fresh: false });
		expect(await client.redis.get(key)).toBe('replacement');
	});

	it('moves no document bytes when a fresh lease finds the replicas converged', async () => {
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const all = [instance({}, quiet), instance({}, quiet), instance({}, quiet)];
		for (const inst of all) await inst.join(TOPIC);
		await settle();
		all[0].edit(TOPIC, 'big', 'x'.repeat(50000));
		await settle();
		const sent = [];
		const publish = client.redis.publish;
		client.redis.publish = function (channel, message) {
			sent.push(JSON.parse(message));
			return publish.call(this, channel, message);
		};
		let applied = 0;
		for (const inst of all) {
			const apply = inst.authority.applyUpdate.bind(inst.authority);
			inst.authority.applyUpdate = (topic, bytes) => { applied++; return apply(topic, bytes); };
		}
		expect(await all[1].crdt.acquirePersist(TOPIC)).toBe(true); // fresh lease
		expect(sent.map((env) => env.k).sort()).toEqual(['srep', 'srep', 'sreq']);
		expect(sent.filter((env) => (typeof env.b === 'string' || Array.isArray(env.b)) && env.b.length > 0)).toEqual([]);
		expect(applied).toBe(0);
	});

	it('resyncs every held topic when the subscriber restores its channel', async () => {
		const a = instance();
		const b = instance();
		await a.join(TOPIC);
		await b.join(TOPIC);
		await settle();
		await deaf(b, async () => {
			a.edit(TOPIC, 'u1', 1);
			await settle();
		});
		expect(b.items(TOPIC)).toEqual({});
		b.subscribers[0]._listeners.get(SUBSCRIBER_RESTORED)();
		await until(() => 'u1' in b.items(TOPIC));
	});

	it('repairs both replicas when the first restored subscriber cannot reach the other', async () => {
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const a = instance({}, quiet);
		const b = instance({}, quiet);
		await a.join(TOPIC);
		await b.join(TOPIC);
		await settle();
		await deaf(a, async () => {
			await deaf(b, async () => {
				a.edit(TOPIC, 'u1', 1);
				b.edit(TOPIC, 'u2', 2);
				await settle();
			});
			b.subscribers[0]._listeners.get(SUBSCRIBER_RESTORED)();
			await settle();
			expect(a.items(TOPIC)).toEqual({ u1: 1 });
			expect(b.items(TOPIC)).toEqual({ u2: 2 });
		});
		a.subscribers[0]._listeners.get(SUBSCRIBER_RESTORED)();
		await settle();
		expect(a.items(TOPIC)).toEqual({ u1: 1, u2: 2 });
		expect(b.items(TOPIC)).toEqual(a.items(TOPIC));
		expect(backend.writes).toEqual([]);
	});

	it('sends one final merged state to all three holders after their isolated edits', async () => {
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const holders = [instance({}, quiet), instance({}, quiet), instance({}, quiet)];
		const [a, b, c] = holders;
		for (const holder of holders) await holder.join(TOPIC);
		await settle();
		await deaf(a, () => deaf(b, () => deaf(c, async () => {
			a.edit(TOPIC, 'a', 1);
			b.edit(TOPIC, 'b', 2);
			c.edit(TOPIC, 'c', 3);
			await settle();
		})));
		expect(holders.map(holder => holder.items(TOPIC))).toEqual([{ a: 1 }, { b: 2 }, { c: 3 }]);

		const sends = vi.spyOn(client.redis, 'publish');
		a.subscribers[0]._listeners.get(SUBSCRIBER_RESTORED)();
		await settle();
		for (const holder of holders) expect(holder.items(TOPIC)).toEqual({ a: 1, b: 2, c: 3 });
		const updates = sends.mock.calls.map(([, raw]) => JSON.parse(raw)).filter(env => env.k === 'u');
		expect(updates).toHaveLength(1);
		expect(updates[0].v).toBe(2);
		expect(typeof updates[0].b).toBe('string');
		expect(itemsOf(Buffer.from(updates[0].b, 'base64'))).toEqual({ a: 1, b: 2, c: 3 });
		expect(backend.writes).toEqual([]);
	});

	it('converges when a peer resync reply arrives after the sync window closed', async () => {
		vi.useFakeTimers();
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const flushFake = async () => { for (let i = 0; i < 6; i++) await Promise.resolve(); };
		try {
			const a = instance({ persistLeaseMs: 600 }, quiet);
			const b = instance({ persistLeaseMs: 600 }, quiet);
			await a.join(TOPIC);
			await b.join(TOPIC);
			await vi.advanceTimersByTimeAsync(0);
			await flushFake();

			await deaf(a, async () => {
				await deaf(b, async () => {
					a.edit(TOPIC, 'u1', 1);
					b.edit(TOPIC, 'u2', 2);
					await flushFake();
				});
				b.subscribers[0]._listeners.get(SUBSCRIBER_RESTORED)();
				await vi.advanceTimersByTimeAsync(250);
				await flushFake();
				expect(a.items(TOPIC)).toEqual({ u1: 1 });
				expect(b.items(TOPIC)).toEqual({ u2: 2 });
			});

			// Hold b's resync reply until after a's sync window (200 ms) closes.
			const publish = client.redis.publish.bind(client.redis);
			let heldReply = null;
			const spy = vi.spyOn(client.redis, 'publish').mockImplementation((ch, raw) => {
				const env = JSON.parse(raw);
				if (env.k === 'srep' && env.i === b.crdt.instanceId && env.to === a.crdt.instanceId && heldReply === null) {
					heldReply = () => publish(ch, raw);
					return Promise.resolve(1);
				}
				return publish(ch, raw);
			});
			try {
				a.subscribers[0]._listeners.get(SUBSCRIBER_RESTORED)();
				await flushFake();
				expect(heldReply).not.toBeNull();
				// Close a's round before b's reply arrives.
				await vi.advanceTimersByTimeAsync(250);
				await flushFake();
				expect(a.items(TOPIC)).toEqual({ u1: 1 });
				expect(b.items(TOPIC)).toEqual({ u2: 2 });

				// Deliver b's late reply outside the closed round.
				await heldReply();
				await flushFake();
				expect(a.items(TOPIC)).toEqual({ u1: 1, u2: 2 });
				expect(b.items(TOPIC)).toEqual({ u2: 2 });

				// The retry round pushes the merged state so b receives u1 as well.
				await vi.advanceTimersByTimeAsync(1500);
				await flushFake();
				expect(a.items(TOPIC)).toEqual({ u1: 1, u2: 2 });
				expect(b.items(TOPIC)).toEqual({ u1: 1, u2: 2 });
			} finally { spy.mockRestore(); }
		} finally {
			vi.useRealTimers();
		}
	});

	it('converges when a failed resync reply is re-sent after the requester round ended', async () => {
		vi.useFakeTimers();
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const flushFake = async () => { for (let i = 0; i < 6; i++) await Promise.resolve(); };
		try {
			const a = instance({ persistLeaseMs: 600 }, quiet);
			const b = instance({ persistLeaseMs: 600 }, quiet);
			await a.join(TOPIC);
			await b.join(TOPIC);
			await vi.advanceTimersByTimeAsync(0);
			await flushFake();

			await deaf(a, async () => {
				await deaf(b, async () => {
					a.edit(TOPIC, 'u1', 1);
					b.edit(TOPIC, 'u2', 2);
					await flushFake();
				});
				b.subscribers[0]._listeners.get(SUBSCRIBER_RESTORED)();
				await vi.advanceTimersByTimeAsync(250);
				await flushFake();
				expect(a.items(TOPIC)).toEqual({ u1: 1 });
				expect(b.items(TOPIC)).toEqual({ u2: 2 });
			});

			// Fail b's first resync reply so b queues it in owed and re-sends it with the old round id.
			const publish = client.redis.publish.bind(client.redis);
			let failedOnce = false;
			const spy = vi.spyOn(client.redis, 'publish').mockImplementation((ch, raw) => {
				const env = JSON.parse(raw);
				if (!failedOnce && env.k === 'srep' && env.i === b.crdt.instanceId && env.to === a.crdt.instanceId) {
					failedOnce = true;
					return Promise.reject(new Error('transient reply publish failure'));
				}
				return publish(ch, raw);
			});
			try {
				a.subscribers[0]._listeners.get(SUBSCRIBER_RESTORED)();
				await flushFake();
				expect(failedOnce).toBe(true);
				// Close a's round while b's reply is still owed.
				await vi.advanceTimersByTimeAsync(250);
				await flushFake();
				expect(a.items(TOPIC)).toEqual({ u1: 1 });
				expect(b.items(TOPIC)).toEqual({ u2: 2 });

				// b's retry re-sends the owed reply with the old round id; a merges and schedules a push.
				await vi.advanceTimersByTimeAsync(1100);
				await flushFake();
				expect(a.items(TOPIC)).toEqual({ u1: 1, u2: 2 });

				// a's retry pushes the converged state so b converges too.
				await vi.advanceTimersByTimeAsync(1500);
				await flushFake();
				expect(a.items(TOPIC)).toEqual({ u1: 1, u2: 2 });
				expect(b.items(TOPIC)).toEqual({ u1: 1, u2: 2 });
			} finally { spy.mockRestore(); }
		} finally {
			vi.useRealTimers();
		}
	});

	it('bounds full-state retries when replies are slow and peers keep editing', async () => {
		vi.useFakeTimers();
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const a = instance({ persistLeaseMs: 900 }, quiet);
		const b = instance({ persistLeaseMs: 900 }, quiet);
		try {
			await a.join(TOPIC);
			await b.join(TOPIC);
			await vi.advanceTimersByTimeAsync(0);
			await deaf(a, () => deaf(b, async () => {
				a.edit(TOPIC, 'a', 1);
				b.edit(TOPIC, 'b', 2);
				await vi.advanceTimersByTimeAsync(0);
			}));

			const publish = client.redis.publish.bind(client.redis);
			let rounds = 0;
			let lateReplies = 0;
			const spy = vi.spyOn(client.redis, 'publish').mockImplementation((channel, message) => {
				const envelope = JSON.parse(message);
				if (envelope.k === 'sreq' && envelope.i === a.crdt.instanceId && envelope.c) rounds++;
				if (envelope.k === 'srep' && envelope.i === b.crdt.instanceId && envelope.to === a.crdt.instanceId && envelope.b.length > 0) {
					lateReplies++;
					setTimeout(() => publish(channel, message), 400);
					return Promise.resolve(2);
				}
				if (envelope.k === 'u') {
					setTimeout(() => publish(channel, message), 120);
					return Promise.resolve(2);
				}
				return publish(channel, message);
			});
			let index = 0;
			const edits = setInterval(() => {
				const peer = index % 2 === 0 ? a : b;
				peer.edit(TOPIC, 'edit-' + index, index);
				index++;
			}, 50);
			try {
				a.subscribers[0]._listeners.get(SUBSCRIBER_RESTORED)();
				await vi.advanceTimersByTimeAsync(8000);
				expect(rounds).toBe(2);
				expect(lateReplies).toBe(2);
			} finally {
				clearInterval(edits);
				await vi.advanceTimersByTimeAsync(400);
				spy.mockRestore();
			}
			expect(backend.writes).toEqual([]);
			expect(a.items(TOPIC)).toEqual(expect.objectContaining({ a: 1, b: 2, 'edit-159': 159 }));
			expect(a.items(TOPIC)).toEqual(b.items(TOPIC));
		} finally {
			vi.useRealTimers();
		}
	});

	it('shares new state from a late reply even when its sender already holds the full merge', async () => {
		vi.useFakeTimers();
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const a = instance({ persistLeaseMs: 900 }, quiet);
		const b = instance({ persistLeaseMs: 900 }, quiet);
		const c = instance({ persistLeaseMs: 900 }, quiet);
		try {
			for (const holder of [a, b, c]) await holder.join(TOPIC);
			await vi.advanceTimersByTimeAsync(0);
			const publish = client.redis.publish.bind(client.redis);
			let refuseInitial = true;
			let request, reply;
			const spy = vi.spyOn(client.redis, 'publish').mockImplementation((channel, message) => {
				const envelope = JSON.parse(message);
				if (refuseInitial && envelope.i === a.crdt.instanceId && envelope.k === 'u') {
					refuseInitial = false;
					return Promise.reject(new Error('initial update unavailable'));
				}
				if (!request && envelope.i === a.crdt.instanceId && envelope.k === 'sreq' && envelope.c) {
					request = () => publish(channel, message);
					return Promise.resolve(3);
				}
				if (!reply && envelope.i === b.crdt.instanceId && envelope.to === a.crdt.instanceId && envelope.k === 'srep') {
					reply = () => publish(channel, message);
					return Promise.resolve(3);
				}
				return publish(channel, message);
			});
			try {
				a.edit(TOPIC, 'a', 1);
				await vi.advanceTimersByTimeAsync(1000);
				expect(request).toBeTypeOf('function');
				for (const holder of [b, c]) expect(holder.items(TOPIC)).toEqual({ a: 1 });
				await deaf(a, () => deaf(c, async () => {
					b.edit(TOPIC, 'b', 2);
					await vi.advanceTimersByTimeAsync(0);
				}));
				await request();
				await vi.advanceTimersByTimeAsync(400);
				expect(reply).toBeTypeOf('function');
				expect(a.items(TOPIC)).toEqual({ a: 1 });
				await reply();
				await vi.advanceTimersByTimeAsync(1500);
				for (const holder of [a, b, c]) expect(holder.items(TOPIC)).toEqual({ a: 1, b: 2 });
			} finally { spy.mockRestore(); }
		} finally {
			vi.useRealTimers();
		}
	});

	it('converges when a late reply from round 1 arrives while round 2 is still open', async () => {
		vi.useFakeTimers();
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const flushFake = async () => { for (let i = 0; i < 8; i++) await Promise.resolve(); };
		try {
			// A 2000ms sync window lets the first retry fire while round 2 is still open.
			const a = instance({ persistLeaseMs: 6000 }, quiet);
			const b = instance({ persistLeaseMs: 6000 }, quiet);
			const c = instance({ persistLeaseMs: 6000 }, quiet);
			await a.join(TOPIC);
			await b.join(TOPIC);
			await c.join(TOPIC);
			await vi.advanceTimersByTimeAsync(0);
			await flushFake();

			await deaf(a, async () => {
				await deaf(b, async () => {
					await deaf(c, async () => {
						a.edit(TOPIC, 'u1', 1);
						c.edit(TOPIC, 'u1', 1);
						b.edit(TOPIC, 'u2', 2);
						await flushFake();
					});
				});
			});

			const publish = client.redis.publish.bind(client.redis);
			let heldReply = null;
			let bReplies = 0;
			const spy = vi.spyOn(client.redis, 'publish').mockImplementation((ch, raw) => {
				const env = JSON.parse(raw);
				if (env.k === 'srep' && env.i === b.crdt.instanceId && env.to === a.crdt.instanceId) {
					bReplies++;
					if (bReplies === 1) {
						heldReply = [ch, raw];
						return Promise.resolve(1);
					}
					if (bReplies === 2) {
						// Drop b's reply to round 2 so round 2 stays open until its 2000ms timeout.
						return Promise.resolve(1);
					}
				}
				return publish(ch, raw);
			});
			try {
				// Round 1 opens and times out after 2000ms without b's reply.
				a.subscribers[0]._listeners.get(SUBSCRIBER_RESTORED)();
				await flushFake();
				expect(heldReply).not.toBeNull();
				await vi.advanceTimersByTimeAsync(2050);
				await flushFake();
				expect(a.items(TOPIC)).toEqual({ u1: 1 });

				// Round 2 opens (2000ms window); while it is open, b's delayed round-1 reply arrives.
				a.subscribers[0]._listeners.get(SUBSCRIBER_RESTORED)();
				await flushFake();
				await publish(heldReply[0], heldReply[1]);
				await flushFake();
				expect(a.items(TOPIC)).toEqual({ u1: 1, u2: 2 });

				// First retry fires at +1000ms while round 2 is still open; round 2 closes at +2000ms
				// and must re-arm the retry so the merged state still reaches b and c.
				await vi.advanceTimersByTimeAsync(4000);
				await flushFake();
				expect(a.items(TOPIC)).toEqual({ u1: 1, u2: 2 });
				expect(b.items(TOPIC)).toEqual({ u1: 1, u2: 2 });
				expect(c.items(TOPIC)).toEqual({ u1: 1, u2: 2 });
			} finally { spy.mockRestore(); }
		} finally {
			vi.useRealTimers();
		}
	});

	it('keeps a replica holding edits the peers lack loaded until the relay delivered them', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
		const a = instance({ breaker });
		const b = instance();
		// b is the persister before a holds anything it could store.
		await b.join(TOPIC);
		expect(await b.crdt.acquirePersist(TOPIC)).toBe(true);
		await a.join(TOPIC);
		await settle();

		breaker.failure(new Error('redis down'));
		a.edit(TOPIC, 'u1', 1);
		a.authority.release(TOPIC); // last local subscriber leaves: final store
		await wait(100);
		expect(a.authority.has(TOPIC)).toBe(true); // not unloaded with u1 unrelayed
		await expect(a.crdt.acquirePersist(TOPIC)).rejects.toThrow();

		breaker.reset();
		await until(() => 'u1' in b.items(TOPIC));
		await until(() => !a.authority.has(TOPIC));
	});

	/** Hold every update `inst` publishes until the returned release() runs. */
	function holdUpdates(inst) {
		const publish = client.redis.publish;
		const held = [];
		client.redis.publish = function (channel, message) {
			if (message.includes(inst.crdt.instanceId) && message.includes('"k":"u"')) {
				return new Promise((resolve, reject) => held.push(() => publish.call(this, channel, message).then(resolve, reject)));
			}
			return publish.call(this, channel, message);
		};
		return {
			held,
			release() {
				client.redis.publish = publish;
				for (const send of held.splice(0)) send();
			}
		};
	}

	it('rejects a renewal when a local relay starts during the ownership check', async () => {
		const a = instance({}, { debounceWait: 60000, debounceMaxWait: 60000 });
		await a.join(TOPIC);
		await settle();
		expect(await a.crdt.acquirePersist(TOPIC)).toBe(true);
		const hold = holdUpdates(a);
		const set = client.redis.set.bind(client.redis);
		client.redis.set = async (...args) => {
			const result = await set(...args);
			a.edit(TOPIC, 'during-renewal', 1);
			return result;
		};
		try {
			await expect(a.crdt.acquirePersist(TOPIC)).rejects.toMatchObject({ code: 'CRDT_RELAY_PENDING' });
			expect(hold.held).toHaveLength(1);
		} finally {
			client.redis.set = set;
			hold.release();
		}
		await settle();
		expect(await a.crdt.acquirePersist(TOPIC)).toBe(true);
	});

	it('refuses persistence while Redis has not confirmed the relay of a local edit', async () => {
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const a = instance({}, quiet);
		const b = instance({}, quiet);
		await a.join(TOPIC);
		await b.join(TOPIC);
		await settle();
		expect(await a.crdt.acquirePersist(TOPIC)).toBe(true);
		const hold = holdUpdates(a);
		a.edit(TOPIC, 'u1', 1); // the publish hangs, like a command queued while offline
		await settle();
		expect(hold.held).toHaveLength(1);
		const started = Date.now();
		await expect(a.crdt.acquirePersist(TOPIC)).rejects.toMatchObject({ code: 'CRDT_RELAY_PENDING' });
		expect(Date.now() - started).toBeLessThan(1000); // bounded by the sync window
		hold.release();
		await until(() => 'u1' in b.items(TOPIC));
		expect(await a.crdt.acquirePersist(TOPIC)).toBe(true);
	});

	it('keeps a topic marked until Redis confirmed the resync that carries its lost edit', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const a = instance({ breaker }, quiet);
		const b = instance({}, quiet);
		await a.join(TOPIC);
		await b.join(TOPIC);
		await settle();
		breaker.failure(new Error('redis down'));
		a.edit(TOPIC, 'u1', 1); // refused: the topic is marked
		await settle();
		const hold = holdUpdates(a);
		breaker.reset(); // the resync pushes the full state, which hangs
		await settle();
		expect(hold.held).toHaveLength(1);
		await expect(a.crdt.acquirePersist(TOPIC)).rejects.toMatchObject({ code: 'CRDT_RELAY_PENDING' });
		expect(b.items(TOPIC)).toEqual({});
		hold.release();
		await until(() => 'u1' in b.items(TOPIC));
		expect(await a.crdt.acquirePersist(TOPIC)).toBe(true);
	});

	it('repairs a replica whose full state exceeds maxEnvelopeBytes', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const a = instance({ breaker, maxEnvelopeBytes: 8000 }, quiet);
		const b = instance({ maxEnvelopeBytes: 8000 }, quiet);
		await a.join(TOPIC);
		await b.join(TOPIC);
		await settle();
		a.edit(TOPIC, 'big', 'y'.repeat(4000)); // each edit fits one envelope
		b.edit(TOPIC, 'big2', 'z'.repeat(4000));
		await settle();
		breaker.failure(new Error('redis down'));
		a.edit(TOPIC, 'u1', 1);
		await settle();
		breaker.reset(); // the resync pushes a full state larger than the cap
		await until(() => 'u1' in b.items(TOPIC));
		expect(await a.crdt.acquirePersist(TOPIC)).toBe(true);
	});

	it('ends a lease sync round as soon as every peer answered, including peers that hold nothing', async () => {
		const a = instance({ persistLeaseMs: 30000 });
		const b = instance({ persistLeaseMs: 30000 });
		await a.join(TOPIC);
		// b holds nothing; it only answers with an empty reply.
		await settle();
		const started = Date.now();
		expect(await a.crdt.acquirePersist(TOPIC)).toBe(true);
		expect(Date.now() - started).toBeLessThan(2000); // the window is 10s
	});

	it('waits at most a third of the lease for a peer that never answers', async () => {
		const a = instance({ persistLeaseMs: 600 });
		await a.join(TOPIC);
		await settle();
		// A subscriber on the channel that never answers, like a peer that died.
		const silent = client.duplicate();
		await silent.subscribe(client.key('crdt:events'));
		const started = Date.now();
		expect(await a.crdt.acquirePersist(TOPIC)).toBe(true);
		const took = Date.now() - started;
		expect(took).toBeGreaterThanOrEqual(150);
		expect(took).toBeLessThan(1000);
	});

	it('keeps persisting when only a sync reply was refused, and answers the requester again once the relay recovers', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const b = instance({ breaker }, quiet);
		await b.join(TOPIC);
		await settle();
		b.edit(TOPIC, 'k', 1);
		await settle();
		expect(await b.crdt.acquirePersist(TOPIC)).toBe(true);

		breaker.failure(new Error('redis down'));
		const a = instance({}, quiet);
		await a.join(TOPIC); // b's cold-join reply is refused
		await settle();
		expect(a.items(TOPIC)).toEqual({});
		// No local edit of b's is missing anywhere, so its writes go on.
		expect(await b.crdt.acquirePersist(TOPIC)).toBe(true);

		breaker.reset();
		await until(() => 'k' in a.items(TOPIC));
	});

	it('hands the breaker probe back when a resync finds a topic no longer held', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const a = instance({ breaker }, quiet);
		const b = instance({}, quiet);
		await a.join(TOPIC);
		await b.join(TOPIC);
		await settle();
		breaker.failure(new Error('redis down'));
		await a.join('doc:gone'); // its cold-join request is refused
		await settle();
		a.authority.release('doc:gone');
		await wait(300); // the probing breaker resyncs doc:gone, which a no longer holds
		expect(breaker.state).toBe('probing');
		a.edit(TOPIC, 'after', 1);
		await until(() => 'after' in b.items(TOPIC));
		expect(breaker.state).toBe('healthy');
	});

	it('reports one failure to the breaker for a resync round whose publishes both fail', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 2, resetTimeout: 60000 });
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const a = instance({ breaker }, quiet);
		const b = instance({}, quiet);
		await a.join(TOPIC);
		await b.join(TOPIC);
		await settle();
		breaker.failure(new Error('redis down'));
		breaker.failure(new Error('redis down'));
		a.edit(TOPIC, 'u1', 1); // refused: the round pushes the state and asks the peers
		await settle();
		const publish = client.redis.publish;
		let failed = 0;
		client.redis.publish = function (channel, message) {
			if (message.includes(a.crdt.instanceId)) {
				failed++;
				return Promise.reject(new Error('connection lost'));
			}
			return publish.call(this, channel, message);
		};
		breaker.reset();
		await settle();
		client.redis.publish = publish;
		expect(failed).toBe(2);
		expect(breaker.failures).toBe(1);
		expect(breaker.state).toBe('healthy');
	});

	it('refuses the first write of a lease whose sync round the breaker refused, until a round reaches the peers', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const b = instance({}, quiet);
		await b.join(TOPIC);
		await settle();
		b.edit(TOPIC, 'onlyb', 1);
		await settle();
		const a = instance({ breaker }, quiet);
		breaker.failure(new Error('redis down'));
		await a.join(TOPIC); // the cold-join request is refused
		await settle();
		await expect(a.crdt.acquirePersist(TOPIC)).rejects.toMatchObject({ code: 'CRDT_RELAY_PENDING' });
		expect(a.items(TOPIC)).toEqual({});
		breaker.reset();
		await until(() => 'onlyb' in a.items(TOPIC));
		expect(await a.crdt.acquirePersist(TOPIC)).toBe(true);
	});

	it('refuses the first write of a fresh lease while a local edit made during its sync round is unconfirmed', async () => {
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const a = instance({}, quiet);
		await a.join(TOPIC);
		await settle();
		// A peer that never answers keeps the round open for the whole window.
		const silent = client.duplicate();
		await silent.subscribe(client.key('crdt:events'));
		const pending = a.crdt.acquirePersist(TOPIC);
		await wait(50);
		const hold = holdUpdates(a);
		a.edit(TOPIC, 'u1', 1);
		await expect(pending).rejects.toMatchObject({ code: 'CRDT_RELAY_PENDING' });
		expect(hold.held).toHaveLength(1);
		hold.release();
	});

	it('refuses the first write of a fresh lease whose sync request Redis has not confirmed', () => withLeaseClock(async () => {
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const a = instance({}, quiet);
		const b = instance({}, quiet);
		await a.join(TOPIC);
		await b.join(TOPIC);
		await vi.advanceTimersByTimeAsync(0);
		const publish = client.redis.publish;
		const held = [];
		client.redis.publish = function (channel, message) {
			if (message.includes(a.crdt.instanceId) && message.includes('"k":"sreq"')) {
				return new Promise((resolve, reject) => held.push(() => publish.call(this, channel, message).then(resolve, reject)));
			}
			return publish.call(this, channel, message);
		};
		const refuseUnconfirmed = async () => {
			const refusal = expect(a.crdt.acquirePersist(TOPIC)).rejects.toMatchObject({ code: 'CRDT_RELAY_PENDING' });
			await vi.advanceTimersByTimeAsync(200); // a third of the 600 ms lease
			await refusal;
		};
		await refuseUnconfirmed();
		expect(held).toHaveLength(1);
		// Renewing the lease it now holds does not skip the sync either.
		await refuseUnconfirmed();
		expect(held).toHaveLength(2);
		client.redis.publish = publish;
		for (const send of held.splice(0)) send();
		await vi.advanceTimersByTimeAsync(0);
		// The first two attempts acquired the lease but rejected their barrier,
		// so this renewal is still the first successful result: the caller must
		// merge the stored snapshot now, not skip that step as an ordinary renew.
		expect(await a.crdt.acquirePersistDetailed(TOPIC)).toEqual({ acquired: true, fresh: true });
		expect(await a.crdt.acquirePersistDetailed(TOPIC)).toEqual({ acquired: true, fresh: false });
	}));
});

describe('createCrdtCluster relay retry', () => {
	it('re-sends the full state of a topic whose relay failed, on a backoff with no other signal', async () => {
		const client = mockRedisClient('crdtretry:');
		const a = createCrdtCluster(client);
		const b = createCrdtCluster(client);
		const received = [];
		// a's replica holds [7, 7]; b records what reaches it.
		a.onMessage({ onSyncRequest: (declKey, topic, sv, from) => a.sendSyncReply(declKey, topic, [7, 7], from) });
		b.onMessage({ onUpdate: (declKey, topic, bytes) => received.push(bytes) });
		await settle();
		const publish = client.redis.publish;
		let failed = false;
		client.redis.publish = function (channel, message) {
			if (!failed) {
				failed = true;
				return Promise.reject(new Error('connection lost'));
			}
			return publish.call(this, channel, message);
		};
		try {
			a.relayUpdate('dk1', 'board:1', [7]);
			await settle();
			expect(received).toEqual([]);
			await new Promise((r) => setTimeout(r, 1300));
			expect(received).toEqual([new Uint8Array([7, 7])]);
		} finally {
			a.destroy();
			b.destroy();
		}
	});
});

describe('createCrdtCluster breaker reporting', () => {
	it('reports a relay admitted as the breaker probe, so a working relay closes the breaker', async () => {
		const client = mockRedisClient('crdtprobe:');
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
		const a = createCrdtCluster(client, { breaker });
		try {
			breaker.failure(new Error('redis down'));
			await new Promise((r) => setTimeout(r, 40));
			expect(breaker.state).toBe('probing');
			a.relayUpdate('dk1', 'board:1', [1]);
			await settle();
			expect(breaker.state).toBe('healthy');
		} finally {
			a.destroy();
		}
	});
});

describe('createCrdtCluster subscriber recovery', () => {
	it('re-subscribes after a refused subscribe without waiting for traffic, then resyncs the held topics', async () => {
		const client = mockRedisClient('crdtresub:');
		const b = createCrdtCluster(client);
		b.onMessage({ onSyncRequest: () => {} });
		const requests = [];
		const publish = client.redis.publish;
		client.redis.publish = function (channel, message) {
			const env = JSON.parse(message);
			if (env.k === 'sreq') requests.push({ topic: env.t, from: env.i });
			return publish.call(this, channel, message);
		};
		const recording = Object.create(client);
		let opened = 0;
		recording.duplicate = (...args) => {
			const conn = client.duplicate(...args);
			if (opened++ === 0) conn.subscribe = () => Promise.reject(new Error('NOPERM'));
			return conn;
		};
		const a = createCrdtCluster(recording, { onError: () => {} });
		a.onMessage({ onSyncRequest: (declKey, topic, sv, from) => a.sendSyncReply(declKey, topic, [3], from) });
		try {
			a.requestSync('dk1', 'board:1', []); // cold join while the subscribe is refused
			await settle();
			expect(requests.filter((r) => r.from === a.instanceId)).toHaveLength(1);
			await new Promise((r) => setTimeout(r, 1300));
			expect(opened).toBe(2);
			// The fresh subscriber missed the cold-join reply, so a resync asks again.
			expect(requests.filter((r) => r.from === a.instanceId)).toHaveLength(2);
		} finally {
			a.destroy();
			b.destroy();
		}
	});
});

describe('createCrdtCluster recovery cost', () => {
	const wait = (ms) => new Promise((r) => setTimeout(r, ms));

	it('stops a recovery at the first round the probing breaker refuses, before reading another replica', async () => {
		const client = mockRedisClient('crdtburst:');
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 30 });
		const a = createCrdtCluster(client, { breaker });
		let reads = 0;
		a.onMessage({
			onSyncRequest: (declKey, topic, sv, from) => {
				if (from.startsWith('local:')) reads++;
				a.sendSyncReply(declKey, topic, [1], from);
			}
		});
		try {
			await settle();
			breaker.failure(new Error('redis down'));
			for (let i = 0; i < 20; i++) a.relayUpdate('dk1', 'doc:' + i, [i + 1]); // refused: 20 topics marked
			client.redis.publish = () => new Promise(() => {}); // the probe never answers
			await wait(100);
			expect(breaker.state).toBe('probing');
			// One round took the probe; the rest wait instead of each encoding
			// its replica only to be refused.
			expect(reads).toBe(1);
		} finally {
			a.destroy();
		}
	});

	it('sweeps the remembered topics a bounded slice per event-loop turn', async () => {
		const client = mockRedisClient('crdtsweep:');
		const a = createCrdtCluster(client);
		let reads = 0;
		a.onMessage({
			onSyncRequest: (declKey, topic, sv, from) => {
				if (!from.startsWith('local:')) return;
				reads++;
				a.sendSyncReply(declKey, topic, [1], from);
			}
		});
		try {
			for (let i = 0; i <= 1024; i++) a.requestSync('dk1', 'doc:' + i, []); // one past the sweep threshold
			await new Promise((r) => setImmediate(r));
			expect(reads).toBeGreaterThan(0);
			expect(reads).toBeLessThanOrEqual(64);
			for (let turn = 0; turn < 40 && reads < 1025; turn++) await new Promise((r) => setImmediate(r));
			expect(reads).toBe(1025);
		} finally {
			a.destroy();
		}
	});
});

describe('createCrdtCluster envelopes over maxEnvelopeBytes', () => {
	const bytesOf = (n) => Array.from({ length: n }, (_, i) => (i * 7) % 256);

	it('carries an update larger than maxEnvelopeBytes to the peers in parts that each fit', async () => {
		const client = mockRedisClient('crdtparts:');
		const a = createCrdtCluster(client, { maxEnvelopeBytes: 2000 });
		const b = createCrdtCluster(client, { maxEnvelopeBytes: 2000 });
		const rb = recorder();
		b.onMessage(rb.handlers);
		a.onMessage({});
		await settle();
		const sizes = [];
		const publish = client.redis.publish;
		client.redis.publish = function (channel, message) {
			sizes.push(Buffer.byteLength(message));
			return publish.call(this, channel, message);
		};
		try {
			const bytes = bytesOf(3000);
			a.relayUpdate('dk1', 'board:1', bytes);
			await settle();
			expect(rb.updates).toEqual([{ declKey: 'dk1', topic: 'board:1', bytes: new Uint8Array(bytes) }]);
			expect(sizes.length).toBeGreaterThan(1);
			for (const size of sizes) expect(size).toBeLessThanOrEqual(2000);
		} finally {
			a.destroy();
			b.destroy();
		}
	});

	it('rebuilds an envelope whose parts arrive out of order', async () => {
		const client = mockRedisClient('crdtpartorder:');
		const a = createCrdtCluster(client, { maxEnvelopeBytes: 1000 });
		const b = createCrdtCluster(client, { maxEnvelopeBytes: 1000 });
		const rb = recorder();
		b.onMessage(rb.handlers);
		a.onMessage({});
		await settle();
		const publish = client.redis.publish;
		const captured = [];
		client.redis.publish = async (channel, message) => { captured.push([channel, message]); return 1; };
		try {
			const bytes = bytesOf(2000);
			a.relayUpdate('dk1', 'board:1', bytes);
			await settle();
			client.redis.publish = publish;
			expect(captured.length).toBeGreaterThan(2);
			for (const [channel, message] of captured.reverse()) await client.redis.publish(channel, message);
			expect(rb.updates).toEqual([{ declKey: 'dk1', topic: 'board:1', bytes: new Uint8Array(bytes) }]);
		} finally {
			a.destroy();
			b.destroy();
		}
	});

	it('drops a partly received envelope once its parts stop arriving', async () => {
		const client = mockRedisClient('crdtpartexpiry:');
		const b = createCrdtCluster(client);
		const rb = recorder();
		b.onMessage(rb.handlers);
		await settle();
		const channel = client.key('crdt:events');
		const data = Buffer.from([1, 2, 3, 4, 5, 6]).toString('base64');
		const part = (n, extra, p = 'p1') => JSON.stringify({ v: 2, i: 'peer', k: 'part', d: 'dk1', t: 'board:1', p, n, of: 2, x: n === 0 ? data.slice(0, 4) : data.slice(4), ...extra });
		vi.useFakeTimers();
		try {
			await client.redis.publish(channel, part(0, { e: { v: 2, k: 'u' } }));
			vi.advanceTimersByTime(30001);
			await client.redis.publish(channel, part(1));
			expect(rb.updates).toEqual([]); // the first part expired
			// The late part does not start an assembly of its own.
			await client.redis.publish(channel, part(0, { e: { v: 2, k: 'u' } }));
			expect(rb.updates).toEqual([]);
			await client.redis.publish(channel, part(0, { e: { v: 2, k: 'u' } }, 'p2'));
			await client.redis.publish(channel, part(1, {}, 'p2'));
			expect(rb.updates).toEqual([{ declKey: 'dk1', topic: 'board:1', bytes: new Uint8Array([1, 2, 3, 4, 5, 6]) }]);
		} finally {
			vi.useRealTimers();
			b.destroy();
		}
	});
});

describe('createCrdtCluster topics the relay cannot carry', () => {
	it('resyncs the other topics when one topic cannot be relayed at any size, and reports that one', async () => {
		const client = mockRedisClient('crdtoversize:');
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
		const errors = [];
		const a = createCrdtCluster(client, { breaker, maxEnvelopeBytes: 400, onError: (err) => errors.push(err) });
		const b = createCrdtCluster(client, { maxEnvelopeBytes: 400 });
		const rb = recorder();
		b.onMessage(rb.handlers);
		// Too long a name leaves no room for any part of its envelope.
		const huge = 'doc:' + 'h'.repeat(300);
		const state = { [huge]: Array.from({ length: 50 }, (_, i) => i), 'doc:small': [9, 9] };
		a.onMessage({
			onSyncRequest: (declKey, topic, sv, from) => {
				if (from.startsWith('local:') && state[topic]) a.sendSyncReply(declKey, topic, state[topic], from);
			}
		});
		try {
			await settle();
			breaker.failure(new Error('redis down'));
			a.relayUpdate('dk1', huge, state[huge]); // cannot be carried: marked first
			a.relayUpdate('dk1', 'doc:small', [9]); // refused: marked
			await settle();
			breaker.reset();
			await settle();
			expect(rb.updates).toEqual([{ declKey: 'dk1', topic: 'doc:small', bytes: new Uint8Array([9, 9]) }]);
			expect(errors.length).toBeGreaterThan(0);
			expect(errors.every((err) => err.code === 'RELAY_ENVELOPE_TOO_LARGE')).toBe(true);
		} finally {
			a.destroy();
			b.destroy();
		}
	});
});

describe('createCrdtCluster states past the part limit', () => {
	// More bytes than parts can carry: 48 MiB of base64 holds 37748736.
	const SIZE = 38000000;
	let bigA;
	let bigB;
	beforeEach(() => {
		bigA ??= new Uint8Array(SIZE).fill(7);
		if (!bigB) { bigB = bigA.slice(); bigB[0] = 8; }
	});
	afterAll(() => { bigA = null; bigB = null; });

	/** A coordinator whose replica of every topic is `state`. */
	function holder(client, state, errors) {
		const c = createCrdtCluster(client, { persistLeaseMs: 900, onError: (err) => errors.push(err) });
		c.onMessage({ onSyncRequest: (declKey, topic, sv, from) => c.sendSyncReply(declKey, topic, state, from) });
		return c;
	}
	const rejection = (p) => p.then(() => null, (err) => [err.code, err.cause?.code]);

	it('persists a state the relay cannot carry when no other instance holds the document', async () => {
		const client = mockRedisClient('crdtlone:');
		const errors = [];
		const a = holder(client, bigA, errors);
		try {
			await settle();
			a.relayUpdate('dk1', 'doc:big', bigA);
			await settle();
			expect(await a.acquirePersist('doc:big')).toBe(true);
			expect(await a.acquirePersist('doc:big')).toBe(true);
			expect(errors.map((err) => err.code)).toEqual(['RELAY_ENVELOPE_TOO_LARGE']);
		} finally {
			a.destroy();
		}
	}, 60000);

	it('lets neither of two instances persist when both hold different states the relay cannot carry', async () => {
		const client = mockRedisClient('crdtbothbig:');
		const aErrors = [];
		const bErrors = [];
		const a = holder(client, bigA, aErrors);
		const b = holder(client, bigB, bErrors);
		try {
			await settle();
			a.relayUpdate('dk1', 'doc:big', bigA);
			b.relayUpdate('dk1', 'doc:big', bigB);
			await settle();
			// Both rounds start at once.
			const results = await Promise.all([rejection(a.acquirePersist('doc:big')), rejection(b.acquirePersist('doc:big'))]);
			expect(results).toEqual([['CRDT_RELAY_PENDING', 'RELAY_ENVELOPE_TOO_LARGE'], ['CRDT_RELAY_PENDING', 'RELAY_ENVELOPE_TOO_LARGE']]);
			expect(await rejection(a.acquirePersist('doc:big'))).toEqual(['CRDT_RELAY_PENDING', 'RELAY_ENVELOPE_TOO_LARGE']);
			expect(await rejection(b.acquirePersist('doc:big'))).toEqual(['CRDT_RELAY_PENDING', 'RELAY_ENVELOPE_TOO_LARGE']);
			expect(aErrors).toHaveLength(1);
			expect(bErrors).toHaveLength(1);
		} finally {
			a.destroy();
			b.destroy();
		}
	}, 60000);

	it('stops persisting a state the relay cannot carry once a peer answers with a different one', async () => {
		const client = mockRedisClient('crdtbigvsmall:');
		const errors = [];
		const a = holder(client, bigA, errors);
		const b = holder(client, [1, 2, 3], []);
		try {
			await settle();
			b.relayUpdate('dk1', 'doc:big', [1, 2, 3]);
			a.relayUpdate('dk1', 'doc:big', bigA);
			await settle();
			expect(await rejection(a.acquirePersist('doc:big'))).toEqual(['CRDT_RELAY_PENDING', 'RELAY_ENVELOPE_TOO_LARGE']);
			expect(errors).toHaveLength(1);
		} finally {
			a.destroy();
			b.destroy();
		}
	}, 60000);

	it('waits for a counted receiver when its own subscriber no longer receives the channel', async () => {
		const client = mockRedisClient('crdtselfcount:');
		const subs = [];
		const recording = Object.create(client);
		recording.duplicate = (...args) => {
			const sub = client.duplicate(...args);
			subs.push(sub);
			return sub;
		};
		const a = createCrdtCluster(recording, { persistLeaseMs: 900, onError: () => {} });
		a.onMessage({ onSyncRequest: (declKey, topic, sv, from) => a.sendSyncReply(declKey, topic, bigA, from) });
		// A receiver that never answers, so the round cannot know it holds nothing.
		const silent = client.duplicate();
		try {
			await settle();
			await silent.subscribe(client.key('crdt:events'));
			a.relayUpdate('dk1', 'doc:big', bigA);
			await settle();
			// The subscriber dropped off the channel before reporting it.
			subs[0]._subscribedChannels.clear();
			expect(await rejection(a.acquirePersist('doc:big'))).toEqual(['CRDT_RELAY_PENDING', 'RELAY_ENVELOPE_TOO_LARGE']);
		} finally {
			a.destroy();
			silent.disconnect?.();
		}
	}, 60000);
});

describe('createCrdtCluster states past the part limit on a Redis Cluster', () => {
	let big;
	beforeEach(() => { big ??= new Uint8Array(38000000).fill(7); });
	afterAll(() => { big = null; });

	/** A lone holder on a client whose nodes answer PUBSUB NUMSUB through `numsub`. */
	function clusterHolder(prefix, numsub, options = {}) {
		const client = mockRedisClient(prefix);
		const asked = [];
		client.redis.nodes = (role) => {
			asked.push(role);
			return numsub.map((answer) => ({
				call: async (...args) => {
					expect(args).toEqual(['PUBSUB', 'NUMSUB', client.key('crdt:events')]);
					return answer();
				}
			}));
		};
		const errors = [];
		const a = createCrdtCluster(client, { persistLeaseMs: 900, onError: (err) => errors.push(err), ...options });
		a.onMessage({ onSyncRequest: (declKey, topic, sv, from) => a.sendSyncReply(declKey, topic, big, from) });
		return { a, client, asked, errors, channel: client.key('crdt:events') };
	}
	const rejection = (p) => p.then(() => null, (err) => [err.code, err.cause?.code]);

	it('persists a lone holder\'s state the relay cannot carry when the nodes count only its own subscriber', async () => {
		let ch;
		const { a, asked, errors, channel } = clusterHolder('crdtclusterlone:', [() => [ch, 1], () => [ch, 0], () => [ch, 0]]);
		ch = channel;
		try {
			await settle();
			a.relayUpdate('dk1', 'doc:big', big);
			await settle();
			expect(await a.acquirePersist('doc:big')).toBe(true);
			expect(asked.every((role) => role === 'all')).toBe(true);
			expect(errors.map((err) => err.code)).toEqual(['RELAY_ENVELOPE_TOO_LARGE']);
		} finally {
			a.destroy();
		}
	}, 60000);

	it('sends no request while the count before it is unknown, and asks again once the nodes answer', async () => {
		const outcomes = [];
		const breaker = { state: 'healthy', guard() {}, success() { outcomes.push('success'); }, failure() { outcomes.push('failure'); } };
		let ch;
		let down = true;
		const count = () => {
			if (down) throw new Error('node down');
			return [ch, 1];
		};
		const { a, client, channel } = clusterHolder('crdtclusterfirst:', [count], { breaker });
		ch = channel;
		const requests = [];
		const publish = client.redis.publish;
		client.redis.publish = function (target, message) {
			const env = JSON.parse(message);
			if (env.i === a.instanceId && env.k === 'sreq') requests.push(env);
			return publish.call(this, target, message);
		};
		try {
			await settle();
			a.relayUpdate('dk1', 'doc:big', big);
			await settle();
			expect(await rejection(a.acquirePersist('doc:big'))).toEqual(['CRDT_RELAY_PENDING', 'RELAY_ENVELOPE_TOO_LARGE']);
			await settle();
			expect(requests).toEqual([]);
			// The admission went back unused: the breaker saw no outcome.
			expect(outcomes).toEqual([]);
			down = false;
			expect(await a.acquirePersist('doc:big')).toBe(true);
			expect(requests.map((r) => r.a)).toEqual([1]);
			expect(outcomes).toEqual(['success']);
		} finally {
			client.redis.publish = publish;
			a.destroy();
		}
	}, 60000);

	it('ends a round whose count never answers by the sync window, with one breaker outcome', async () => {
		const outcomes = [];
		const breaker = { state: 'healthy', guard() {}, success() { outcomes.push('success'); }, failure() { outcomes.push('failure'); } };
		let ch;
		let calls = 0;
		// The count before the request answers; the one after it never does.
		const { a, channel } = clusterHolder('crdtclusterhang:', [() => (++calls === 1 ? [ch, 1] : new Promise(() => {}))], { breaker });
		ch = channel;
		try {
			await settle();
			a.relayUpdate('dk1', 'doc:big', big);
			await settle();
			const started = Date.now();
			expect(await rejection(a.acquirePersist('doc:big'))).toEqual(['CRDT_RELAY_PENDING', 'RELAY_ENVELOPE_TOO_LARGE']);
			expect(Date.now() - started).toBeLessThan(2000);
			await new Promise((r) => setTimeout(r, 400)); // past the count's own deadline
			expect(outcomes).toEqual(['success']);
		} finally {
			a.destroy();
		}
	}, 60000);

	it('keeps rejecting, retryably, while a node cannot be counted or counts a subscriber that does not answer', async () => {
		let ch;
		let mode = 'fail';
		const second = () => {
			if (mode === 'fail') throw new Error('node down');
			return [ch, mode === 'extra' ? 1 : 0];
		};
		const { a, channel } = clusterHolder('crdtclusterunknown:', [() => [ch, 1], second]);
		ch = channel;
		try {
			await settle();
			a.relayUpdate('dk1', 'doc:big', big);
			await settle();
			expect(await rejection(a.acquirePersist('doc:big'))).toEqual(['CRDT_RELAY_PENDING', 'RELAY_ENVELOPE_TOO_LARGE']);
			mode = 'extra';
			expect(await rejection(a.acquirePersist('doc:big'))).toEqual(['CRDT_RELAY_PENDING', 'RELAY_ENVELOPE_TOO_LARGE']);
			mode = 'none';
			expect(await a.acquirePersist('doc:big')).toBe(true);
		} finally {
			a.destroy();
		}
	}, 60000);
});

describe('createCrdtCluster peer reports of a state too large to send', () => {
	const forged = (client, to, fields) => client.redis.publish(client.key('crdt:events'),
		JSON.stringify({ v: 2, i: 'ffffffffffffffff', k: 'srep', d: 'dk1', t: 'doc:1', b: '', to, o: 1, ...fields }));

	function single(client) {
		const a = createCrdtCluster(client, { persistLeaseMs: 600 });
		a.onMessage({ onSyncRequest: (declKey, topic, sv, from) => { if (from.startsWith('local:')) a.sendSyncReply(declKey, topic, [1], from); } });
		return a;
	}

	it('ignores one for another declaration of the topic', async () => {
		const client = mockRedisClient('crdtflagdecl:');
		const a = single(client);
		try {
			await settle();
			a.requestSync('dk1', 'doc:1', []); // a cold join awaiting replies
			await settle();
			await forged(client, a.instanceId, { d: 'x' });
			expect(await a.acquirePersist('doc:1')).toBe(true);
		} finally {
			a.destroy();
		}
	});

	it('ignores one that answers no request this instance has outstanding', async () => {
		const client = mockRedisClient('crdtflagunsolicited:');
		const a = single(client);
		try {
			await settle();
			a.relayUpdate('dk1', 'doc:1', [1]); // held, never asked about
			await settle();
			await forged(client, a.instanceId, {});
			await forged(client, a.instanceId, { c: 'abcdefabcdef' });
			expect(await a.acquirePersist('doc:1')).toBe(true);
		} finally {
			a.destroy();
		}
	});
});

describe('createCrdtCluster documents past the relay limit', () => {
	it('refuses to persist a topic the relay can never carry, reports it once and stops retrying it', async () => {
		const client = mockRedisClient('crdtnever:');
		const errors = [];
		const a = createCrdtCluster(client, { maxEnvelopeBytes: 400, persistLeaseMs: 600, onError: (err) => errors.push(err) });
		const huge = 'doc:' + 'h'.repeat(300);
		let reads = 0;
		a.onMessage({
			onSyncRequest: (declKey, topic, sv, from) => {
				if (!from.startsWith('local:')) return;
				reads++;
				a.sendSyncReply(declKey, topic, [1, 2, 3], from);
			}
		});
		try {
			await settle();
			a.relayUpdate('dk1', huge, [1, 2, 3]);
			await settle();
			for (let k = 0; k < 4; k++) {
				const err = await a.acquirePersist(huge).then(() => null, (e) => e);
				expect(err?.code).toBe('CRDT_RELAY_PENDING');
				expect(err.cause.code).toBe('RELAY_ENVELOPE_TOO_LARGE');
			}
			await new Promise((r) => setTimeout(r, 1300)); // past the first retry
			expect(errors).toHaveLength(1);
			expect(errors[0].code).toBe('RELAY_ENVELOPE_TOO_LARGE');
			expect(reads).toBeLessThanOrEqual(1);
		} finally {
			a.destroy();
		}
	});

	it('keeps each replica and its edits when the relay can carry nothing for the topic, and stores neither', async () => {
		const client = mockRedisClient('crdtnolost:');
		const backend = createBackend();
		const T = 'doc:' + 'h'.repeat(420);
		const opts = { maxEnvelopeBytes: 400, persistLeaseMs: 200, onError: () => {} };
		const a = createDocInstance(client, backend, opts);
		const b = createDocInstance(client, backend, opts);
		const wait = (ms) => new Promise((r) => setTimeout(r, ms));
		try {
			await a.join(T);
			await b.join(T);
			await settle();
			a.edit(T, 'fromA', 1);
			await wait(400);
			b.edit(T, 'fromB', 2);
			await wait(400);
			// Each snapshot would hold one instance's edit and erase the other's.
			expect(backend.writes).toEqual([]);
			expect(a.items(T)).toEqual({ fromA: 1 });
			expect(b.items(T)).toEqual({ fromB: 2 });
		} finally {
			a.destroy();
			b.destroy();
		}
	});

	it('stops persisting on both sides when a sync reply is too large for the relay', async () => {
		const client = mockRedisClient('crdtbigreply:');
		const aErrors = [];
		const bErrors = [];
		const a = createCrdtCluster(client, { maxEnvelopeBytes: 400, persistLeaseMs: 600, onError: (err) => aErrors.push(err) });
		const b = createCrdtCluster(client, { maxEnvelopeBytes: 400, persistLeaseMs: 600, onError: (err) => bErrors.push(err) });
		// Room for a request and an empty reply, none for a part header.
		const topic = 'doc:' + 'r'.repeat(250);
		const stateA = Array.from({ length: 300 }, (_, i) => i % 256);
		a.onMessage({ onSyncRequest: (declKey, t, sv, from) => a.sendSyncReply(declKey, t, stateA, from) });
		b.onMessage({ onSyncRequest: (declKey, t, sv, from) => { if (from.startsWith('local:')) b.sendSyncReply(declKey, t, [1], from); } });
		try {
			await settle();
			a.relayUpdate('dk1', topic, [1, 2, 3]); // fits: a holds the topic
			await settle();
			b.requestSync('dk1', topic, []);
			await settle();
			for (const [side, errors] of [[a, aErrors], [b, bErrors]]) {
				const err = await side.acquirePersist(topic).then(() => null, (e) => e);
				expect(err?.code).toBe('CRDT_RELAY_PENDING');
				expect(err.cause.code).toBe('RELAY_ENVELOPE_TOO_LARGE');
				expect(errors.map((e) => e.code)).toEqual(['RELAY_ENVELOPE_TOO_LARGE']);
			}
		} finally {
			a.destroy();
			b.destroy();
		}
	});

	it('repairs a cold join whose state vector is too large for a request through a resync round', async () => {
		const TOPIC = 'doc:1';
		const client = mockRedisClient('crdtbigsv:');
		const backend = createBackend();
		const quiet = { debounceWait: 600000, debounceMaxWait: 600000 };
		const opts = { maxEnvelopeBytes: 1200, persistLeaseMs: 600 };
		const errors = [];
		const a = createDocInstance(client, backend, opts, quiet);
		const c = createDocInstance(client, backend, { ...opts, onError: (err) => errors.push(err) }, quiet);
		try {
			await a.join(TOPIC);
			await settle();
			// Every edit comes from its own client, so a state vector of the
			// document holds 200 entries.
			for (let k = 0; k < 200; k++) a.edit(TOPIC, 'k' + k, k);
			await settle();
			backend.blob = Uint8Array.from(a.authority.diff(TOPIC, null));
			a.edit(TOPIC, 'fresh', 1); // newer than the snapshot
			await settle();
			await c.join(TOPIC); // its request cannot be sent
			await settle();
			await new Promise((r) => setTimeout(r, 700)); // past a's lease
			expect(await c.crdt.acquirePersist(TOPIC)).toBe(true);
			expect(c.items(TOPIC).fresh).toBe(1);
			expect(errors).toEqual([]);
		} finally {
			a.destroy();
			c.destroy();
		}
	});

	it('sends the largest envelope a receiver accepts and refuses the next larger one, by the receiver\'s own limit', async () => {
		const client = mockRedisClient('crdtpartedge:');
		const errors = [];
		const a = createCrdtCluster(client, { onError: (err) => errors.push(err) });
		const b = createCrdtCluster(client);
		const received = [];
		b.onMessage({ onUpdate: (declKey, topic, bytes) => received.push(bytes) });
		a.onMessage({});
		const parts = [];
		const publish = client.redis.publish;
		client.redis.publish = function (channel, message) {
			const env = JSON.parse(message);
			if (env.i === a.instanceId && env.k === 'part') parts.push(env.n === 0 ? env.x.length : 0);
			return publish.call(this, channel, message);
		};
		try {
			await settle();
			// The room one part leaves for data, read off a small split envelope.
			a.relayUpdate('dk1', 'doc:edge', new Uint8Array(900000).fill(7));
			await settle();
			const room = parts[0];
			received.length = 0;
			parts.length = 0;
			// The most whole base64 quanta that whole parts of that room carry
			// within what a receiver holds for one sender.
			const of = Math.floor((48 * 1024 * 1024) / room);
			const length = 3 * Math.floor((of * room) / 4);
			const bytes = new Uint8Array(length + 3).fill(7);
			a.relayUpdate('dk1', 'doc:edge', bytes.subarray(0, length));
			await settle();
			expect(parts).toHaveLength(of);
			expect(received.length).toBe(1);
			expect(received[0].length).toBe(length);
			received.length = 0;
			parts.length = 0;
			// Three bytes more need one more part, which no receiver accepts.
			a.relayUpdate('dk1', 'doc:edge', bytes);
			await settle();
			expect(parts).toHaveLength(0);
			expect(errors.map((err) => err.code)).toEqual(['RELAY_ENVELOPE_TOO_LARGE']);
		} finally {
			client.redis.publish = publish;
			a.destroy();
			b.destroy();
		}
	}, 60000);

	it('never serializes a whole state whose size alone rules out a single envelope', async () => {
		const client = mockRedisClient('crdtnojson:');
		const a = createCrdtCluster(client, { maxEnvelopeBytes: 400, onError: () => {} });
		a.onMessage({});
		const stringify = vi.spyOn(JSON, 'stringify');
		try {
			await settle();
			const bytes = Array.from({ length: 300 }, (_, i) => i % 256);
			a.relayUpdate('dk1', 'doc:' + 'h'.repeat(300), bytes);
			a.relayUpdate('dk1', 'doc:ok', bytes);
			await settle();
			expect(stringify.mock.calls.filter(([value]) => value && typeof value === 'object' && 'b' in value)).toEqual([]);
		} finally {
			stringify.mockRestore();
			a.destroy();
		}
	});
});

describe('createCrdtCluster reassembly capacity', () => {
	const wait = (ms) => new Promise((r) => setTimeout(r, ms));

	/** A receiver holding `topics`, recording updates and the sync requests it sends. */
	async function receiver(prefix, topics) {
		const client = mockRedisClient(prefix);
		const b = createCrdtCluster(client);
		const rb = recorder();
		b.onMessage({
			...rb.handlers,
			onSyncRequest: (declKey, topic, sv, from) => {
				if (from.startsWith('local:')) b.sendSyncReply(declKey, topic, [1], from);
			}
		});
		for (const topic of topics) b.requestSync('dk1', topic, []);
		await settle();
		const requests = [];
		const publish = client.redis.publish;
		client.redis.publish = function (channel, message) {
			const env = JSON.parse(message);
			if (env.i === b.instanceId && env.k === 'sreq') requests.push(env);
			return publish.call(this, channel, message);
		};
		return { client, b, rb, requests, channel: client.key('crdt:events') };
	}

	const part = (from, id, topic, n, of, x, extra = {}) =>
		JSON.stringify({ v: 2, i: from, k: 'part', d: 'dk1', t: topic, p: id, n, of, x, ...(n === 0 ? { e: { v: 2, k: 'u' } } : {}), ...extra });
	const small = Buffer.from([4, 5, 6]).toString('base64');

	const MB = 1000000;
	/** Publish parts `from`..`to` (exclusive) of an envelope, each `size` characters. */
	async function parts(client, channel, from, id, topic, of, first, last, size = MB) {
		for (let n = first; n < last; n++) await client.redis.publish(channel, part(from, id, topic, n, of, 'A'.repeat(size)));
	}
	/** Wait out the resync retry, then the topics b asked the peers about. */
	async function resynced(requests) {
		await wait(1300);
		return new Set(requests.filter((r) => r.a === 1).map((r) => r.t));
	}

	it('makes room for another peer when one peer holds more than its share of a full buffer, and resyncs the topic it drops', async () => {
		const { client, b, rb, requests, channel } = await receiver('crdtpartfair:', ['doc:big', 'doc:mid', 'doc:small']);
		try {
			await parts(client, channel, 'peerA', 'big', 'doc:big', 50, 0, 49);
			await parts(client, channel, 'peerB', 'mid', 'doc:mid', 20, 0, 18);
			// Fill the buffer to the last character.
			await client.redis.publish(channel, part('peerB', 'mid', 'doc:mid', 18, 20, 'A'.repeat(64 * 1024 * 1024 - 67 * MB)));
			await client.redis.publish(channel, part('peerC', 's1', 'doc:small', 0, 2, small.slice(0, 2)));
			await client.redis.publish(channel, part('peerC', 's1', 'doc:small', 1, 2, small.slice(2)));
			expect(rb.updates).toEqual([{ declKey: 'dk1', topic: 'doc:small', bytes: new Uint8Array([4, 5, 6]) }]);
			// peerA held the most over its share; its envelope is gone, so b asks again.
			expect([...(await resynced(requests))]).toEqual(['doc:big']);
		} finally {
			b.destroy();
		}
	});

	it('gives way with the least complete envelope of a peer over its share, keeping its nearly complete one', async () => {
		const { client, b, requests, channel } = await receiver('crdtpartprogress:', ['doc:x', 'doc:y', 'doc:z']);
		try {
			await parts(client, channel, 'peerA', 'x', 'doc:x', 36, 0, 35); // one part short
			await parts(client, channel, 'peerA', 'y', 'doc:y', 30, 0, 10); // a third
			await parts(client, channel, 'peerB', 'z', 'doc:z', 30, 0, 23); // overflows the buffer
			expect([...(await resynced(requests))]).toEqual(['doc:y']);
		} finally {
			b.destroy();
		}
	});

	it('drops the arriving envelope when its own sender is the one most over its share', async () => {
		const { client, b, rb, requests, channel } = await receiver('crdtpartarriving:', ['doc:a', 'doc:x', 'doc:y']);
		try {
			await parts(client, channel, 'peerA', 'a', 'doc:a', 45, 0, 40);
			await parts(client, channel, 'peerX', 'x', 'doc:x', 24, 0, 23);
			await parts(client, channel, 'peerY', 'y', 'doc:y', 2, 0, 1);
			// peerA overflows the buffer while it holds far more than a third of it.
			await parts(client, channel, 'peerA', 'a', 'doc:a', 45, 40, 45);
			await parts(client, channel, 'peerX', 'x', 'doc:x', 24, 23, 24);
			expect(rb.updates.map((u) => u.topic)).toEqual(['doc:x']);
			expect([...(await resynced(requests))]).toEqual(['doc:a']);
		} finally {
			b.destroy();
		}
	});

	it('drops an envelope too large for a sender at its first part instead of displacing others for it', async () => {
		const { client, b, requests, channel } = await receiver('crdtparttoobig:', ['doc:x', 'doc:huge']);
		try {
			await parts(client, channel, 'peerA', 'x', 'doc:x', 41, 0, 40);
			await parts(client, channel, 'peerB', 'huge', 'doc:huge', 60, 0, 27);
			expect([...(await resynced(requests))]).toEqual(['doc:huge']);
		} finally {
			b.destroy();
		}
	});

	it('keeps a large envelope while another peer sends small envelopes steadily', async () => {
		const { client, b, rb, requests, channel } = await receiver('crdtpartsteady:', ['doc:big', 'doc:small']);
		try {
			for (let n = 0; n < 49; n++) {
				await parts(client, channel, 'peerA', 'big', 'doc:big', 50, n, n + 1);
				await client.redis.publish(channel, part('peerB', 's' + n, 'doc:small', 0, 2, small.slice(0, 2)));
				await client.redis.publish(channel, part('peerB', 's' + n, 'doc:small', 1, 2, small.slice(2)));
			}
			expect(rb.updates).toHaveLength(49);
			expect((await resynced(requests)).size).toBe(0);
		} finally {
			b.destroy();
		}
	});

	it('makes room for another peer when one peer holds every assembly slot', async () => {
		const { client, b, rb, channel } = await receiver('crdtpartslots:', ['doc:small']);
		try {
			for (let k = 0; k < 256; k++) await client.redis.publish(channel, part('peerA', 'a' + k, 'doc:other', 0, 2, 'AAAA'));
			await client.redis.publish(channel, part('peerB', 's1', 'doc:small', 0, 2, small.slice(0, 2)));
			await client.redis.publish(channel, part('peerB', 's1', 'doc:small', 1, 2, small.slice(2)));
			expect(rb.updates).toEqual([{ declKey: 'dk1', topic: 'doc:small', bytes: new Uint8Array([4, 5, 6]) }]);
		} finally {
			b.destroy();
		}
	});
});

describe('createCrdtCluster wire encoding, zero-copy assembly, pipelining, and lightweight sweep', () => {
	it('encodes v2 envelopes with base64 payloads and delivers Uint8Array views', async () => {
		const client = mockRedisClient('crdtv2:');
		const a = createCrdtCluster(client);
		const b = createCrdtCluster(client);
		const ra = recorder();
		const rb = recorder();
		a.onMessage(ra.handlers);
		b.onMessage(rb.handlers);
		const raw = [];
		const publish = client.redis.publish;
		client.redis.publish = function (channel, message) {
			raw.push(message);
			return publish.call(this, channel, message);
		};
		try {
			await settle();
			// Subarray with non-zero byteOffset proves encodeBase64 slices the exact view.
			const backing = new Uint8Array([99, 10, 20, 30, 40, 88]);
			const slice = backing.subarray(1, 5);
			a.relayUpdate('dk1', 'doc:v2', slice);
			b.requestSync('dk1', 'doc:v2', new Uint8Array([7, 8, 9]));
			a.sendSyncReply('dk1', 'doc:v2', new Uint8Array([200, 201, 202]), b.instanceId);
			await settle();

			const parsed = raw.map((m) => JSON.parse(m));
			expect(parsed).toHaveLength(3);
			expect(parsed[0]).toMatchObject({ v: 2, k: 'u', b: Buffer.from([10, 20, 30, 40]).toString('base64') });
			expect(parsed[1]).toMatchObject({ v: 2, k: 'sreq', sv: Buffer.from([7, 8, 9]).toString('base64') });
			expect(parsed[2]).toMatchObject({ v: 2, k: 'srep', b: Buffer.from([200, 201, 202]).toString('base64') });

			expect(rb.updates[0].bytes).toBeInstanceOf(Uint8Array);
			expect(rb.updates[0].bytes).toEqual(new Uint8Array([10, 20, 30, 40]));
			expect(ra.syncRequests[0].sv).toBeInstanceOf(Uint8Array);
			expect(ra.syncRequests[0].sv).toEqual(new Uint8Array([7, 8, 9]));
			expect(rb.syncReplies[0].bytes).toBeInstanceOf(Uint8Array);
			expect(rb.syncReplies[0].bytes).toEqual(new Uint8Array([200, 201, 202]));

			// Verify wire compactness compared to JSON number arrays.
			const payload = new Uint8Array(4096);
			for (let i = 0; i < payload.length; i++) payload[i] = (i * 13 + 128) & 0xff;
			raw.length = 0;
			a.relayUpdate('dk1', 'doc:size', payload);
			await settle();
			const v2Size = Buffer.byteLength(raw[0]);
			const v1Size = Buffer.byteLength(JSON.stringify({ i: a.instanceId, k: 'u', d: 'dk1', t: 'doc:size', b: Array.from(payload) }));
			expect(v2Size).toBeLessThan(v1Size * 0.45);
		} finally {
			client.redis.publish = publish;
			a.destroy();
			b.destroy();
		}
	});

	it('counts incompatible peer frames and reports them once until a quiet minute has passed', async () => {
		let now = 1000;
		setRuntimeEnv({ clock: { monotonic: () => now } });
		const client = mockRedisClient('crdtversion:');
		const cluster = createCrdtCluster(client);
		const peer = recorder();
		cluster.onMessage(peer.handlers);
		const capture = captureRegistered();
		const send = fields => client.redis.publish(client.key('crdt:events'), JSON.stringify({
			i: 'private-peer', k: 'u', d: 'private-key', t: 'private-doc', ...fields
		}));
		try {
			await settle();
			await send({ v: 'private-version', b: 'AQID' });
			await send({ v: -1, b: 'AQID' });
			await send({ v: 1, b: [256] });
			await send({ v: 3, k: 'unknown', b: 'AQID' });
			await send({ v: 3, b: 'invalid!' });
			await send({ v: 3, t: '__system', b: 'AQID' });
			await send({ v: 3, i: cluster.instanceId, b: 'AQID' });
			expect(capture.records).toEqual([]);

			// A byte array and a state vector in v both identify the original format.
			await send({ b: [1, 2, 3] });
			await send({ v: [1], k: 'sreq' });
			await send({ v: 1, k: 'srep', to: cluster.instanceId, b: [2] });
			await send({ v: 2, i: cluster.instanceId, b: 'AQID' });
			await send({ v: 2, b: 'bad!' });
			await send({ v: 3, k: 'part', p: 'private-part', n: 0, of: 1, e: { v: 3, k: 'u' }, x: 'AQID' });
			expect(capture.records).toHaveLength(1);
			expect(peer.updates).toEqual([]);
			expect(peer.syncRequests).toEqual([]);
			expect(peer.syncReplies).toEqual([]);

			// One forgotten worker among healthy peers: both formats on every edit.
			for (let i = 0; i < 50; i++) {
				await send({ v: 2, i: 'healthy-peer', b: 'AQID' });
				await send({ v: 1, b: [1] });
			}
			expect(peer.updates).toHaveLength(50);
			expect(capture.records).toHaveLength(1);

			now += 59_999;
			await send({ v: 1, b: [1] });
			expect(capture.records).toHaveLength(1);
			now += 60_000;
			await send({ v: 99, b: 'AQID' });
			await send({ v: 99, k: 'sreq', sv: '' });
			expect(capture.records.map(r => r.attributes)).toEqual([
				{ version: 1, expected: 2, dropped: 1 },
				{ version: 99, expected: 2, dropped: 56 }
			]);
			for (const record of capture.records) {
				expect(record).toMatchObject({ event: 'redis.crdt.version.mismatch', dataClass: 'operational', severity: 'warn' });
				expect(JSON.stringify(record)).not.toMatch(/private|AQID/);
			}
		} finally {
			resetRuntimeEnv();
			capture.stop();
			cluster.destroy();
		}
	});

	it('drops unversioned, unsupported and malformed envelopes', async () => {
		const client = mockRedisClient('crdtcompat:');
		const b = createCrdtCluster(client);
		const rb = recorder();
		b.onMessage(rb.handlers);
		const channel = client.key('crdt:events');
		try {
			await settle();
			const malformed = [
				{ i: 'peer1', k: 'u', d: 'dk1', t: 'doc:1', b: [1, 2, 3] },
				{ v: 1, i: 'peer1', k: 'u', d: 'dk1', t: 'doc:1', b: [4, 5] },
				{ i: 'peer1', k: 'sreq', d: 'dk1', t: 'doc:1', v: [9, 10] },
				{ i: 'peer1', k: 'srep', d: 'dk1', t: 'doc:1', b: [11, 12], to: b.instanceId },
				{ v: 2, i: 'peer1', k: 'sreq', d: 'dk1', t: 'doc:1' },
				{ v: 2, i: 'peer1', k: 'part', d: 'dk1', t: 'doc:1', p: 'inner', n: 0, of: 1, x: 'AQID', e: { k: 'u' } },
				{ i: 'peer1', k: 'part', d: 'dk1', t: 'doc:1', p: 'outer', n: 0, of: 1, x: 'AQID', e: { v: 2, k: 'u' } },
				{ v: 2, i: 'peer1', k: 'u', d: 'dk1', t: 'doc:1', b: 'not!valid' },
				{ v: 2, i: 'peer1', k: 'u', d: 'dk1', t: 'doc:1', b: 'abc' },
				{ v: 2, i: 'peer1', k: 'u', d: 'dk1', t: 'doc:1', b: '====' },
				{ v: 2, i: 'peer1', k: 'u', d: 'dk1', t: 'doc:1', b: 'a===' },
				{ v: 2, i: 'peer1', k: 'u', d: 'dk1', t: 'doc:1', b: 'ab=c' },
				{ v: 2, i: 'peer1', k: 'u', d: 'dk1', t: 'doc:1', b: [1, 2, 3] },
				{ v: 2, i: 'peer1', k: 'u', d: 'dk1', t: 'doc:1', b: 123 },
				{ v: 2, i: 'peer1', k: 'srep', d: 'dk1', t: 'doc:1', b: 'bad!b64=', to: b.instanceId },
				{ v: 2, i: 'peer1', k: 'sreq', d: 'dk1', t: 'doc:1', sv: 'bad!' },
				{ v: 2, i: 'peer1', k: 'sreq', d: 'dk1', t: 'doc:1', sv: [1] },
				// Malformed v1 arrays
				{ i: 'peer1', k: 'u', d: 'dk1', t: 'doc:1', b: [-1] },
				{ i: 'peer1', k: 'u', d: 'dk1', t: 'doc:1', b: [256] },
				{ i: 'peer1', k: 'u', d: 'dk1', t: 'doc:1', b: [1.5] },
				{ i: 'peer1', k: 'u', d: 'dk1', t: 'doc:1', b: ['a'] },
				{ i: 'peer1', k: 'u', d: 'dk1', t: 'doc:1', b: 'AQID' },
				{ i: 'peer1', k: 'sreq', d: 'dk1', t: 'doc:1', v: [999] },
				{ i: 'peer1', k: 'srep', d: 'dk1', t: 'doc:1', b: [null], to: b.instanceId },
				// Unknown envelope version (single-part and multi-part)
				{ v: 99, i: 'peer1', k: 'u', d: 'dk1', t: 'doc:1', b: 'AQID' },
				{ v: 99, i: 'peer1', k: 'sreq', d: 'dk1', t: 'doc:1', sv: 'AQID' },
				{ v: 99, i: 'peer1', k: 'part', d: 'dk1', t: 'doc:1', p: 'badv1', n: 0, of: 1, x: 'AQID', e: { v: 99, k: 'u' } },
				{ v: 2, i: 'peer1', k: 'part', d: 'dk1', t: 'doc:1', p: 'badv2', n: 0, of: 1, x: 'AQID', e: { v: 99, k: 'u' } },
				{ v: 99, i: 'peer1', k: 'part', d: 'dk1', t: 'doc:1', p: 'badv3', n: 0, of: 1, x: 'AQID', e: { v: 2, k: 'u' } },
				// Malformed multi-part base64
				{ v: 2, i: 'peer1', k: 'part', d: 'dk1', t: 'doc:1', p: 'badpart', n: 0, of: 1, x: '!!!!', e: { v: 2, k: 'u' } }
			];
			for (const env of malformed) await client.redis.publish(channel, JSON.stringify(env));
			expect(rb.updates).toEqual([]);
			expect(rb.syncRequests).toEqual([]);
			expect(rb.syncReplies).toEqual([]);
		} finally {
			b.destroy();
		}
	});

	it('reassembles multi-part envelopes directly into Uint8Array without calling Array.from', async () => {
		const client = mockRedisClient('crdtnoarrayfrom:');
		const a = createCrdtCluster(client, { maxEnvelopeBytes: 1000 });
		const b = createCrdtCluster(client, { maxEnvelopeBytes: 1000 });
		const rb = recorder();
		const update = Promise.withResolvers(), reply = Promise.withResolvers();
		b.onMessage({
			...rb.handlers,
			onUpdate(...args) { rb.handlers.onUpdate(...args); update.resolve(); },
			onSyncReply(...args) { rb.handlers.onSyncReply(...args); reply.resolve(); }
		});
		a.onMessage({});
		try {
			await settle();
			const payload = new Uint8Array(2400);
			for (let i = 0; i < payload.length; i++) payload[i] = (i * 17) & 0xff;
			const spy = vi.spyOn(Array, 'from');
			try {
				a.relayUpdate('dk1', 'doc:big', payload);
				a.sendSyncReply('dk1', 'doc:big', payload, b.instanceId);
				// Resolve directly from delivery; an unrelated Vitest reporting timer also uses Array.from.
				await Promise.all([update.promise, reply.promise]);
				expect(spy).not.toHaveBeenCalled();
			} finally {
				spy.mockRestore();
			}
			await settle();
			expect(rb.updates).toHaveLength(1);
			expect(rb.updates[0].bytes).toBeInstanceOf(Uint8Array);
			expect(rb.updates[0].bytes).toEqual(payload);
			expect(rb.syncReplies).toHaveLength(1);
			expect(rb.syncReplies[0].bytes).toBeInstanceOf(Uint8Array);
			expect(rb.syncReplies[0].bytes).toEqual(payload);
		} finally {
			a.destroy();
			b.destroy();
		}
	});

	it('computes state digests for Uint8Array and Buffer without copying via Uint8Array.from', () => withLeaseClock(async () => {
		const client = mockRedisClient('crdtdigest:');
		const a = createCrdtCluster(client, { persistLeaseMs: 900 });
		const b = createCrdtCluster(client, { persistLeaseMs: 900 });
		const backingA = new Uint8Array([0, 11, 22, 33, 44, 255]);
		const stateA = backingA.subarray(1, 5); // non-zero byteOffset view
		const stateB = Buffer.from([11, 22, 33, 44]); // identical content, Buffer instance
		const replies = [];
		a.onMessage({
			onSyncRequest: (declKey, topic, sv, from) => a.sendSyncReply(declKey, topic, stateA, from),
			onSyncReply: (declKey, topic, bytes) => replies.push(bytes)
		});
		b.onMessage({
			onSyncRequest: (declKey, topic, sv, from) => b.sendSyncReply(declKey, topic, stateB, from)
		});
		try {
			await vi.advanceTimersByTimeAsync(0);
			a.relayUpdate('dk1', 'doc:dig', stateA);
			await vi.advanceTimersByTimeAsync(0);
			const spy = vi.spyOn(Uint8Array, 'from');
			try {
				// Fresh lease triggers a resync round with digest comparison on both peers.
				const acquired = a.acquirePersist('doc:dig');
				await vi.advanceTimersByTimeAsync(0);
				expect(await acquired).toBe(true);
				expect(spy).not.toHaveBeenCalled();
			} finally {
				spy.mockRestore();
			}
			// Digests matched so b sent an empty reply and onSyncReply was not invoked.
			expect(replies).toEqual([]);
		} finally {
			a.destroy();
			b.destroy();
		}
	}));

	it('pipelines multi-part PUBLISH calls on standalone clients and handles per-part pipeline errors', async () => {
		const client = mockRedisClient('crdtpipe:');
		const a = createCrdtCluster(client, { maxEnvelopeBytes: 1000, persistLeaseMs: 600 });
		const b = createCrdtCluster(client, { maxEnvelopeBytes: 1000, persistLeaseMs: 600 });
		const rb = recorder();
		b.onMessage(rb.handlers);
		const payload = new Uint8Array(2400);
		for (let i = 0; i < payload.length; i++) payload[i] = i & 0xff;
		a.onMessage({
			onSyncRequest: (declKey, topic, sv, from) => {
				if (from.startsWith('local:')) a.sendSyncReply(declKey, topic, payload, from);
			}
		});
		const pipeSpy = vi.spyOn(client.redis, 'pipeline');
		try {
			await settle();
			// Single-part update skips pipeline creation.
			a.relayUpdate('dk1', 'doc:small', new Uint8Array([1, 2, 3]));
			await settle();
			expect(pipeSpy).toHaveBeenCalledTimes(0);

			// Multi-part update uses exactly one pipeline batch.
			a.relayUpdate('dk1', 'doc:multi', payload);
			await settle();
			expect(pipeSpy).toHaveBeenCalledTimes(1);
			expect(rb.updates.find((u) => u.topic === 'doc:multi')?.bytes).toEqual(payload);

			// A per-part error inside pipe.exec() marks the topic unrelayed and records a breaker failure.
			pipeSpy.mockRestore();
			const origPipeline = client.redis.pipeline.bind(client.redis);
			const failSpy = vi.spyOn(client.redis, 'pipeline').mockImplementationOnce(() => {
				const inner = origPipeline();
				const wrapped = {
					publish(ch, msg) { inner.publish(ch, msg); return wrapped; },
					async exec() {
						const results = await inner.exec();
						results[results.length - 1] = [new Error('part publish failed'), null];
						return results;
					}
				};
				return wrapped;
			});
			const breaker = createCircuitBreaker({ failureThreshold: 5, resetTimeout: 60000 });
			const c = createCrdtCluster(client, { maxEnvelopeBytes: 1000, persistLeaseMs: 600, breaker });
			try {
				c.onMessage({ onSyncRequest: (declKey, topic, sv, from) => { if (from.startsWith('local:')) c.sendSyncReply(declKey, topic, payload, from); } });
				await settle();
				c.relayUpdate('dk1', 'doc:fail', payload);
				await settle();
				expect(breaker.failures).toBe(1);
			} finally {
				failSpy.mockRestore();
				c.destroy();
			}
		} finally {
			pipeSpy.mockRestore();
			a.destroy();
			b.destroy();
		}
	});

	it('pipelines multi-part PUBLISH on Cluster-shaped clients including slot-routed resync pushes', async () => {
		const client = mockRedisClient('crdtclusterpipe:');
		const sentCommands = [];
		const pipelines = [];
		const origPublish = client.redis.publish.bind(client.redis);
		// Model a Cluster client: exposes nodes(), sendCommand(), and pipeline() with sendCommand().
		client.redis.nodes = () => [];
		client.redis.sendCommand = (cmd) => {
			sentCommands.push(cmd);
			return origPublish(cmd.args[0], cmd.args[1]);
		};
		client.redis.pipeline = () => {
			const ops = [];
			const pipe = {
				publish(ch, msg) { ops.push({ kind: 'publish', ch, msg }); return pipe; },
				sendCommand(cmd) { ops.push({ kind: 'sendCommand', cmd }); return pipe; },
				async exec() {
					pipelines.push(ops);
					const results = [];
					for (const op of ops) {
						if (op.kind === 'publish') results.push([null, await origPublish(op.ch, op.msg)]);
						else results.push([null, await origPublish(op.cmd.args[0], op.cmd.args[1])]);
					}
					return results;
				}
			};
			return pipe;
		};
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
		const a = createCrdtCluster(client, { maxEnvelopeBytes: 1000, persistLeaseMs: 600, breaker });
		const b = createCrdtCluster(client, { maxEnvelopeBytes: 1000, persistLeaseMs: 600 });
		const rb = recorder();
		const payload = new Uint8Array(2400);
		for (let i = 0; i < payload.length; i++) payload[i] = (i * 5) & 0xff;
		a.onMessage({
			onSyncRequest: (declKey, topic, sv, from) => {
				if (from.startsWith('local:')) a.sendSyncReply(declKey, topic, payload, from);
			}
		});
		b.onMessage(rb.handlers);
		try {
			await settle();
			// Direct multi-part update (slot === undefined): pipelined publish().
			a.relayUpdate('dk1', 'doc:c1', payload);
			await settle();
			expect(pipelines).toHaveLength(1);
			expect(pipelines[0].length).toBeGreaterThan(2);
			expect(pipelines[0].every((op) => op.kind === 'publish')).toBe(true);
			expect(rb.updates[0].bytes).toEqual(payload);

			// Slot-routed resync push after breaker recovery: pipelined TopicPublish with uniform slot/key.
			pipelines.length = 0;
			sentCommands.length = 0;
			rb.updates.length = 0;
			breaker.failure(new Error('down'));
			a.relayUpdate('dk1', 'doc:c2', payload);
			await settle();
			breaker.reset();
			await settle();
			expect(pipelines).toHaveLength(1);
			expect(pipelines[0].length).toBeGreaterThan(2);
			expect(pipelines[0].every((op) => op.kind === 'sendCommand')).toBe(true);
			const slots = new Set(pipelines[0].map((op) => op.cmd.getSlot()));
			const keys = new Set(pipelines[0].map((op) => op.cmd.getKeys().join(',')));
			expect(slots.size).toBe(1);
			expect(keys.size).toBe(1);
			// The resync request used the exact same slot as the pipelined state push.
			expect(sentCommands).toHaveLength(1);
			expect(slots.has(sentCommands[0].getSlot())).toBe(true);
			expect(rb.updates[0].bytes).toEqual(payload);
		} finally {
			a.destroy();
			b.destroy();
		}
	});

	it('uses hasTopic during sweep without calling full readState and forgets unloaded topics', async () => {
		const client = mockRedisClient('crdtsweepfast:');
		const subscribers = [];
		const recording = Object.create(client);
		recording.duplicate = (...args) => {
			const sub = client.duplicate(...args);
			subscribers.push(sub);
			return sub;
		};
		const a = createCrdtCluster(recording);
		const held = new Set();
		for (let i = 0; i < 500; i++) held.add('doc:' + i);
		let hasChecks = 0;
		let fullReads = 0;
		a.onMessage({
			hasTopic: (declKey, topic) => {
				hasChecks++;
				if (topic === 'doc:throw') throw new Error('boom');
				return held.has(topic);
			},
			onSyncRequest: (declKey, topic, sv, from) => {
				if (from.startsWith('local:')) fullReads++;
				if (held.has(topic)) a.sendSyncReply(declKey, topic, new Uint8Array([1]), from);
			}
		});
		try {
			await settle();
			const empty = new Uint8Array(0);
			for (let i = 0; i < 1024; i++) a.requestSync('dk1', 'doc:' + i, empty);
			a.requestSync('dk1', 'doc:throw', empty); // pushes known.size past 1024
			await new Promise((r) => setImmediate(r));
			expect(hasChecks).toBeGreaterThan(0);
			expect(hasChecks).toBeLessThanOrEqual(64);
			expect(fullReads).toBe(0);
			for (let turn = 0; turn < 40 && hasChecks < 1025; turn++) await new Promise((r) => setImmediate(r));
			expect(hasChecks).toBe(1025);
			expect(fullReads).toBe(0);

			// Resyncing after subscriber restore only touches the 500 still-held topics.
			const resyncTopics = new Set();
			const publish = client.redis.publish;
			client.redis.publish = function (ch, msg) {
				const env = JSON.parse(msg);
				if (env.k === 'sreq' && env.a === 1) resyncTopics.add(env.t);
				return publish.call(this, ch, msg);
			};
			try {
				subscribers[0]._listeners.get(SUBSCRIBER_RESTORED)();
				await settle();
				expect(resyncTopics.has('doc:0')).toBe(true);
				expect(resyncTopics.has('doc:600')).toBe(false);
				expect(resyncTopics.has('doc:throw')).toBe(false);
			} finally {
				client.redis.publish = publish;
			}
		} finally {
			a.destroy();
		}
	});
});

describe('createCrdtCluster renewed and fenced persist lease', () => {
	it('periodically renews the lease across a slow load() and store() exceeding 6s', () => withLeaseClock(async () => {
		const client = mockRedisClient('crdtrenew:');
		const metrics = createMetrics();
		const a = createCrdtCluster(client, { persistLeaseMs: 6000, metrics });
		const b = createCrdtCluster(client, { persistLeaseMs: 6000 });
		const loadGate = Promise.withResolvers();
		const storeGate = Promise.withResolvers();
		let storeCalled = false;
		let observedSignal = null;
		let observedFence = null;
		try {
			const pending = a.persistWithLease('board:slow', {
				async load(_topic, { signal }) {
					observedSignal = signal;
					await loadGate.promise;
					return new Uint8Array([1]);
				},
				async store(_topic, _state, opts) {
					storeCalled = true;
					observedFence = opts.fence;
					await storeGate.promise;
				}
			}, {
				merge: () => {},
				getState: () => new Uint8Array([1, 2])
			});

			// Advance past the initial 6s lease TTL while load() is still running (7s).
			await vi.advanceTimersByTimeAsync(7000);
			expect(observedSignal.aborted).toBe(false);
			expect(storeCalled).toBe(false);
			// Lease was periodically renewed, so peer B cannot take it over.
			expect(await b.acquirePersist('board:slow')).toBe(false);
			expect((await b.withPersistLease('board:slow', () => 'nope')).acquired).toBe(false);

			// Finish load() and hold store() for another 7s (14s total > 2x lease TTL).
			loadGate.resolve();
			await vi.advanceTimersByTimeAsync(7000);
			expect(storeCalled).toBe(true);
			expect(observedFence).toBeGreaterThan(0);
			expect(observedSignal.aborted).toBe(false);
			expect(await b.acquirePersist('board:slow')).toBe(false);

			storeGate.resolve();
			const result = await pending;
			expect(result).toEqual({ acquired: true, stored: true, fresh: true, fence: expect.any(Number), aborted: false });
			expect(observedSignal.aborted).toBe(false);
			expect(metrics.serialize()).toMatch(/crdt_persist_lease_renewals_total\s+[6-9]/);
			// Lease was cleanly released in finally so peer B can now acquire.
			expect(await client.redis.get(client.key('crdt:persist:board:slow'))).toBeNull();
			expect(await b.acquirePersist('board:slow')).toBe(true);
		} finally {
			a.destroy();
			b.destroy();
		}
	}));

	it('mints strictly increasing monotonic fences across sequential persists and stays backwards-compatible with 2-arg store()', async () => {
		const client = mockRedisClient('crdtfence:');
		const a = createCrdtCluster(client);
		const b = createCrdtCluster(client);
		const seenFences = [];
		let committedFence = 0;
		let committedValue = null;
		const fencedPersist = {
			load: () => committedValue,
			store: (_topic, state, opts) => {
				seenFences.push(opts.fence);
				expect(opts.signal).toBeInstanceOf(AbortSignal);
				expect(opts.signal.aborted).toBe(false);
				if (opts.fence > committedFence) {
					committedFence = opts.fence;
					committedValue = state;
				}
			}
		};
		try {
			const r1 = await a.persistWithLease('board:seq', fencedPersist, () => new Uint8Array([1]));
			const r2 = await b.persistWithLease('board:seq', fencedPersist, () => new Uint8Array([2]));
			const r3 = await a.persistWithLease('board:seq', fencedPersist, () => new Uint8Array([3]));
			expect(r1.fence).toBeGreaterThan(0);
			expect(r2.fence).toBeGreaterThan(r1.fence);
			expect(r3.fence).toBeGreaterThan(r2.fence);
			expect(seenFences).toEqual([r1.fence, r2.fence, r3.fence]);
			expect(committedValue).toEqual(new Uint8Array([3]));

			// A 2-arg store(topic, state) implementation works unchanged.
			const twoArgWrites = [];
			const r4 = await a.persistWithLease('board:seq', {
				store(topic, state) { twoArgWrites.push({ topic, state }); }
			}, () => new Uint8Array([4]));
			expect(r4).toEqual({ acquired: true, stored: true, fresh: true, fence: expect.any(Number), aborted: false });
			expect(r4.fence).toBeGreaterThan(r3.fence);
			expect(twoArgWrites).toEqual([{ topic: 'board:seq', state: new Uint8Array([4]) }]);
		} finally {
			a.destroy();
			b.destroy();
		}
	});

	it('co-locates the persist lease key and fence counter in the same Redis Cluster hash slot and handles unmatched brace topics', async () => {
		for (const topic of ['board:1', 'tenant:{acme}:doc:1']) {
			const client = mockRedisClient('app:', { cluster: true });
			const a = createCrdtCluster(client);
			const evalKeys = [];
			const origEval = client.redis.eval.bind(client.redis);
			client.redis.eval = async (script, numKeys, ...args) => {
				if (numKeys === 2) evalKeys.push(args.slice(0, 2));
				return origEval(script, numKeys, ...args);
			};
			try {
				const res = await a.withPersistLease(topic, ({ fence }) => fence);
				expect(res).toMatchObject({ acquired: true, fence: expect.any(Number), value: res.fence });
				expect(evalKeys).toHaveLength(1);
				expect(keySlot(evalKeys[0][0])).toBe(keySlot(evalKeys[0][1]));
			} finally {
				a.destroy();
			}
		}

		// Cluster client with unmatched '}' in topic falls back cleanly without CROSSSLOT.
		const clusterClient = mockRedisClient('app:', { cluster: true });
		clusterClient.redis.nodes = () => [];
		const c = createCrdtCluster(clusterClient);
		try {
			const r1 = await c.withPersistLease('weird}topic', ({ fence }) => fence);
			const r2 = await c.withPersistLease('weird}topic', ({ fence }) => fence);
			expect(r1).toMatchObject({ acquired: true, fence: expect.any(Number), value: r1.fence });
			expect(r2.fence).toBeGreaterThan(r1.fence);
			expect(r2).toMatchObject({ acquired: true, fence: expect.any(Number), value: r2.fence });
		} finally {
			c.destroy();
		}
	});

	it('aborts before store() and fires signal.aborted when renewal observes lease loss during load()', () => withLeaseClock(async () => {
		const client = mockRedisClient('crdtlost:');
		const metrics = createMetrics();
		const a = createCrdtCluster(client, { persistLeaseMs: 6000, metrics });
		const loadGate = Promise.withResolvers();
		let loadSignal = null;
		let merged = false;
		let stored = false;
		let renewAttempts = 0;
		const origEval = client.redis.eval.bind(client.redis);
		client.redis.eval = async (script, ...args) => {
			if (script.includes("'PEXPIRE'")) renewAttempts++;
			return origEval(script, ...args);
		};
		try {
			const pending = a.persistWithLease('board:lost', {
				async load(_topic, { signal }) {
					loadSignal = signal;
					await loadGate.promise;
					return new Uint8Array([9]);
				},
				async store() {
					stored = true;
				}
			}, {
				merge() { merged = true; },
				getState: () => new Uint8Array([9])
			});

			await vi.advanceTimersByTimeAsync(0);
			expect(loadSignal).toBeInstanceOf(AbortSignal);
			expect(loadSignal.aborted).toBe(false);

			// Another node takes over the lease while load() is in flight.
			const leaseKey = client.key('crdt:persist:board:lost');
			await client.redis.set(leaseKey, 'peer-b:takeover', 'PX', 6000);

			// First renewal tick at 2000ms observes loss, stops renewing, and aborts signal.
			await vi.advanceTimersByTimeAsync(2000);
			expect(loadSignal.aborted).toBe(true);
			expect(loadSignal.reason).toMatchObject({ code: 'CRDT_PERSIST_LEASE_LOST' });
			expect(renewAttempts).toBe(1);

			// Subsequent time advances do not send any further renewal evals.
			await vi.advanceTimersByTimeAsync(6000);
			expect(renewAttempts).toBe(1);

			loadGate.resolve();
			const result = await pending;
			expect(result).toEqual({ acquired: true, stored: false, fresh: true, fence: expect.any(Number), aborted: true });
			expect(merged).toBe(false);
			expect(stored).toBe(false);
			expect(metrics.serialize()).toMatch(/crdt_persist_lease_lost_total\s+1/);
		} finally {
			a.destroy();
		}
	}));

	it('never deletes a successor live persist lease when a stale owner finishes finally', () => withLeaseClock(async () => {
		const client = mockRedisClient('crdtstale:');
		const a = createCrdtCluster(client, { persistLeaseMs: 6000 });
		const b = createCrdtCluster(client, { persistLeaseMs: 6000 });
		const leaseKey = client.key('crdt:persist:board:stolen');
		const aStoreGate = Promise.withResolvers();
		const bStoreGate = Promise.withResolvers();
		let firstFence;
		let aEnteredStore = false;
		let bOwner = null;

		// Simulate Node A stalling without its renewal reaching Redis before expiry.
		const origEval = client.redis.eval.bind(client.redis);
		let blockARenewals = true;
		client.redis.eval = async (script, numKeys, ...args) => {
			if (blockARenewals && script.includes("'PEXPIRE'") && String(args[1]).startsWith(a.instanceId + ':')) {
				return new Promise(() => {});
			}
			return origEval(script, numKeys, ...args);
		};

		try {
			const runA = a.persistWithLease('board:stolen', {
				async store(_topic, _state, opts) {
					aEnteredStore = true;
					firstFence = opts.fence;
					await aStoreGate.promise;
				}
			}, () => new Uint8Array([1]));

			await vi.advanceTimersByTimeAsync(0);
			expect(aEnteredStore).toBe(true);

			// Advance past A's 6s lease TTL while A's renewal is stalled.
			await vi.advanceTimersByTimeAsync(6500);
			blockARenewals = false;

			// Node B acquires the expired lease with a higher fence and its own owner token.
			const runB = b.persistWithLease('board:stolen', {
				async store(_topic, _state, opts) {
					expect(opts.fence).toBeGreaterThan(firstFence);
					bOwner = await client.redis.get(leaseKey);
					await bStoreGate.promise;
				}
			}, () => new Uint8Array([2]));

			await vi.advanceTimersByTimeAsync(0);
			expect(bOwner).toBeTypeOf('string');
			expect(bOwner.startsWith(b.instanceId + ':')).toBe(true);

			// Stale Node A wakes up and finishes its finally compare-and-delete.
			aStoreGate.resolve();
			const resA = await runA;
			expect(resA).toMatchObject({ acquired: true, fence: expect.any(Number), aborted: true });

			// Node B's live persist lease MUST still be intact in Redis.
			expect(await client.redis.get(leaseKey)).toBe(bOwner);

			// When Node B finishes, its own compare-and-delete releases the key cleanly.
			bStoreGate.resolve();
			const resB = await runB;
			expect(resB).toEqual({ acquired: true, stored: true, fresh: true, fence: expect.any(Number), aborted: false });
			expect(await client.redis.get(leaseKey)).toBeNull();
		} finally {
			a.destroy();
			b.destroy();
		}
	}));

	it('keeps normal finishRound succeeding on syncWindowMs timeout when a silent subscriber never replies', () => withLeaseClock(async () => {
		const client = mockRedisClient('crdtsyncok:');
		const metrics = createMetrics();
		const a = createCrdtCluster(client, { persistLeaseMs: 900, metrics });
		a.onMessage({
			onSyncRequest: (declKey, topic, _sv, from) => {
				if (from.startsWith('local:')) a.sendSyncReply(declKey, topic, new Uint8Array([1, 2, 3]), from);
			}
		});
		// A silent monitoring subscriber or hung pod that never replies to sreq.
		const silent = client.duplicate();
		try {
			await silent.subscribe(client.key('crdt:events'));
			await vi.advanceTimersByTimeAsync(0);
			a.relayUpdate('dk1', 'board:normal', new Uint8Array([1, 2, 3]));
			await vi.advanceTimersByTimeAsync(0);

			let storedFence = null;
			const pending = a.persistWithLease('board:normal', {
				store(_topic, _state, opts) { storedFence = opts.fence; }
			}, () => new Uint8Array([1, 2, 3]));

			// Advance past syncWindowMs (300ms); normal doc must NOT freeze persistence.
			await vi.advanceTimersByTimeAsync(350);
			const result = await pending;
			expect(result).toEqual({ acquired: true, stored: true, fresh: true, fence: expect.any(Number), aborted: false });
			expect(storedFence).toBe(result.fence);
			expect(metrics.serialize()).toMatch(/crdt_sync_window_incomplete_total\s+1/);
		} finally {
			a.destroy();
			silent.disconnect?.();
		}
	}));

	it('does not take a cold-join reply for the answer to a running round', () => withLeaseClock(async () => {
		const client = mockRedisClient('crdtjoinround:');
		const a = createCrdtCluster(client, { persistLeaseMs: 900 });
		const merged = [];
		a.onMessage({
			onSyncRequest: (declKey, topic, _sv, from) => {
				if (from.startsWith('local:')) a.sendSyncReply(declKey, topic, new Uint8Array([1]), from);
			},
			onSyncReply: (_declKey, _topic, bytes) => { merged.push(bytes[0]); }
		});
		const peer = client.duplicate();
		const requests = [];
		peer.on('message', (_channel, message) => {
			const frame = JSON.parse(message);
			if (frame.k === 'sreq') requests.push(frame);
		});
		const answer = (bytes, c) => client.redis.publish(client.key('crdt:events'), JSON.stringify({
			v: 2, i: 'peer', k: 'srep', d: 'dk1', t: 'board:join', b: Buffer.from(bytes).toString('base64'), to: a.instanceId, c
		}));
		try {
			await peer.subscribe(client.key('crdt:events'));
			a.relayUpdate('dk1', 'board:join', new Uint8Array([1]));
			await vi.advanceTimersByTimeAsync(0);
			let acquired = false;
			const pending = a.acquirePersist('board:join').then((held) => { acquired = held; });
			await vi.advanceTimersByTimeAsync(0);
			expect(requests).toHaveLength(1);

			// The peer still has to answer the round: its join reply may predate edits.
			await answer([2]);
			await vi.advanceTimersByTimeAsync(0);
			expect(merged).toEqual([2]);
			expect(acquired).toBe(false);

			await answer([3], requests[0].c);
			await vi.advanceTimersByTimeAsync(0);
			await pending;
			expect(merged).toEqual([2, 3]);
			expect(acquired).toBe(true);
		} finally {
			a.destroy();
			peer.disconnect?.();
		}
	}));

	it('aborts active persist lease signals and stops timers on destroy()', () => withLeaseClock(async () => {
		const client = mockRedisClient('crdtdestroy:');
		const a = createCrdtCluster(client, { persistLeaseMs: 6000 });
		const gate = Promise.withResolvers();
		let seenSignal = null;
		const pending = a.withPersistLease('board:d', async ({ signal }) => {
			seenSignal = signal;
			await gate.promise;
			return 'done';
		});
		await vi.advanceTimersByTimeAsync(0);
		expect(seenSignal.aborted).toBe(false);
		a.destroy();
		expect(seenSignal.aborted).toBe(true);
		gate.resolve();
		const result = await pending;
		expect(result).toEqual({ acquired: true, fresh: true, fence: expect.any(Number), aborted: true, value: 'done' });
	}));

	it.each([[6000, 120000], [200000, 200000], [2147483648, 2147483647]])('gives a lease of %i ms back after %i ms when the callback never settles', (persistLeaseMs, limit) => withLeaseClock(async () => {
		const client = mockRedisClient('crdtstuck:');
		const [a, b] = [createCrdtCluster(client, { persistLeaseMs }), createCrdtCluster(client, { persistLeaseMs })];
		let signal;
		try {
			const stuck = a.persistWithLease('board:stuck', {
				store: (_topic, _state, options) => { signal = options.signal; return new Promise(() => {}); }
			}, () => new Uint8Array([1])).then(() => 'stored', error => error);
			await vi.advanceTimersByTimeAsync(limit - 1);
			expect(signal.aborted).toBe(false);
			expect((await b.withPersistLease('board:stuck', () => 'early')).acquired).toBe(false);
			await vi.advanceTimersByTimeAsync(1);
			expect(await stuck).toMatchObject({ code: 'CRDT_PERSIST_LEASE_LOST', message: expect.stringContaining('time limit') });
			expect(signal.reason).toBe(await stuck);
			expect(await b.withPersistLease('board:stuck', () => 'saved')).toMatchObject({ acquired: true, value: 'saved' });
		} finally { a.destroy(); b.destroy(); }
	}));

	it('keeps one lease for a callback that finishes just inside the time limit and leaves no timer', () => withLeaseClock(async () => {
		const a = createCrdtCluster(mockRedisClient('crdtslow:'), { persistLeaseMs: 6000 });
		try {
			const timers = vi.getTimerCount();
			const result = a.withPersistLease('board:slow', ({ signal }) => new Promise(resolve => setTimeout(() => resolve(signal.aborted), 119999)));
			await vi.advanceTimersByTimeAsync(119999);
			expect(await result).toMatchObject({ acquired: true, aborted: false, value: false });
			expect(vi.getTimerCount()).toBe(timers);
		} finally { a.destroy(); }
	}));

	it('ignores what a callback does after the time limit', () => withLeaseClock(async () => {
		const a = createCrdtCluster(mockRedisClient('crdtlate:'), { persistLeaseMs: 6000 });
		const loading = Promise.withResolvers(), store = vi.fn();
		try {
			const result = expect(a.persistWithLease('board:late', { load: () => loading.promise, store }, () => new Uint8Array([1])))
				.rejects.toMatchObject({ code: 'CRDT_PERSIST_LEASE_LOST' });
			await vi.advanceTimersByTimeAsync(120000);
			await result;
			loading.resolve(null);
			await vi.advanceTimersByTimeAsync(0);
			expect(store).not.toHaveBeenCalled();
		} finally { a.destroy(); }
	}));

	it('does not store a state whose encoding outlasted the lease', () => withLeaseClock(async () => {
		const a = createCrdtCluster(mockRedisClient('crdtencode:'), { persistLeaseMs: 6000 });
		const store = vi.fn();
		try {
			const result = await a.persistWithLease('board:big', { store }, () => {
				vi.setSystemTime(Date.now() + 6000);
				return new Uint8Array([1]);
			});
			expect(result).toMatchObject({ acquired: true, stored: false, aborted: true });
			expect(store).not.toHaveBeenCalled();
		} finally { a.destroy(); }
	}));

	it('skips the sync but not the merge when it takes a lease up again', async () => {
		const client = mockRedisClient('crdtagain:'), backend = createBackend(), topic = 'board:1';
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const a = createDocInstance(client, backend, {}, quiet), b = createDocInstance(client, backend, {}, quiet);
		const counter = client.key('crdt:persist:fence:{' + client.key('crdt:persist:' + topic) + '}');
		const publish = vi.spyOn(client.redis, 'publish');
		const save = async ({ crdt }, store = () => {}) => {
			publish.mockClear();
			const load = vi.fn();
			const result = await crdt.persistWithLease(topic, { load, store }, () => new Uint8Array([1])).catch(() => null);
			expect(load).toHaveBeenCalledTimes(1);
			if (result) expect(result).toMatchObject({ stored: true, fresh: true });
			return publish.mock.calls.some(([, message]) => JSON.parse(message).k === 'sreq') ? 'synced' : 'skipped';
		};
		try {
			await a.join(topic);
			await b.join(topic);
			a.edit(topic, 'x', 1);
			expect([await save(a), await save(a), await save(a)]).toEqual(['synced', 'skipped', 'skipped']);
			expect([await save(b), await save(a), await save(a)]).toEqual(['synced', 'synced', 'skipped']);
			expect([await save(a, () => { throw new Error('down'); }), await save(a)]).toEqual(['skipped', 'skipped']);
			await client.redis.del(counter);
			expect([await save(a), await save(a)]).toEqual(['synced', 'skipped']);
		} finally { a.destroy(); b.destroy(); }
	});

	it.each(['acquirePersist', 'a failover'])('merges a snapshot whose writer %s hid', async (hidden) => {
		const client = mockRedisClient('crdthidden:'), backend = createBackend(), topic = 'board:1';
		const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
		const a = createDocInstance(client, backend, {}, quiet), b = createDocInstance(client, backend, {}, quiet);
		const counter = client.key('crdt:persist:fence:{' + client.key('crdt:persist:' + topic) + '}');
		const save = ({ crdt, authority }) => crdt.persistWithLease(topic, {
			load: () => backend.blob,
			store: (_topic, state) => { backend.blob = state; }
		}, { merge: state => { authority.applyUpdate(topic, state); }, getState: () => authority.diff(topic, null) });
		try {
			await a.join(topic);
			await b.join(topic);
			a.edit(topic, 'a', 1);
			await save(a);
			const fence = await client.redis.get(counter);
			// The relay loses the edit, and its writer is gone after storing it.
			a.subscribers[0]._subscribedChannels.clear();
			b.edit(topic, 'b', 2);
			if (hidden === 'acquirePersist') {
				await b.authority.persistNow(topic);
				await client.redis.del(client.key('crdt:persist:' + topic));
			} else {
				await save(b);
				await client.redis.set(counter, fence);
			}
			b.destroy();
			expect(itemsOf(backend.blob)).toEqual({ a: 1, b: 2 });
			a.edit(topic, 'c', 3);
			expect(await save(a)).toMatchObject({ stored: true });
			expect(itemsOf(backend.blob)).toEqual({ a: 1, b: 2, c: 3 });
		} finally { a.destroy(); b.destroy(); }
	});

	it('ends a sync on a Cluster once every known instance answered', () => withLeaseClock(async () => {
		const client = mockRedisClient('crdtpeers:', { cluster: true }), backend = createBackend(), topic = 'board:1';
		client.redis.nodes = () => [];
		const open = async () => {
			const instance = createDocInstance(client, backend, { persistLeaseMs: 900 }, { debounceWait: 60000, debounceMaxWait: 60000 });
			await instance.join(topic);
			await vi.advanceTimersByTimeAsync(10);
			return instance;
		};
		const save = async ({ crdt }) => {
			// Without the counter every lease is fresh and has to sync.
			await client.redis.del(client.key('crdt:persist:fence:{' + client.key('crdt:persist:' + topic) + '}'));
			const started = Date.now();
			let done = false;
			const saving = crdt.persistWithLease(topic, { store() {} }, () => new Uint8Array([1])).then(() => { done = true; });
			while (!done) await vi.advanceTimersByTimeAsync(10);
			await saving;
			return Date.now() - started >= 300 ? 'window' : 'answered';
		};
		const a = await open(), b = await open();
		let c, d;
		try {
			a.edit(topic, 'x', 1);
			// A connection that dropped in the middle of a window has not heard everybody.
			setTimeout(a.subscribers[0]._listeners.get(SUBSCRIBER_RESTORED), 100);
			expect([await save(a), await save(a), await save(a), await save(b), await save(b)]).toEqual(['window', 'window', 'answered', 'window', 'answered']);
			// An instance that joined later has to answer too, until it is gone for a whole window.
			c = await open();
			expect(await save(a)).toBe('answered');
			c.destroy();
			expect([await save(a), await save(a)]).toEqual(['window', 'answered']);
			// Nobody knows who joined while the relay was down.
			const channels = a.subscribers[0]._subscribedChannels, held = [...channels];
			channels.clear();
			d = await open();
			for (const channel of held) channels.add(channel);
			a.subscribers[0]._listeners.get(SUBSCRIBER_RESTORED)();
			expect(await save(a)).toBe('window');
			d.destroy();
			expect([await save(a), await save(a)]).toEqual(['window', 'answered']);
			// Silence from a subscriber that lost its connection is no answer.
			b.destroy();
			expect([await save(a), await save(a)]).toEqual(['window', 'answered']);
			channels.clear();
			expect(await save(a)).toBe('window');
		} finally { for (const instance of [a, b, c, d]) instance?.destroy(); }
	}));

	it('validates arguments to withPersistLease and persistWithLease', async () => {
		const client = mockRedisClient('crdtval:');
		const a = createCrdtCluster(client);
		try {
			await expect(a.withPersistLease('', () => {})).rejects.toThrow(TypeError);
			await expect(a.withPersistLease('board:1', null)).rejects.toThrow(TypeError);
			await expect(a.persistWithLease('', { store: () => {} }, () => new Uint8Array())).rejects.toThrow(TypeError);
			await expect(a.persistWithLease('board:1', {}, () => new Uint8Array())).rejects.toThrow(TypeError);
			await expect(a.persistWithLease('board:1', { store: () => {} }, {})).rejects.toThrow(TypeError);
			await expect(a.persistWithLease('board:1', { store: () => {} }, { getState: () => new Uint8Array(), merge: 'bad' })).rejects.toThrow(TypeError);
			await expect(a.persistWithLease('board:1', { store: () => {} }, { getState: () => new Uint8Array(), alwaysLoad: 'yes' })).rejects.toThrow(TypeError);
		} finally {
			a.destroy();
		}
	});

	it('clears freshLeases on aborted acquire and reports renewal errors to onError', () => withLeaseClock(async () => {
		const client = mockRedisClient('crdtrenewerr:');
		const errors = [];
		const a = createCrdtCluster(client, { persistLeaseMs: 3000, onError: (err) => errors.push(err) });
		try {
			// Inject a renewal error on the first renewal tick and verify it surfaces to onError.
			const origEvalsha = client.redis.evalsha.bind(client.redis);
			const origEval = client.redis.eval.bind(client.redis);
			let failNextRenew = false;
			const wrapEval = (orig) => async (...args) => {
				if (failNextRenew) {
					failNextRenew = false;
					throw new Error('redis renew blip');
				}
				return orig(...args);
			};
			client.redis.evalsha = wrapEval(origEvalsha);
			client.redis.eval = wrapEval(origEval);

			const gate = Promise.withResolvers();
			const running = a.withPersistLease('board:err', async () => {
				failNextRenew = true;
				await gate.promise;
				return 'ok';
			});
			await vi.advanceTimersByTimeAsync(1000);
			expect(errors.some((e) => e instanceof Error && e.message.includes('redis renew blip'))).toBe(true);
			gate.resolve();
			const res = await running;
			expect(res.acquired).toBe(true);
			expect(res.value).toBe('ok');

			// A failed/aborted lease acquisition must clear freshLeases so a
			// subsequent non-fresh upgrade never erroneously reports fresh: true.
			let stallNextAcquire = true;
			const wrapStall = (orig) => async (...args) => {
				const out = await orig(...args);
				if (stallNextAcquire && Array.isArray(out) && Number(out[0]) === 1) {
					stallNextAcquire = false;
					await vi.advanceTimersByTimeAsync(4000);
				}
				return out;
			};
			client.redis.evalsha = wrapStall(origEvalsha);
			client.redis.eval = wrapStall(origEval);

			const timedOut = await a.withPersistLease('board:stale-fresh', () => 'never');
			expect(timedOut.acquired).toBe(false);
			client.redis.evalsha = origEvalsha;
			client.redis.eval = origEval;

			// Simulate an already-owned lease (newlyAcquired === false upgrade):
			// if freshLeases had leaked above, fresh would falsely be true here.
			const leaseKey = client.key('crdt:persist:board:stale-fresh');
			await client.redis.set(leaseKey, a.instanceId, 'PX', 3000);
			const upgraded = await a.withPersistLease('board:stale-fresh', ({ fresh }) => fresh);
			expect(upgraded.acquired).toBe(true);
			expect(upgraded.fresh).toBe(false);
		} finally {
			a.destroy();
		}
	}));
});
