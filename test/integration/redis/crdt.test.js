/**
 * Integration tests for the CRDT cluster coordinator (redis/crdt.js) against a
 * real Redis server. Two coordinators on separate connections share one Redis,
 * modeling two server instances. The high-value scenarios the in-memory mock
 * cannot prove on the wire: real cross-connection relay delivery, the
 * cold-join sync request/reply roundtrip across connections, and the per-topic
 * persist lease (SET NX PX + compare-and-pexpire renew) enforcing exactly one
 * writer per topic, and the repair of a relay that lost traffic, with the
 * adapter's real document authority on each side.
 *
 * Runs in both backend tiers (standalone + cluster-mirror) via the shared
 * backend helper. The mock suite at test/redis/crdt.test.js stays the
 * exhaustive behavior surface; this file focuses on what only a real server
 * can prove.
 */
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { namedDuplicates, namedPubsubClients, pubsubServers } from '../helpers/named-pubsub.js';
import { describe, it, expect, beforeAll, beforeEach, afterEach, afterAll } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createCrdtCluster } from '../../../src/redis/crdt.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { createDocInstance, createBackend, itemsOf } from '../../helpers/crdt-replica-harness.js';

function wait(ms) {
	return new Promise((r) => setTimeout(r, ms));
}

async function waitFor(fn, timeoutMs = 2000) {
	const deadline = Date.now() + timeoutMs;
	while (!(await fn())) {
		const remaining = deadline - Date.now();
		if (remaining <= 0) throw new Error(`waitFor timed out after ${timeoutMs}ms`);
		await wait(Math.min(10, remaining));
	}
}

const LISTENER_FIXTURE = fileURLToPath(new URL('../fixtures/redis-listener-errors.mjs', import.meta.url));

it('keeps the document and room listeners alive when a handler and onError both fail', () => {
	execFileSync(process.execPath, ['--unhandled-rejections=strict', LISTENER_FIXTURE], { windowsHide: true, timeout: 20_000 });
}, 30_000);

describe('redis crdt cluster coordinator (integration)', () => {
	let client;
	let servers;
	const coordinators = [];

	beforeAll(() => {
		client = createBackendClient({ keyPrefix: 'inttest-crdt:' });
		servers = pubsubServers(client);
	});

	beforeEach(async () => {
		await resetBackendKeys(client);
	});

	afterEach(() => {
		while (coordinators.length > 0) {
			const c = coordinators.pop();
			try { c.destroy(); } catch { /* ignore */ }
		}
	});

	afterAll(async () => {
		for (const server of servers ?? []) if (server !== client?.redis) server.disconnect();
		if (client && typeof client.quit === 'function') await client.quit().catch(() => {});
	});

	function track(c) {
		coordinators.push(c);
		return c;
	}

	function recorder(c) {
		const updates = [];
		const syncRequests = [];
		const syncReplies = [];
		c.onMessage({
			onUpdate: (declKey, topic, bytes) => updates.push({ declKey, topic, bytes }),
			onSyncRequest: (declKey, topic, sv, from) => syncRequests.push({ declKey, topic, sv, from }),
			onSyncReply: (declKey, topic, bytes) => syncReplies.push({ declKey, topic, bytes })
		});
		return { updates, syncRequests, syncReplies };
	}

	async function subscribedPair(label) {
		const name = 'crdt-' + label + '-' + process.pid;
		const named = namedDuplicates(client, name);
		const a = track(createCrdtCluster(named));
		const b = track(createCrdtCluster(named));
		const ra = recorder(a);
		const rb = recorder(b);
		await waitFor(async () => (await namedPubsubClients(servers, name)).length === 2, 10000);
		return { a, b, ra, rb };
	}

	it('relays an applied update across connections, echo-suppressing the sender', async () => {
		const { a, b, ra, rb } = await subscribedPair('relay');

		a.relayUpdate('dk1', 'board:1', [1, 2, 3, 4]);
		await waitFor(() => rb.updates.length > 0);
		expect(rb.updates).toEqual([{ declKey: 'dk1', topic: 'board:1', bytes: new Uint8Array([1, 2, 3, 4]) }]);
		expect(ra.updates).toEqual([]); // sender echo-suppressed
	});

	it('round-trips a cold-join sync request and a targeted reply', async () => {
		const { a, b, ra, rb } = await subscribedPair('sync');

		// B cold-joins board:9.
		b.requestSync('dk1', 'board:9', [5]);
		await waitFor(() => ra.syncRequests.length > 0);
		expect(ra.syncRequests[0]).toMatchObject({ declKey: 'dk1', topic: 'board:9', sv: new Uint8Array([5]), from: b.instanceId });

		// A answers, targeted at B.
		a.sendSyncReply('dk1', 'board:9', [42, 7], b.instanceId);
		await waitFor(() => rb.syncReplies.length > 0);
		expect(rb.syncReplies[0]).toEqual({ declKey: 'dk1', topic: 'board:9', bytes: new Uint8Array([42, 7]) });
		expect(ra.syncReplies).toEqual([]); // not addressed to A
	});

	it.each(['doc:write', 'doc}write'])('bounds fence retention and recovers a missing counter for %s', async topic => {
		const a = track(createCrdtCluster(client));
		const b = track(createCrdtCluster(client));
		const suffix = topic.includes('}') ? topic : '{' + client.key('crdt:persist:' + topic) + '}';
		const key = client.key('crdt:persist:fence:' + suffix);
		const mint = async holder => {
			const result = await holder.withPersistLease(topic, ({ fence }) => fence);
			expect(result.acquired).toBe(true);
			expect(result.value).toBe(result.fence);
			expect(Number.isSafeInteger(result.fence)).toBe(true);
			expect(await client.redis.get(key)).toBe(String(result.fence));
			return result.fence;
		};
		const first = await mint(a);
		await client.redis.del(key);
		const second = await mint(b);
		expect(second).toBeGreaterThan(first);
		const ttl = await client.redis.pttl(key);
		expect(ttl).toBeGreaterThan(86_390_000);
		expect(ttl).toBeLessThanOrEqual(86_400_000);

		// A restored counter ahead of the clock must still advance.
		const ahead = second + 60_000_000;
		await client.redis.set(key, String(ahead));
		expect(await mint(a)).toBe(ahead + 1);
		expect(await client.redis.pttl(key)).toBeGreaterThan(0);
	});

	it('grants the per-topic persist lease to exactly one instance', async () => {
		const a = track(createCrdtCluster(client));
		const b = track(createCrdtCluster(client));
		const first = await a.acquirePersist('board:lease');
		const second = await b.acquirePersist('board:lease');
		expect(first).toBe(true);
		expect(second).toBe(false); // a holds the lease
		// The holder renews; the contender still cannot acquire.
		expect(await a.acquirePersist('board:lease')).toBe(true);
		expect(await b.acquirePersist('board:lease')).toBe(false);
	});

	it('lets a different instance acquire after the lease TTL expires', async () => {
		const a = track(createCrdtCluster(client, { persistLeaseMs: 300 }));
		const b = track(createCrdtCluster(client, { persistLeaseMs: 300 }));
		expect(await a.acquirePersist('board:ttl')).toBe(true);
		expect(await b.acquirePersist('board:ttl')).toBe(false);
		// Let A's lease lapse without renewal; B can then take over.
		await wait(450);
		expect(await b.acquirePersistDetailed('board:ttl')).toEqual({ acquired: true, fresh: true });
		expect(await b.acquirePersistDetailed('board:ttl')).toEqual({ acquired: true, fresh: false });
	});

	it('persists a lone holder\'s state too large for the relay once it counted every subscriber', async () => {
		// Just over what parts can carry: 48 MiB of base64 holds 37748736 bytes.
		const big = new Uint8Array(38000000).fill(7);
		const errors = [];
		const name = 'crdt-lone-' + randomUUID();
		const a = track(createCrdtCluster(namedDuplicates(client, name), { persistLeaseMs: 900, onError: (err) => errors.push(err) }));
		a.onMessage({ onSyncRequest: (declKey, topic, sv, from) => a.sendSyncReply(declKey, topic, big, from) });
		await waitFor(async () => (await namedPubsubClients(servers, name)).length === 1, 10000);
		a.relayUpdate('dk1', 'doc:lonebig', big);
		// Subscribers of earlier tests may still be closing; until they are
		// gone the round waits for them and the write is refused.
		let persisted = false;
		await waitFor(async () => {
			persisted = await a.acquirePersist('doc:lonebig').catch(() => false);
			return persisted;
		}, 20000);
		expect(persisted).toBe(true);
		expect(errors.map((err) => err.code)).toEqual(['RELAY_ENVELOPE_TOO_LARGE']);
	}, 60000);

	describe('repair after a lost relay', () => {
		let topic;
		beforeEach(() => {
			topic = 'doc:repair:' + randomUUID();
		});
		const docs = [];
		afterEach(() => {
			while (docs.length > 0) docs.pop().destroy();
		});
		function doc(backend, options, schedule) {
			const inst = createDocInstance(client, backend, { persistLeaseMs: 900, ...options }, schedule);
			docs.push(inst);
			return inst;
		}

		async function joinReplicas(a, b) {
			const channel = client.key('crdt:events');
			const receiver = b.subscribers[0];
			let joined = false;
			const onMessage = (name, message) => {
				if (name !== channel) return;
				const frame = JSON.parse(message);
				if (frame.t === topic && frame.k === 'srep' && frame.i === a.crdt.instanceId && frame.to === b.crdt.instanceId) joined = true;
			};
			receiver.on('message', onMessage);
			try {
				await Promise.all([a, b].map(replica => replica.subscribers[0].subscribe(channel)));
				await a.join(topic);
				await b.join(topic);
				// B received A's targeted reply, so both replicas can exchange traffic.
				await waitFor(() => joined, 10000);
			} finally { receiver.off('message', onMessage); }
		}

		it.each(['cold join', 'missed relay'])('keeps the last edit after the previous writer unloads with its lease still held (%s)', async mode => {
			const backend = createBackend();
			const a = doc(backend);
			const b = doc(backend);
			const channel = client.key('crdt:events');
			if (mode === 'missed relay') {
				await joinReplicas(a, b);
				await b.subscribers[0].unsubscribe(channel);
			} else await a.join(topic);
			a.edit(topic, 'first', 1);
			a.authority.release(topic);
			await waitFor(() => !a.authority.has(topic), 5000);
			expect(itemsOf(backend.blob)).toEqual({ first: 1 });
			if (mode === 'missed relay') {
				await b.subscribers[0].subscribe(channel);
				expect(b.items(topic)).toEqual({});
			} else await b.join(topic);
			b.edit(topic, 'last', 2);
			b.authority.release(topic);
			const result = await b.authority.persistNow(topic);
			expect(b.leases[0]).toEqual({ acquired: false, fresh: false });
			expect(result.failed).toEqual([topic]);
			expect(result.declined).toEqual([]);
			expect(b.authority.has(topic)).toBe(true);
			expect(itemsOf(backend.blob)).toEqual({ first: 1 });
			await waitFor(() => !b.authority.has(topic), 5000);
			expect(b.leases.at(-1)).toEqual({ acquired: true, fresh: true });
			expect(itemsOf(backend.blob)).toEqual({ first: 1, last: 2 });
			expect(backend.writes.map(w => w.by)).toEqual([a.crdt.instanceId, b.crdt.instanceId]);
		});

		it('delivers an edit the open breaker refused once it closes, so the persister stores both edits', async () => {
			const backend = createBackend();
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			// a stores nothing during the test, so b is the sole persister.
			const a = doc(backend, { breaker }, { debounceWait: 60000, debounceMaxWait: 60000 });
			const b = doc(backend);
			await joinReplicas(a, b);
			expect(await b.crdt.acquirePersist(topic)).toBe(true);

			breaker.failure(new Error('redis down'));
			a.edit(topic, 'u1', 1);
			b.edit(topic, 'u2', 2);
			await waitFor(() => 'u2' in a.items(topic));
			expect(b.items(topic)).toEqual({ u2: 2 });

			breaker.reset();
			await waitFor(() => 'u1' in b.items(topic), 3000);
			await b.authority.persistNow(topic);
			expect(itemsOf(backend.blob)).toEqual({ u1: 1, u2: 2 });
		});

		it('syncs a freshly acquired persist lease with the peers before the write is allowed', async () => {
			const backend = createBackend();
			// Neither instance stores during the test, so only the lease decides.
			const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
			const a = doc(backend, {}, quiet);
			const b = doc(backend, {}, quiet);
			const channel = client.key('crdt:events');
			await joinReplicas(a, b);
			const sub = b.subscribers[0];
			let published = false;
			a.subscribers[0].on('message', (name, message) => {
				if (name !== channel) return;
				const frame = JSON.parse(message);
				if (frame.t === topic && frame.k === 'u' && frame.i === a.crdt.instanceId) published = true;
			});
			await sub.unsubscribe(channel);
			a.edit(topic, 'u1', 1);
			await waitFor(() => published);
			await sub.subscribe(channel);
			expect(b.items(topic)).toEqual({}); // b missed u1
			expect(await b.crdt.acquirePersist(topic)).toBe(true); // fresh lease
			expect(b.items(topic)).toEqual({ u1: 1 }); // merged before the write
		});

		it('saves by turns without waiting out the sync window each time', async () => {
			const backend = createBackend(), quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
			const a = doc(backend, { persistLeaseMs: 6000 }, quiet), b = doc(backend, { persistLeaseMs: 6000 }, quiet);
			await joinReplicas(a, b);
			const save = async (instance, value) => {
				instance.edit(topic, 'turn' + value, value);
				const started = performance.now();
				const result = await instance.crdt.persistWithLease(topic, {
					load: () => backend.blob,
					store: (_topic, state) => { backend.blob = state; }
				}, { merge: state => { instance.authority.applyUpdate(topic, state); }, getState: () => instance.authority.diff(topic, null) });
				expect(result).toMatchObject({ stored: true, fresh: true });
				expect(Object.keys(itemsOf(backend.blob))).toHaveLength(value);
				return performance.now() - started;
			};
			await save(a, 1);
			await save(b, 2);
			for (let turn = 3; turn < 7; turn++) expect(await save(turn % 2 ? a : b, turn)).toBeLessThan(1000);
		});

		it('resyncs a held document after the subscriber connection drops and restores', async () => {
			const backend = createBackend();
			// Only this test's relay subscribers are found and dropped, so other
			// pubsub connections on the nodes neither count nor get killed.
			const name = 'inttest-crdt-restore-' + process.pid + '-' + Date.now();
			const named = namedDuplicates(client, name);
			// A scheduled persist could initiate another sync and hide a missed
			// reconnect repair. Keep both held replicas independent of storage.
			const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
			const a = createDocInstance(named, backend, { persistLeaseMs: 900 }, quiet);
			const b = createDocInstance(named, backend, { persistLeaseMs: 900 }, quiet);
			docs.push(a, b);
			const channel = client.key('crdt:events');
			const observer = servers[0].duplicate({ lazyConnect: true });
			const frames = [];
			observer.on('message', (name, message) => {
				if (name !== channel) return;
				const frame = JSON.parse(message);
				if (frame.t === topic) frames.push(frame);
			});
			try {
				await observer.connect();
				await observer.subscribe(channel);
				const subscribers = [a.subscribers[0], b.subscribers[0]];
				await joinReplicas(a, b);

				// Establish a real gap before either connection can recover. A fast
				// reconnect after CLIENT KILL could otherwise deliver both live edits.
				await Promise.all(subscribers.map(sub => sub.unsubscribe(channel)));
				a.edit(topic, 'u1', 1);
				b.edit(topic, 'u2', 2);
				await waitFor(() => [a, b].every(doc => frames.some(frame => frame.k === 'u' && frame.i === doc.crdt.instanceId)));
				await Promise.all(subscribers.map(sub => sub.subscribe(channel)));
				expect(a.items(topic)).toEqual({ u1: 1 });
				expect(b.items(topic)).toEqual({ u2: 2 });

				let subs;
				await waitFor(async () => (subs = await namedPubsubClients(servers, name)).length === 2, 10000);
				const start = frames.length;
				const killed = await Promise.all(subs.map(({ server, id }) => server.call('CLIENT', 'KILL', 'ID', id)));
				expect(killed.map(Number)).toEqual([1, 1]);
				await waitFor(() => 'u1' in b.items(topic) && 'u2' in a.items(topic), 10000);
				await waitFor(() => {
					const repair = frames.slice(start);
					return repair.some(request => request.k === 'sreq' && request.c &&
						repair.some(reply => reply.k === 'srep' && reply.c === request.c && reply.to === request.i && reply.b?.length));
				});
				expect(a.items(topic)).toEqual({ u1: 1, u2: 2 });
				expect(b.items(topic)).toEqual(a.items(topic));
				expect(backend.writes).toEqual([]);
			} finally { observer.disconnect(); }
		});

		it('moves no document bytes when a fresh lease finds the replicas converged', async () => {
			const backend = createBackend();
			const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
			const a = doc(backend, {}, quiet);
			const b = doc(backend, {}, quiet);
			await joinReplicas(a, b);
			const value = 'x'.repeat(50000);
			a.edit(topic, 'big', value);
			expect(a.items(topic).big).toBe(value);
			await waitFor(() => b.items(topic).big === value, 10000);
			const publish = client.redis.publish;
			const sent = [];
			client.redis.publish = function (channel, message) {
				if (channel === client.key('crdt:events')) {
					const frame = JSON.parse(message);
					if (frame.t === topic) sent.push(frame);
				}
				return publish.call(this, channel, message);
			};
			try {
				expect(await b.crdt.acquirePersist(topic)).toBe(true); // fresh lease
				await waitFor(() => sent.some(request => request.k === 'sreq' && request.c && request.i === b.crdt.instanceId &&
					sent.some(reply => reply.k === 'srep' && reply.c === request.c && reply.i === a.crdt.instanceId && reply.to === request.i)));
			} finally {
				client.redis.publish = publish;
			}
			expect(sent.some((env) => env.k === 'sreq')).toBe(true);
			expect(sent.filter((env) => (typeof env.b === 'string' || Array.isArray(env.b)) && env.b.length > 0)).toEqual([]);
		});

		it('repairs a document whose full state exceeds maxEnvelopeBytes', async () => {
			const backend = createBackend();
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
			const a = doc(backend, { breaker, maxEnvelopeBytes: 8000 }, quiet);
			const b = doc(backend, { maxEnvelopeBytes: 8000 }, quiet);
			await joinReplicas(a, b);
			a.edit(topic, 'big', 'y'.repeat(4000));
			b.edit(topic, 'big2', 'z'.repeat(4000));
			await waitFor(() => 'big' in b.items(topic) && 'big2' in a.items(topic));
			breaker.failure(new Error('redis down'));
			a.edit(topic, 'u1', 1);
			breaker.reset(); // the resync pushes a full state larger than the cap
			await waitFor(() => 'u1' in b.items(topic), 5000);
			expect(await a.crdt.acquirePersist(topic)).toBe(true);
		});
	});
});
