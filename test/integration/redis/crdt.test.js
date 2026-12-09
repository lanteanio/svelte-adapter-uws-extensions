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
import { describe, it, expect, beforeAll, beforeEach, afterEach, afterAll } from 'vitest';
import { createBackendClient, resetBackendKeys, isClusterBackend } from '../helpers/backend.js';
import { createCrdtCluster } from '../../../src/redis/crdt.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { createDocInstance, createBackend, itemsOf } from '../../helpers/crdt-replica-harness.js';

function wait(ms) {
	return new Promise((r) => setTimeout(r, ms));
}

async function waitFor(fn, timeoutMs = 2000) {
	const start = Date.now();
	while (Date.now() - start < timeoutMs) {
		if (await fn()) return;
		await wait(10);
	}
	throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

/**
 * A client whose duplicates (the relay subscribers) carry `name`, so a test
 * can find its own pubsub connections among every other suite's on a shared
 * backend. A Cluster names its node connections through `redisOptions`.
 */
function namedDuplicates(client, name) {
	const named = Object.create(client);
	named.duplicate = (overrides = {}) => client.duplicate(isClusterBackend()
		? { ...overrides, redisOptions: { ...overrides.redisOptions, connectionName: name } }
		: { ...overrides, connectionName: name });
	return named;
}

/** The pubsub connections called `name` on every node, as `{ server, id }`. */
async function namedPubsubClients(client, name) {
	const servers = isClusterBackend() ? client.redis.nodes('all') : [client.redis];
	const found = [];
	await Promise.all(servers.map(async (server) => {
		const list = String(await server.call('CLIENT', 'LIST', 'TYPE', 'pubsub'));
		for (const line of list.split('\n')) {
			const fields = new Map(line.trim().split(' ').filter(Boolean).map((kv) => {
				const at = kv.indexOf('=');
				return [kv.slice(0, at), kv.slice(at + 1)];
			}));
			if (fields.get('name') === name) found.push({ server, id: fields.get('id') });
		}
	}));
	return found;
}

describe('redis crdt cluster coordinator (integration)', () => {
	let client;
	const coordinators = [];

	beforeAll(() => {
		client = createBackendClient({ keyPrefix: 'inttest-crdt:' });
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

	it('relays an applied update across connections, echo-suppressing the sender', async () => {
		const a = track(createCrdtCluster(client));
		const b = track(createCrdtCluster(client));
		const ra = recorder(a);
		const rb = recorder(b);
		// Let both subscribers attach before publishing.
		a.requestSync('warmup', 'warmup', []);
		b.requestSync('warmup', 'warmup', []);
		await wait(100);
		ra.syncRequests.length = 0; rb.syncRequests.length = 0;

		a.relayUpdate('dk1', 'board:1', [1, 2, 3, 4]);
		await waitFor(() => rb.updates.length > 0);
		expect(rb.updates).toEqual([{ declKey: 'dk1', topic: 'board:1', bytes: new Uint8Array([1, 2, 3, 4]) }]);
		expect(ra.updates).toEqual([]); // sender echo-suppressed
	});

	it('round-trips a cold-join sync request and a targeted reply', async () => {
		const a = track(createCrdtCluster(client));
		const b = track(createCrdtCluster(client));
		const ra = recorder(a);
		const rb = recorder(b);
		a.requestSync('warmup', 'warmup', []);
		b.requestSync('warmup', 'warmup', []);
		await wait(100);
		ra.syncRequests.length = 0; rb.syncRequests.length = 0;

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
		const big = new Array(38000000).fill(7);
		const errors = [];
		const a = track(createCrdtCluster(client, { persistLeaseMs: 900, onError: (err) => errors.push(err) }));
		a.onMessage({ onSyncRequest: (declKey, topic, sv, from) => a.sendSyncReply(declKey, topic, big, from) });
		await wait(150);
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
		const TOPIC = 'doc:repair';
		const docs = [];
		afterEach(() => {
			while (docs.length > 0) docs.pop().destroy();
		});
		function doc(backend, options, schedule) {
			const inst = createDocInstance(client, backend, { persistLeaseMs: 900, ...options }, schedule);
			docs.push(inst);
			return inst;
		}

		it('delivers an edit the open breaker refused once it closes, so the persister stores both edits', async () => {
			const backend = createBackend();
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			// a stores nothing during the test, so b is the sole persister.
			const a = doc(backend, { breaker }, { debounceWait: 60000, debounceMaxWait: 60000 });
			const b = doc(backend);
			await a.join(TOPIC);
			await b.join(TOPIC);
			await wait(150);
			expect(await b.crdt.acquirePersist(TOPIC)).toBe(true);

			breaker.failure(new Error('redis down'));
			a.edit(TOPIC, 'u1', 1);
			b.edit(TOPIC, 'u2', 2);
			await waitFor(() => 'u2' in a.items(TOPIC));
			expect(b.items(TOPIC)).toEqual({ u2: 2 });

			breaker.reset();
			await waitFor(() => 'u1' in b.items(TOPIC), 3000);
			await b.authority.persistNow(TOPIC);
			expect(itemsOf(backend.blob)).toEqual({ u1: 1, u2: 2 });
		});

		it('syncs a freshly acquired persist lease with the peers before the write is allowed', async () => {
			const backend = createBackend();
			// Neither instance stores during the test, so only the lease decides.
			const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
			const a = doc(backend, {}, quiet);
			const b = doc(backend, {}, quiet);
			await a.join(TOPIC);
			await b.join(TOPIC);
			await wait(150);
			const sub = b.subscribers[0];
			const channel = client.key('crdt:events');
			await sub.unsubscribe(channel);
			a.edit(TOPIC, 'u1', 1);
			await wait(150);
			await sub.subscribe(channel);
			expect(b.items(TOPIC)).toEqual({}); // b missed u1
			expect(await b.crdt.acquirePersist(TOPIC)).toBe(true); // fresh lease
			expect(b.items(TOPIC)).toEqual({ u1: 1 }); // merged before the write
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
			await a.join(TOPIC);
			await b.join(TOPIC);
			// A fixed warmup races a cold cluster's slot map and node handshakes.
			// Wait until both relay subscriptions exist before dropping them.
			let subs = [];
			await waitFor(async () => (subs = await namedPubsubClients(client, name)).length === 2, 10000);
			const killed = await Promise.all(subs.map(({ server, id }) => server.call('CLIENT', 'KILL', 'ID', id)));
			expect(killed.reduce((total, count) => total + Number(count), 0)).toBe(2);
			a.edit(TOPIC, 'u1', 1);
			b.edit(TOPIC, 'u2', 2);
			await waitFor(() => 'u1' in b.items(TOPIC) && 'u2' in a.items(TOPIC), 10000);
			expect(a.items(TOPIC)).toEqual({ u1: 1, u2: 2 });
			expect(b.items(TOPIC)).toEqual(a.items(TOPIC));
			expect(backend.writes).toEqual([]);
		});

		it('moves no document bytes when a fresh lease finds the replicas converged', async () => {
			const backend = createBackend();
			const quiet = { debounceWait: 60000, debounceMaxWait: 60000 };
			const a = doc(backend, {}, quiet);
			const b = doc(backend, {}, quiet);
			await a.join(TOPIC);
			await b.join(TOPIC);
			await wait(150);
			a.edit(TOPIC, 'big', 'x'.repeat(50000));
			await waitFor(() => 'big' in b.items(TOPIC));
			const publish = client.redis.publish;
			const sent = [];
			client.redis.publish = function (channel, message) {
				sent.push(JSON.parse(message));
				return publish.call(this, channel, message);
			};
			try {
				expect(await b.crdt.acquirePersist(TOPIC)).toBe(true); // fresh lease
				await wait(100);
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
			await a.join(TOPIC);
			await b.join(TOPIC);
			await wait(150);
			a.edit(TOPIC, 'big', 'y'.repeat(4000));
			b.edit(TOPIC, 'big2', 'z'.repeat(4000));
			await waitFor(() => 'big' in b.items(TOPIC) && 'big2' in a.items(TOPIC));
			breaker.failure(new Error('redis down'));
			a.edit(TOPIC, 'u1', 1);
			breaker.reset(); // the resync pushes a full state larger than the cap
			await waitFor(() => 'u1' in b.items(TOPIC), 5000);
			expect(await a.crdt.acquirePersist(TOPIC)).toBe(true);
		});
	});
});
