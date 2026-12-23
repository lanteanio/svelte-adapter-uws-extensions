import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { mockPlatform, mockPlatformContractWithout } from '../helpers/mock-platform.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createNotifyBridge } from '../../src/postgres/notify.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';

const TRACE_A = '00-0123456789abcdef0123456789abcdef-0123456789abcdef-01';

// The bridge confirms a new session by LISTENing on a private probe channel
// and sending pg_notify through the client's query route. These doubles keep
// a pinned session, so the probe arrives like any other notification.
function probeRoute(listening, emit) {
	return async (text, values) => {
		if (/pg_notify/.test(text) && listening.has(values[0])) queueMicrotask(() => emit(values[0], values[1]));
		return { rows: [], rowCount: 0 };
	};
}
function trackListen(listening, text) {
	const match = /^(UN)?LISTEN "(.*)"$/.exec(text);
	if (match) match[1] ? listening.delete(match[2]) : listening.add(match[2]);
}

/**
 * Cluster-scoped mock that simulates Postgres advisory-lock state across
 * multiple replicas. Each replica gets its own PgClient via
 * `createReplica()`; `pg_try_advisory_lock` and `pg_advisory_unlock`
 * share a single lockId -> ownerConnId map. Connection `end()` releases
 * any locks held by that connection (matches Postgres session-scoped
 * advisory-lock semantics).
 */
function mockCluster() {
	const advisoryLocks = new Map(); // lockId -> connId
	let nextConnId = 1;

	function createReplica({ failConnect = false } = {}) {
		const connId = nextConnId++;
		let connListeners = new Map();
		let queries = [];
		let isOpen = false;
		const heldLocks = new Set();
		let listening = new Set();

		const mockClient = {
			on(event, fn) {
				if (!connListeners.has(event)) connListeners.set(event, []);
				connListeners.get(event).push(fn);
			},
			removeListener(event, fn) {
				const list = connListeners.get(event);
				if (!list) return;
				const idx = list.indexOf(fn);
				if (idx !== -1) list.splice(idx, 1);
			},
			async connect() {
				if (failConnect) throw new Error('connection refused');
				isOpen = true;
			},
			async query(text, values) {
				queries.push({ text, values });
				trackListen(listening, text);
				if (text.includes('pg_try_advisory_lock')) {
					const lockId = values[0];
					const owner = advisoryLocks.get(lockId);
					if (owner === undefined || owner === connId) {
						advisoryLocks.set(lockId, connId);
						heldLocks.add(lockId);
						return { rows: [{ acquired: true }], rowCount: 1 };
					}
					return { rows: [{ acquired: false }], rowCount: 1 };
				}
				return { rows: [], rowCount: 0 };
			},
			async end() {
				if (isOpen) {
					for (const lockId of heldLocks) {
						if (advisoryLocks.get(lockId) === connId) {
							advisoryLocks.delete(lockId);
						}
					}
					heldLocks.clear();
					isOpen = false;
				}
			}
		};

		return {
			pool: {},
			createClient() {
				connListeners = new Map();
				queries = [];
				listening = new Set();
				heldLocks.clear();
				return mockClient;
			},
			query: probeRoute({ has: (channel) => listening.has(channel) }, (channel, payload) => {
				for (const fn of connListeners.get('notification') || []) fn({ channel, payload });
			}),
			async end() {},
			_mockClient: mockClient,
			_getQueries() { return queries; },
			_connId: connId,
			_simulate(channel, payload) {
				const listeners = connListeners.get('notification') || [];
				for (const fn of listeners) fn({ channel, payload });
			},
			_emitError(err) {
				const listeners = connListeners.get('error') || [];
				for (const fn of listeners) fn(err);
			},
			_killConnection() {
				// Simulate the server side dropping the connection: release
				// the lock as if the session ended, and fire 'error' so the
				// bridge tears down its side.
				for (const lockId of heldLocks) {
					if (advisoryLocks.get(lockId) === connId) {
						advisoryLocks.delete(lockId);
					}
				}
				heldLocks.clear();
				const listeners = connListeners.get('error') || [];
				for (const fn of listeners) fn(new Error('connection dropped'));
			}
		};
	}

	return { createReplica, _advisoryLocks: advisoryLocks };
}

/**
 * Mock PgClient with createClient() that returns a standalone Client mock
 * with LISTEN/NOTIFY simulation.
 */
function mockPgClient({ failConnect = false } = {}) {
	let connListeners = new Map();
	let queries = [];
	let listening = new Set();

	const mockClient = {
		on(event, fn) {
			if (!connListeners.has(event)) connListeners.set(event, []);
			connListeners.get(event).push(fn);
		},
		removeListener(event, fn) {
			const list = connListeners.get(event);
			if (!list) return;
			const idx = list.indexOf(fn);
			if (idx !== -1) list.splice(idx, 1);
		},
		async connect() {
			if (failConnect) throw new Error('connection refused');
		},
		async query(text) {
			queries.push(text);
			trackListen(listening, text);
			return { rows: [], rowCount: 0 };
		},
		async end() {
			// no-op in mock
		}
	};

	return {
		pool: {},
		createClient() {
			connListeners = new Map();
			queries = [];
			listening = new Set();
			return mockClient;
		},
		query: probeRoute({ has: (channel) => listening.has(channel) }, (channel, payload) => {
			for (const fn of connListeners.get('notification') || []) fn({ channel, payload });
		}),
		async end() {},

		// Test helpers
		_mockClient: mockClient,
		_getQueries() { return queries; },
		_simulate(channel, payload) {
			const listeners = connListeners.get('notification') || [];
			for (const fn of listeners) {
				fn({ channel, payload });
			}
		}
	};
}

describe('postgres notify bridge', () => {
	let client;
	let platform;
	let bridge;

	beforeEach(() => {
		client = mockPgClient();
		platform = mockPlatform();
	});

	afterEach(async () => {
		if (bridge) await bridge.deactivate();
	});

	it.each([['ordinary', createPubSubBus], ['sharded', createShardedBus]])('projects before the %s advisory relay and never again on receipt', async (label, createBus) => {
		const redis = mockRedisClient('notify-stream:');
		const sender = createBus(redis), receiver = createBus(redis);
		const remote = mockPlatform();
		const project = Symbol.for('svelte-realtime.project-notify.v1');
		const topic = '@t/a/items';
		const calls = [];
		platform[project] = (name, data, event) => {
			calls.push([name, data.id, event]);
			return data.id === 1 ? Promise.reject(new Error('async policy')) : { data: { item: data.id } };
		};
		remote[project] = () => { throw new Error('already projected'); };
		platform.trace.enabled = true;
		const replica = mockCluster().createReplica();
		try {
			await sender.activate(platform);
			await receiver.activate(remote);
			if (label === 'sharded') await receiver.follow(topic);
			bridge = createNotifyBridge(replica, {
				channel: 'changes', multiListener: 'advisory', lockId: 321, gapTopics: []
			});
			const wrapped = sender.wrap(platform);
			await bridge.activate(wrapped);
			wrapped[project] = () => null;
			replica._simulate('changes', JSON.stringify({ topic, event: 'changed', data: { id: 0 } }));
			delete wrapped[project];
			for (const id of [1, 2]) replica._simulate('changes', JSON.stringify({
				topic, event: 'changed', traceparent: TRACE_A, data: { id, private: 'omit' }
			}));
			await vi.waitFor(() => expect(remote.published).toHaveLength(1));
			expect(remote.published[0]).toMatchObject({ topic, event: 'changed' });
			expect(remote.published[0].data).toEqual({ item: 2 });
			expect(calls).toEqual([[topic, 1, 'changed'], [topic, 2, 'changed']]);
		} finally {
			await bridge?.deactivate();
			await Promise.all([sender.deactivate(), receiver.deactivate()]);
		}
	});

	describe('source gap recovery', () => {
		for (const [label, createBus] of [['ordinary', createPubSubBus], ['sharded', createShardedBus]]) {
			for (const traced of [false, true]) {
				it(`relays the advisory gap once on the ${label} bus with tracing=${traced} and no local listener`, async () => {
					vi.useFakeTimers();
					const redis = mockRedisClient('notify-gap:');
					const sender = createBus(redis);
					const receiver = createBus(redis);
					const remote = mockPlatform();
					platform.trace.enabled = traced;
					if (traced) platform.traceContext = { traceparent: TRACE_A };
					const topic = '@t/a/items';
					try {
						await sender.activate(platform);
						await receiver.activate(remote);
						if (label === 'sharded') await receiver.follow(topic);
						const wrapped = sender.wrap(platform);
						expect(platform.subscribers(topic)).toBe(0);
						expect(wrapped.publish(topic, 'changed', null, { seq: false })).toBe(false);
						expect(wrapped.publish(topic, '__realtime.gap', null, { seq: false, relay: false })).toBe(false);
						bridge = createNotifyBridge(mockCluster().createReplica(), {
							channel: 'changes', multiListener: 'advisory', lockId: 321, gapTopics: [topic]
						});
						await bridge.activate(wrapped);
						await vi.advanceTimersByTimeAsync(5000);
						const notices = remote.published.filter(item => item.event === '__realtime.gap');
						expect(notices).toEqual([{
							topic, event: '__realtime.gap',
							data: { source: 'postgres-notify', reason: 'leader-handover' },
							options: { relay: false, seq: false, jitterMs: 1000 }
						}]);
					} finally {
						await bridge?.deactivate();
						await Promise.all([sender.deactivate(), receiver.deactivate()]);
						vi.useRealTimers();
					}
				});
			}
		}

		it('keeps recovery local and scoped to previously observed concrete application topics', async () => {
			vi.useFakeTimers();
			try {
				const replica = mockCluster().createReplica();
				bridge = createNotifyBridge(replica, { channel: 'changes', reconnectInterval: 10, allowSystemTopics: true });
				await bridge.activate(platform);
				replica._simulate('changes', JSON.stringify({ topic: '@t/a/items', event: 'changed' }));
				replica._simulate('changes', JSON.stringify({ topic: '__private', event: 'changed' }));
				replica._simulate('changes', JSON.stringify({ topic: 'other', event: '__realtime.gap', data: { source: 'foreign' } }));
				expect(platform.published.map(item => item.topic)).toEqual(['@t/a/items', '__private']);
				replica._killConnection();
				await vi.advanceTimersByTimeAsync(50);
				const notices = platform.published.filter(item => item.event === '__realtime.gap');
				expect(notices).toEqual([{ topic: '@t/a/items', event: '__realtime.gap', data: { source: 'postgres-notify', reason: 'reconnect' }, options: { relay: false, seq: false, jitterMs: 1000 } }]);
			} finally { await bridge?.deactivate(); vi.useRealTimers(); }
		});

		it('retries refused topics across bounded turns and suppresses duplicates and malformed provider entries', async () => {
			vi.useFakeTimers();
			try {
				const replica = mockCluster().createReplica();
				const topics = Array.from({ length: 270 }, (_, i) => '@t/a/items/' + i);
				const provider = vi.fn().mockRejectedValueOnce(new Error('catalog unavailable')).mockResolvedValue([...topics, topics[0], '__realtime', null]);
				bridge = createNotifyBridge(replica, { channel: 'changes', multiListener: 'advisory', lockId: 321, gapTopics: provider });
				const calls = [];
				platform.publish = (topic, event, data, options) => { calls.push({ topic, event, data, options }); return topic !== topics[0]; };
				await bridge.activate(platform);
				await vi.advanceTimersByTimeAsync(5000);
				expect(provider).toHaveBeenCalledTimes(2);
				expect(calls.filter(call => call.topic === topics[0])).toHaveLength(5);
				expect(calls.filter(call => call.topic !== topics[0]).map(call => call.topic)).toEqual(topics.slice(1));
				expect(calls[0]).toEqual({ topic: topics[0], event: '__realtime.gap', data: { source: 'postgres-notify', reason: 'leader-handover' }, options: { seq: false, jitterMs: 1000 } });
			} finally { await bridge?.deactivate(); vi.useRealTimers(); }
		});

		it('cancels a late catalog result on deactivate', async () => {
			vi.useFakeTimers();
			try {
				let resolve;
				const provider = vi.fn(() => new Promise(yes => { resolve = yes; }));
				bridge = createNotifyBridge(mockCluster().createReplica(), { channel: 'changes', multiListener: 'advisory', lockId: 321, gapTopics: provider });
				await bridge.activate(platform);
				await vi.advanceTimersByTimeAsync(1);
				expect(provider).toHaveBeenCalledTimes(1);
				await bridge.deactivate(); resolve(['private-previous-tenant']);
				await vi.advanceTimersByTimeAsync(5000);
				expect(platform.published).toHaveLength(0);
			} finally { await bridge?.deactivate(); vi.useRealTimers(); }
		});

		it('reports a persistently failing provider once and publishes after a later recovery', async () => {
			vi.useFakeTimers();
			const sink = captureRegistered();
			try {
				const provider = vi.fn().mockRejectedValue(new Error('private data from catalog dependency'));
				bridge = createNotifyBridge(mockCluster().createReplica(), {
					channel: 'changes', multiListener: 'advisory', lockId: 321, gapTopics: provider
				});
				await bridge.activate(platform);
				await vi.advanceTimersByTimeAsync(1500);
				expect(provider).toHaveBeenCalledTimes(5);
				expect(sink.ids()).toEqual([EXTENSIONS_ERROR_IDS.POSTGRES_NOTIFY_GAP_TOPICS]);
				expect(sink.records[0].attributes).toEqual({ channel: 'changes', reason: 'leader-handover', attempts: 5 });
				expect(JSON.stringify(sink.records)).not.toContain('private data');
				expect(platform.published).toHaveLength(0);

				await vi.advanceTimersByTimeAsync(65000);
				expect(provider).toHaveBeenCalledTimes(10);
				expect(sink.ids()).toHaveLength(1);
				provider.mockResolvedValue(['@t/a/items']);
				const publish = vi.spyOn(platform, 'publish').mockReturnValue(true);
				await vi.advanceTimersByTimeAsync(30000);
				expect(publish).toHaveBeenCalledExactlyOnceWith('@t/a/items', '__realtime.gap',
					{ source: 'postgres-notify', reason: 'leader-handover' }, { seq: false, jitterMs: 1000 });
				await vi.advanceTimersByTimeAsync(30000);
				expect(provider).toHaveBeenCalledTimes(11);
			} finally {
				await bridge?.deactivate();
				sink.stop();
				vi.useRealTimers();
			}
		});

		it('retains recently active observed topics over older idle topics at the 8192 cap', async () => {
			vi.useFakeTimers();
			try {
				const replica = mockCluster().createReplica();
				bridge = createNotifyBridge(replica, { channel: 'changes', reconnectInterval: 10 });
				await bridge.activate(platform);
				replica._simulate('changes', JSON.stringify({ topic: 'hot', event: 'changed' }));
				replica._simulate('changes', JSON.stringify({ topic: 'cold', event: 'changed' }));
				for (let i = 0; i < 4000; i++) {
					replica._simulate('changes', JSON.stringify({ topic: 't/' + i, event: 'changed' }));
				}
				// Re-observing 'hot' refreshes its recency ahead of 'cold'.
				replica._simulate('changes', JSON.stringify({ topic: 'hot', event: 'changed' }));
				for (let i = 4000; i < 8191; i++) {
					replica._simulate('changes', JSON.stringify({ topic: 't/' + i, event: 'changed' }));
				}
				platform.reset();
				replica._killConnection();
				await vi.advanceTimersByTimeAsync(500);
				const noticed = new Set(platform.published.filter(item => item.event === '__realtime.gap').map(item => item.topic));
				expect(noticed.has('hot')).toBe(true);
				expect(noticed.has('cold')).toBe(false);
				expect(noticed.size).toBe(8192);
			} finally { await bridge?.deactivate(); vi.useRealTimers(); }
		});
	});

	describe('createNotifyBridge', () => {
		it('throws if channel is missing', () => {
			expect(() => createNotifyBridge(client)).toThrow('non-empty string');
			expect(() => createNotifyBridge(client, {})).toThrow('non-empty string');
		});

		it('throws if channel is empty', () => {
			expect(() => createNotifyBridge(client, { channel: '' })).toThrow('non-empty string');
		});

		it('returns a bridge with expected API', () => {
			bridge = createNotifyBridge(client, { channel: 'test' });
			expect(typeof bridge.activate).toBe('function');
			expect(typeof bridge.deactivate).toBe('function');
		});

		it('throws on negative reconnectInterval', () => {
			expect(() => createNotifyBridge(client, { channel: 'x', reconnectInterval: -1 }))
				.toThrow('non-negative');
		});

		it('throws on non-function parse', () => {
			expect(() => createNotifyBridge(client, { channel: 'x', parse: 'bad' }))
				.toThrow('parse must be a function');
		});

		it('rejects channel names with shapes Postgres would refuse without quoting', () => {
			expect(() => createNotifyBridge(client, { channel: 'has space' }))
				.toThrow(/must match/);
			expect(() => createNotifyBridge(client, { channel: 'with-dash' }))
				.toThrow(/must match/);
			expect(() => createNotifyBridge(client, { channel: 'with.dot' }))
				.toThrow(/must match/);
			expect(() => createNotifyBridge(client, { channel: '1startswithdigit' }))
				.toThrow(/must match/);
			expect(() => createNotifyBridge(client, { channel: 'with"quote' }))
				.toThrow(/must match/);
		});

		it('rejects channel names in reserved Postgres namespaces', () => {
			expect(() => createNotifyBridge(client, { channel: 'pg_internal' }))
				.toThrow(/reserved Postgres namespace/);
			expect(() => createNotifyBridge(client, { channel: 'information_schema_table' }))
				.toThrow(/reserved Postgres namespace/);
		});

		it('accepts well-formed channel names up to 63 bytes and rejects longer names', () => {
			expect(() => createNotifyBridge(client, { channel: 'updates' })).not.toThrow();
			expect(() => createNotifyBridge(client, { channel: 'table_changes' })).not.toThrow();
			expect(() => createNotifyBridge(client, { channel: '_internal' })).not.toThrow();
			expect(() => createNotifyBridge(client, { channel: 'CamelCase123' })).not.toThrow();
			expect(() => createNotifyBridge(client, { channel: 'a'.repeat(63) })).not.toThrow();
			expect(() => createNotifyBridge(client, { channel: 'a'.repeat(64) })).toThrow(/63-byte identifier limit/);
		});
	});

	describe('activate', () => {
		it('runs LISTEN on the channel', async () => {
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform);

			const queries = client._getQueries();
			expect(queries.some((q) => q === 'LISTEN "changes"')).toBe(true);
		});

		it('is idempotent', async () => {
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform);
			await bridge.activate(platform);
			// Should not throw or double-listen
		});
	});

	describe('activate - failure handling', () => {
		it('with autoReconnect:false, can retry activate after failure', async () => {
			const failClient = mockPgClient({ failConnect: true });
			bridge = createNotifyBridge(failClient, {
				channel: 'changes',
				autoReconnect: false
			});

			// First activate should throw
			await expect(bridge.activate(platform)).rejects.toThrow('connection refused');

			// Should be able to call activate again (not stuck)
			await expect(bridge.activate(platform)).rejects.toThrow('connection refused');
			// The point is it doesn't silently return - it actually retries
		});
	});

	describe('notification forwarding', () => {
		it('forwards parsed notifications to platform.publish() with relay: false', async () => {
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform);

			client._simulate('changes', JSON.stringify({
				topic: 'messages',
				event: 'created',
				data: { id: 1, text: 'hello' }
			}));

			expect(platform.published).toHaveLength(1);
			expect(platform.published[0]).toEqual({
				topic: 'messages',
				event: 'created',
				data: { id: 1, text: 'hello' },
				options: { relay: false }
			});
		});

		it('forwards notifications when a custom counter changes the labels it receives', async () => {
			const channels = [];
			const counter = () => ({ inc(labels) { if (labels) channels.push(labels.channel += '!'); } });
			bridge = createNotifyBridge(client, { channel: 'changes', metrics: { counter } });
			await bridge.activate(platform);
			for (let n = 1; n <= 2; n++) client._simulate('changes', JSON.stringify({ topic: 'messages', event: 'created', data: n }));
			expect(platform.published.map(event => event.data)).toEqual([1, 2]);
			expect(channels).toEqual(['changes!', 'changes!']);
		});

		it('delivers inside a consumer operation parented on the carrier, outside application data', async () => {
			platform.trace.enabled = true;
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform);
			client._simulate('changes', JSON.stringify({
				topic: 'messages',
				event: 'created',
				data: { traceparent: 'application-data' },
				traceparent: TRACE_A,
				tracestate: 'vendor=value'
			}));
			// Transport fields never become application data or a publish option.
			expect(platform.published[0]).toEqual({
				topic: 'messages',
				event: 'created',
				data: { traceparent: 'application-data' },
				options: { relay: false }
			});
			expect(platform.traceOperations).toEqual([{
				name: 'postgres.notify.receive',
				options: {
					kind: 'consumer',
					parent: { traceparent: TRACE_A, tracestate: 'vendor=value' },
					attributes: { 'messaging.system': 'postgresql' }
				}
			}]);
		});

		it('parents on the traceContext a custom parser returns, over trace fields on the result itself', async () => {
			const OTHER = '00-fedcba9876543210fedcba9876543210-fedcba9876543210-01';
			platform.trace.enabled = true;
			let explicit = { traceparent: OTHER };
			bridge = createNotifyBridge(client, {
				channel: 'changes',
				parse: (payload) => {
					const row = JSON.parse(payload);
					return { topic: row.topic, event: 'changed', data: row.id, traceparent: TRACE_A, traceContext: explicit };
				}
			});
			await bridge.activate(platform);

			client._simulate('changes', JSON.stringify({ topic: 'rows', id: 7 }));
			expect(platform.published[0]).toEqual({ topic: 'rows', event: 'changed', data: 7, options: { relay: false } });
			expect(platform.traceOperations.map((op) => op.options.parent)).toEqual([{ traceparent: OTHER }]);

			// An explicit null clears inherited context even when the result carries one.
			explicit = null;
			client._simulate('changes', JSON.stringify({ topic: 'rows', id: 8 }));
			expect(platform.traceOperations.map((op) => op.options.parent)).toEqual([{ traceparent: OTHER }]);
			expect(platform.traceRestored).toEqual([null]);
		});

		it('ignores carrier fields on a Platform without a tracing provider', async () => {
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform);
			client._simulate('changes', JSON.stringify({
				topic: 'messages', event: 'created', data: 1, traceparent: TRACE_A
			}));
			expect(platform.published[0].options).toEqual({ relay: false });
			expect(platform.traceOperations).toEqual([]);
			expect(platform.traceRestored).toEqual([]);
		});

		it('measures the near-limit warning in bytes, the unit Postgres caps NOTIFY in', async () => {
			const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform);
			// 2600 three-byte characters: 7800 bytes, well under 7500 characters.
			const payload = JSON.stringify({ topic: 'messages', event: 'created', data: String.fromCharCode(0x20ac).repeat(2600) });
			client._simulate('changes', payload);
			const line = warn.mock.calls.map((call) => call[0]).find((text) => text.includes('postgres.notify.payload-near-limit'));
			expect(line).toBeDefined();
			expect(JSON.parse(line.slice(line.indexOf('{'))).attributes.bytes).toBe(Buffer.byteLength(payload, 'utf8'));
			warn.mockRestore();
		});

		it('drops invalid transport context while preserving delivery', async () => {
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform);
			client._simulate('changes', JSON.stringify({
				topic: 'messages',
				event: 'created',
				data: 1,
				traceparent: 'not-a-traceparent'
			}));
			expect(platform.published[0].options).toEqual({ relay: false });
		});

		it('skips notifications on wrong channel', async () => {
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform);

			client._simulate('other_channel', JSON.stringify({
				topic: 'x', event: 'y', data: null
			}));

			expect(platform.published).toHaveLength(0);
		});

		it('filters malformed event names before dispatching a notification', async () => {
			const received = vi.spyOn(platform, 'deliverReceived');
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform);
			for (const event of ['bad"quote', 'bad\nline', 'created']) {
				client._simulate('changes', JSON.stringify({ topic: 'orders', event, data: 1 }));
			}
			expect(received.mock.calls.map(args => args[1])).toEqual(['created']);
		});

		it('skips malformed JSON', async () => {
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform);

			client._simulate('changes', 'not-json');
			expect(platform.published).toHaveLength(0);
		});

		it('skips payloads missing topic or event', async () => {
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform);

			client._simulate('changes', JSON.stringify({ data: 'no topic or event' }));
			expect(platform.published).toHaveLength(0);
		});

		it('uses custom parse function', async () => {
			bridge = createNotifyBridge(client, {
				channel: 'changes',
				parse: (payload) => {
					const row = JSON.parse(payload);
					return { topic: row.table, event: row.op, data: row.record };
				}
			});
			await bridge.activate(platform);

			client._simulate('changes', JSON.stringify({
				table: 'users',
				op: 'insert',
				record: { id: 42 }
			}));

			expect(platform.published).toHaveLength(1);
			expect(platform.published[0]).toEqual({
				topic: 'users',
				event: 'insert',
				data: { id: 42 },
				options: { relay: false }
			});
		});

		it('skips when custom parse returns null', async () => {
			bridge = createNotifyBridge(client, {
				channel: 'changes',
				parse: () => null
			});
			await bridge.activate(platform);

			client._simulate('changes', 'anything');
			expect(platform.published).toHaveLength(0);
		});

		it('reports a throwing custom parser by name and code only, since its message can quote the payload', async () => {
			const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});
			bridge = createNotifyBridge(client, {
				channel: 'changes',
				parse: (payload) => { const row = JSON.parse(payload); return { topic: 'rows', event: 'changed', data: row }; }
			});
			await bridge.activate(platform);

			// A payload that is not JSON: V8's SyntaxError quotes the start of it.
			const payload = 'user alice@example.com joined';
			let quoted = '';
			try { JSON.parse(payload); } catch (err) { quoted = err.message; }
			expect(quoted).toContain('alice');

			client._simulate('changes', payload);
			expect(platform.published).toHaveLength(0);
			expect(warnSpy).toHaveBeenCalledOnce();
			const line = warnSpy.mock.calls[0][0];
			expect(line).toMatch(/^\[lantean\/diagnostic source=svelte-adapter-uws-extensions component=runtime\.postgres\.notify event=postgres\.notify\.parse\.failed severity=warn\]/);
			const record = JSON.parse(line.slice(line.indexOf('{')));
			expect(record.attributes).toEqual({ channel: 'changes', error: { name: 'SyntaxError', code: null, message: '<redacted>' } });
			expect(line).not.toContain('alice');
			warnSpy.mockRestore();
		});

		it.each(['deliverReceived', 'publish'])('escapes a %s failure while delivering a parsed notification', async (method) => {
			const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});
			const hostile = 'bad ' + String.fromCodePoint(0x85, 0x202e, 0x5e9);
			platform[method] = () => { throw new Error(hostile); };
			bridge = createNotifyBridge(client, {
				platformContract: method === 'publish' ? mockPlatformContractWithout('deliverReceived') : undefined,
				channel: 'changes',
				parse: () => ({ topic: 'rows', event: 'changed', data: 1 })
			});
			await bridge.activate(platform);

			client._simulate('changes', 'whatever');
			expect(warnSpy).toHaveBeenCalledOnce();
			const line = warnSpy.mock.calls[0][0];
			expect(line).toMatch(/^\[lantean\/diagnostic source=svelte-adapter-uws-extensions component=runtime\.postgres\.notify event=postgres\.notify\.parse\.failed severity=warn\]/);
			expect(line).not.toMatch(/[\u0000-\u001f\u007f-\uffff]/);
			const record = JSON.parse(line.slice(line.indexOf('{')));
			expect(record.attributes).toEqual({ channel: 'changes', error: { name: 'Error', code: null, message: hostile } });
			warnSpy.mockRestore();
		});

		it('does not log warning when default parser encounters bad JSON', async () => {
			const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform);

			client._simulate('changes', 'not-json');
			expect(platform.published).toHaveLength(0);
			// Default parser handles errors silently via its own try/catch
			const notifyWarns = warnSpy.mock.calls.filter(
				(c) => c[0] && typeof c[0] === 'string' && c[0].includes('parse error')
			);
			expect(notifyWarns).toHaveLength(0);
			warnSpy.mockRestore();
		});
	});

	describe('activate - platform update', () => {
		it('second activate() with a different platform updates the forwarding target', async () => {
			const platform1 = mockPlatform();
			const platform2 = mockPlatform();

			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform1);

			// Second activate - idempotent for the listener, but updates platform
			await bridge.activate(platform2);

			client._simulate('changes', JSON.stringify({
				topic: 'messages',
				event: 'created',
				data: { id: 1 }
			}));

			// Should forward through platform2, not platform1
			expect(platform2.published).toHaveLength(1);
			expect(platform2.published[0].topic).toBe('messages');
			expect(platform1.published).toHaveLength(0);
		});
	});

	describe('deactivate', () => {
		it('closes its dedicated session without another query', async () => {
			const end = vi.spyOn(client._mockClient, 'end');
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform);
			await bridge.deactivate();

			const queries = client._getQueries();
			expect(queries).toEqual([expect.stringMatching(/^LISTEN "svti_notify_probe_[0-9a-f]{32}"$/), expect.stringMatching(/^UNLISTEN "svti_notify_probe_/), 'LISTEN "changes"']);
			expect(end).toHaveBeenCalledTimes(1);
		});

		it('is safe to call without activate', async () => {
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.deactivate(); // should not throw
		});

		it('stops forwarding after deactivate', async () => {
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform);
			await bridge.deactivate();

			client._simulate('changes', JSON.stringify({
				topic: 'x', event: 'y', data: null
			}));

			expect(platform.published).toHaveLength(0);
		});
	});

	describe('breaker accounting', () => {
		it('records failure() when LISTEN connection error fires', async () => {
			const listeners = new Map(), listening = new Set();
			const testClient = {
				pool: {},
				createClient() {
					return {
						on(ev, fn) {
							if (!listeners.has(ev)) listeners.set(ev, []);
							listeners.get(ev).push(fn);
						},
						removeListener(ev, fn) {
							const arr = listeners.get(ev);
							if (arr) { const i = arr.indexOf(fn); if (i !== -1) arr.splice(i, 1); }
						},
						async connect() {},
						async query(text) { trackListen(listening, text); return { rows: [], rowCount: 0 }; },
						async end() {}
					};
				},
				query: probeRoute(listening, (channel, payload) => { for (const fn of listeners.get('notification') || []) fn({ channel, payload }); }),
				async end() {}
			};

			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const b = createNotifyBridge(testClient, {
				channel: 'ch',
				breaker,
				autoReconnect: false
			});
			await b.activate(platform);

			expect(breaker.failures).toBe(0);
			const errorFns = listeners.get('error') || [];
			expect(errorFns.length).toBeGreaterThan(0);
			const sink = captureRegistered();
			try {
				errorFns[0](new Error('connection lost'));
			} finally {
				sink.stop();
			}
			expect(breaker.failures).toBe(1);
			expect(sink.ids()).toEqual([EXTENSIONS_ERROR_IDS.POSTGRES_NOTIFY_CONNECTION]);
			expect(sink.records[0].attributes).toEqual({
				channel: 'ch',
				error: { name: 'Error', code: null, message: 'connection lost' }
			});

			breaker.destroy();
		});

		it('records success() when activate connect succeeds', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			bridge = createNotifyBridge(client, {
				channel: 'changes',
				breaker,
				autoReconnect: false
			});
			breaker.failure();
			expect(breaker.failures).toBe(1);

			await bridge.activate(platform);
			expect(breaker.failures).toBe(0);

			breaker.destroy();
		});

		it('records failure() when activate connect fails', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const failClient = mockPgClient({ failConnect: true });
			bridge = createNotifyBridge(failClient, {
				channel: 'changes',
				breaker,
				autoReconnect: false
			});

			await expect(bridge.activate(platform)).rejects.toThrow('connection refused');
			expect(breaker.failures).toBe(1);

			breaker.destroy();
		});
	});

	describe('advisory leader election', () => {
		it('rejects multiListener with an unknown value', () => {
			expect(() => createNotifyBridge(client, {
				channel: 'changes',
				multiListener: 'leader'
			})).toThrow("multiListener must be 'all' or 'advisory'");
		});

		it('requires lockId in advisory mode', () => {
			expect(() => createNotifyBridge(client, {
				channel: 'changes',
				multiListener: 'advisory',
				gapTopics: []
			})).toThrow('lockId is required');
		});

		it('requires gapTopics in advisory mode', () => {
			expect(() => createNotifyBridge(client, {
				channel: 'changes',
				multiListener: 'advisory',
				lockId: 42
			})).toThrow('gapTopics is required');
			expect(() => createNotifyBridge(client, {
				channel: 'changes',
				multiListener: 'advisory',
				lockId: 42,
				gapTopics: null
			})).toThrow('gapTopics is required');
			expect(() => createNotifyBridge(client, {
				channel: 'changes',
				multiListener: 'advisory',
				lockId: 42,
				gapTopics: /** @type {any} */ ('orders')
			})).toThrow('gapTopics must be an array of application topics or a function');
			expect(() => createNotifyBridge(client, {
				channel: 'changes',
				multiListener: 'advisory',
				lockId: 42,
				gapTopics: ['__sys']
			})).toThrow('gapTopics must contain valid application topics');
		});

		it('rejects non-positive pollInterval', () => {
			expect(() => createNotifyBridge(client, {
				channel: 'changes',
				multiListener: 'advisory',
				lockId: 1,
				gapTopics: [],
				pollInterval: 0
			})).toThrow('pollInterval must be a positive number');
		});

		it('first replica acquires the lock and runs LISTEN', async () => {
			const cluster = mockCluster();
			const a = cluster.createReplica();
			bridge = createNotifyBridge(a, {
				channel: 'changes',
				multiListener: 'advisory',
				lockId: 42,
				gapTopics: []
			});
			await bridge.activate(platform);

			const queries = a._getQueries();
			expect(queries.some((q) => q.text.includes('pg_try_advisory_lock'))).toBe(true);
			expect(queries.some((q) => q.text === 'LISTEN "changes"')).toBe(true);
			expect(cluster._advisoryLocks.get(42)).toBe(a._connId);
		});

		it('second replica polls but does not LISTEN while the first holds the lock', async () => {
			const cluster = mockCluster();
			const a = cluster.createReplica();
			const b = cluster.createReplica();

			const bridgeA = createNotifyBridge(a, {
				channel: 'changes', multiListener: 'advisory', lockId: 42, gapTopics: []
			});
			const bridgeB = createNotifyBridge(b, {
				channel: 'changes', multiListener: 'advisory', lockId: 42, gapTopics: []
			});

			await bridgeA.activate(platform);
			await bridgeB.activate(platform);

			expect(a._getQueries().some((q) => q.text === 'LISTEN "changes"')).toBe(true);
			expect(b._getQueries().some((q) => q.text === 'LISTEN "changes"')).toBe(false);
			expect(cluster._advisoryLocks.get(42)).toBe(a._connId);

			await bridgeA.deactivate();
			await bridgeB.deactivate();
		});

		it('leader publishes WITH relay (no relay: false) so the bus fans out', async () => {
			const cluster = mockCluster();
			const a = cluster.createReplica();
			bridge = createNotifyBridge(a, {
				channel: 'changes', multiListener: 'advisory', lockId: 42, gapTopics: []
			});
			await bridge.activate(platform);

			a._simulate('changes', JSON.stringify({
				topic: 'messages', event: 'created', data: { id: 1 }
			}));

			expect(platform.published).toHaveLength(1);
			// In advisory mode the leader must NOT pass relay: false --
			// the bus needs to fan the publish out to non-leader replicas.
			expect(platform.published[0].options).toBeUndefined();
		});

		it("'all' mode still publishes with relay: false (regression check)", async () => {
			bridge = createNotifyBridge(client, { channel: 'changes' });
			await bridge.activate(platform);
			client._simulate('changes', JSON.stringify({
				topic: 'messages', event: 'created', data: { id: 1 }
			}));
			expect(platform.published[0].options).toEqual({ relay: false });
		});

		it('promotes a follower when the leader deactivates', async () => {
			vi.useFakeTimers();
			try {
				const cluster = mockCluster();
				const a = cluster.createReplica();
				const b = cluster.createReplica();

				const bridgeA = createNotifyBridge(a, {
					channel: 'changes', multiListener: 'advisory', lockId: 42, gapTopics: [], pollInterval: 100
				});
				const bridgeB = createNotifyBridge(b, {
					channel: 'changes', multiListener: 'advisory', lockId: 42, gapTopics: [], pollInterval: 100
				});

				await bridgeA.activate(platform);
				await bridgeB.activate(platform);
				expect(cluster._advisoryLocks.get(42)).toBe(a._connId);

				await bridgeA.deactivate();
				expect(cluster._advisoryLocks.has(42)).toBe(false);

				// B's next poll picks up the lock.
				await vi.advanceTimersByTimeAsync(150);

				expect(cluster._advisoryLocks.get(42)).toBe(b._connId);
				expect(b._getQueries().some((q) => q.text === 'LISTEN "changes"')).toBe(true);

				await bridgeB.deactivate();
			} finally {
				vi.useRealTimers();
			}
		});

		it('recovers leadership when a leader connection drops', async () => {
			// On unexpected connection drop the session-scoped lock
			// auto-releases. Whether the dropped replica reconnects
			// faster than a follower polls is a race; the property
			// that matters is that some replica reacquires within
			// pollInterval ms.
			vi.useFakeTimers();
			try {
				const cluster = mockCluster();
				const a = cluster.createReplica();
				const b = cluster.createReplica();

				const bridgeA = createNotifyBridge(a, {
					channel: 'changes', multiListener: 'advisory', lockId: 42, gapTopics: [], pollInterval: 100
				});
				const bridgeB = createNotifyBridge(b, {
					channel: 'changes', multiListener: 'advisory', lockId: 42, gapTopics: [], pollInterval: 100
				});

				await bridgeA.activate(platform);
				await bridgeB.activate(platform);

				a._killConnection();
				expect(cluster._advisoryLocks.has(42)).toBe(false);

				await vi.advanceTimersByTimeAsync(200);

				expect(cluster._advisoryLocks.has(42)).toBe(true);

				await bridgeA.deactivate();
				await bridgeB.deactivate();
			} finally {
				vi.useRealTimers();
			}
		});

		it('deactivate releases the leader lock and stops polling', async () => {
			const cluster = mockCluster();
			const a = cluster.createReplica();
			bridge = createNotifyBridge(a, {
				channel: 'changes', multiListener: 'advisory', lockId: 42, gapTopics: [], pollInterval: 100
			});
			await bridge.activate(platform);
			expect(cluster._advisoryLocks.get(42)).toBe(a._connId);

			await bridge.deactivate();
			expect(cluster._advisoryLocks.has(42)).toBe(false);

			// Set bridge to undefined so afterEach doesn't double-deactivate.
			bridge = undefined;
		});
	});
});
