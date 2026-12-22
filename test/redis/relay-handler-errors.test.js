import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createCrdtCluster } from '../../src/redis/crdt.js';
import { createSmoothCluster } from '../../src/redis/smooth-cluster.js';
import { setOperationalEventSink } from '../../src/shared/diagnostic.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';

const root = fileURLToPath(new URL('../..', import.meta.url));
const crdtModuleUrl = new URL('../../src/redis/crdt.js', import.meta.url).href;
const smoothModuleUrl = new URL('../../src/redis/smooth-cluster.js', import.meta.url).href;
const mockRedisUrl = new URL('../helpers/mock-redis.js', import.meta.url).href;
const diagnosticUrl = new URL('../../src/shared/diagnostic.js', import.meta.url).href;

let cleanups = [];

afterEach(async () => {
	setOperationalEventSink(null);
	resetRuntimeEnv();
	while (cleanups.length > 0) await cleanups.pop()();
});

function runChild(script) {
	return execFileSync(process.execPath, ['--unhandled-rejections=strict', '--input-type=module', '-e', script], {
		cwd: root,
		encoding: 'utf8',
		timeout: 15_000
	});
}

describe('CRDT relay listener handler isolation', () => {
	it('catches throws from onUpdate, onSyncRequest, and onSyncReply, reports once per streak, redacts topic, and keeps listening', async () => {
		let clock = 10_000;
		setRuntimeEnv({ clock: { monotonic: () => clock } });
		const records = [];
		setOperationalEventSink((r) => records.push(r));

		const client = mockRedisClient('crdt-err:');
		const errors = [];
		const sender = createCrdtCluster(client);
		const receiver = createCrdtCluster(client, { onError: (e) => errors.push(e) });
		cleanups.push(() => sender.destroy(), () => receiver.destroy());

		const applied = [];
		receiver.onMessage({
			onUpdate: (_decl, topic, bytes) => {
				if (bytes[0] === 0xff) throw new Error(`bad update on ${topic} for topic:secret-doc`);
				applied.push(['update', topic, bytes[0]]);
			},
			onSyncRequest: (_decl, topic, sv) => {
				if (sv[0] === 0xfe) throw new Error(`bad sync request on ${topic}`);
				applied.push(['sreq', topic, sv[0]]);
			},
			onSyncReply: (_decl, topic, bytes) => {
				if (bytes[0] === 0xfd) throw new Error(`bad sync reply on ${topic}`);
				applied.push(['srep', topic, bytes[0]]);
			}
		});
		// Ensure subscriber is wired before relaying.
		await receiver.relayUpdate('topic:init', 'init-doc', new Uint8Array([1]));

		// Repeated throws within the streak window report once and redact topic/declKey.
		await sender.relayUpdate('topic:secret-doc', 'doc-secret', new Uint8Array([0xff]));
		await sender.relayUpdate('topic:secret-doc', 'doc-secret', new Uint8Array([0x01]));
		await sender.relayUpdate('topic:secret-doc', 'doc-secret', new Uint8Array([0xff]));
		await sender.requestSync('topic:secret-doc', 'doc-secret', new Uint8Array([0xfe]));
		await sender.sendSyncReply('topic:secret-doc', 'doc-secret', new Uint8Array([0xfd]), receiver.instanceId);
		await sender.relayUpdate('topic:secret-doc', 'doc-secret', new Uint8Array([0x02]));

		expect(applied).toEqual([
			['update', 'doc-secret', 1],
			['update', 'doc-secret', 2]
		]);
		expect(errors).toHaveLength(4);
		expect(records).toHaveLength(1);
		expect(records[0]).toMatchObject({
			component: 'runtime.redis.crdt',
			event: 'redis.crdt.handler.failed',
			severity: 'error',
			attributes: { handler: 'onUpdate', failures: 1 }
		});
		expect(records[0].attributes.error.message).not.toContain('doc-secret');
		expect(records[0].attributes.error.message).not.toContain('topic:secret-doc');
		expect(records[0].attributes.error.message).toContain('<redacted>');

		// After the quiet window, a new failure reports again with cumulative count.
		clock += 60_001;
		await sender.relayUpdate('topic:secret-doc', 'doc-secret', new Uint8Array([0xff]));
		expect(records).toHaveLength(2);
		expect(records[1].attributes.failures).toBe(5);
	});

	it('answers each sync request once even if a handler resolves twice and then rejects', async () => {
		const client = mockRedisClient('sync-once:');
		const channel = client.key('crdt:events');
		const observer = client.redis.duplicate();
		const errors = [];
		const receiver = createCrdtCluster(client, { onError: err => errors.push(err) });
		cleanups.push(() => observer.quit(), () => receiver.destroy());
		const replies = [];
		observer.on('message', (_, message) => {
			const frame = JSON.parse(message);
			if (frame.k === 'srep') replies.push(frame.c);
		});
		await observer.subscribe(channel);
		receiver.onMessage({
			onSyncRequest: () => ({ then(resolve, reject) { resolve(); resolve(); reject(new Error('late')); } })
		});
		await receiver.relayUpdate('decl', 'boot', new Uint8Array([1]));
		for (const h of [undefined, 'digest']) {
			await client.redis.publish(channel, JSON.stringify({
				v: 2, i: 'peer', k: 'sreq', d: 'decl', t: 'doc', sv: '', c: h ?? 'normal', a: 1, h
			}));
		}
		await new Promise(resolve => setImmediate(resolve));
		expect(replies).toEqual(['normal', 'digest']);
		expect(errors).toEqual([]);
	});

	it('sends the state an asynchronous handler gave, not what its buffer holds later', async () => {
		const client = mockRedisClient('reused-buffer:');
		const channel = client.key('crdt:events');
		const observer = client.redis.duplicate();
		const receiver = createCrdtCluster(client);
		cleanups.push(() => observer.quit(), () => receiver.destroy());
		const replies = [];
		observer.on('message', (_, message) => {
			const frame = JSON.parse(message);
			if (frame.k === 'srep') replies.push(frame.b);
		});
		await observer.subscribe(channel);
		const buffer = Buffer.from([42]);
		receiver.onMessage({
			async onSyncRequest(declKey, topic, _sv, from) {
				receiver.sendSyncReply(declKey, topic, buffer, from);
				await null;
				buffer[0] = 0;
			}
		});
		await receiver.relayUpdate('decl', 'boot', new Uint8Array([1]));
		await client.redis.publish(channel, JSON.stringify({
			v: 2, i: 'peer', k: 'sreq', d: 'decl', t: 'doc', sv: '', c: '1', a: 1, h: 'digest'
		}));
		await new Promise(resolve => setImmediate(resolve));
		expect(replies).toEqual([Buffer.from([42]).toString('base64')]);
	});

	it('survives a throwing relayed CRDT update in a real child process without crashing', () => {
		const out = runChild(`
			import { mockRedisClient } from ${JSON.stringify(mockRedisUrl)};
			import { createCrdtCluster } from ${JSON.stringify(crdtModuleUrl)};
			import { setOperationalEventSink } from ${JSON.stringify(diagnosticUrl)};

			const diagnostics = [];
			setOperationalEventSink((r) => diagnostics.push(r));
			const client = mockRedisClient('child-crdt:');
			const sender = createCrdtCluster(client);
			let errors = 0;
			const receiver = createCrdtCluster(client, {
				async onError() { errors++; throw new Error('observer failed'); }
			});
			const seen = [];
			receiver.onMessage({
				onSyncRequest() { return { get then() { throw new Error('broken thenable'); } }; },
				onUpdate: (_decl, topic, bytes) => {
					if (bytes[0] === 255) throw new TypeError('simulated handler throw on ' + topic);
					seen.push(bytes[0]);
				}
			});
			await receiver.relayUpdate('decl', 'boot', new Uint8Array([1]));
			await sender.relayUpdate('decl', 'doc-a', new Uint8Array([255]));
			await sender.relayUpdate('decl', 'doc-a', new Uint8Array([255]));
			for (const h of [undefined, 'digest']) {
				await client.redis.publish(client.key('crdt:events'), JSON.stringify({
					v: 2, i: sender.instanceId, k: 'sreq', d: 'decl', t: 'doc-a', sv: '', c: '1', a: 1, h
				}));
			}
			await sender.relayUpdate('decl', 'doc-a', new Uint8Array([7]));
			await sender.destroy();
			await receiver.destroy();
			console.log(JSON.stringify({ seen, events: diagnostics.map(d => d.event), errors }));
		`);
		const result = JSON.parse(out.trim().split(/\r?\n/).at(-1));
		expect(result).toEqual({
			seen: [7],
			events: ['redis.crdt.handler.failed'],
			errors: 4
		});
	});
});

describe('Smooth cluster relay listener handler isolation', () => {
	it('catches throws from relayed Smooth handlers, reports once per streak, redacts topic, and keeps listening', async () => {
		let clock = 20_000;
		setRuntimeEnv({ clock: { monotonic: () => clock } });
		const records = [];
		setOperationalEventSink((r) => records.push(r));

		const client = mockRedisClient('smooth-err:');
		const errors = [];
		const owner = createSmoothCluster(client);
		const peer = createSmoothCluster(client, { onError: (e) => errors.push(e) });
		cleanups.push(() => owner.destroy(), () => peer.destroy());

		const delivered = [];
		peer.onMessage({
			onBroadcast: (topic, event, data) => {
				if (event === 'cell-batch') {
					for (const entry of data.entries) {
						if (entry.remove) continue;
						delivered.push(entry.key);
					}
					return;
				}
				delivered.push(event);
			},
			onCommand: (topic, identity) => {
				if (identity === 'bad') throw new Error(`bad command on ${topic}`);
				delivered.push('cmd:' + identity);
			}
		});

		// Acquire lease so owner can relay fenced broadcasts and peer initializes its subscriber.
		const lease = await owner.acquireOwner('__smooth:arena');
		expect(lease?.epoch).toBeTruthy();
		await peer.relayLeave('__smooth:arena', 'warmup', peer.instanceId);

		// Relay a cell-batch with a null entry (triggers TypeError in handler), then another, then a valid broadcast.
		owner.relayBroadcast('__smoothcell:arena#0,0', 'cell-batch', { entries: [null] }, undefined, 1, lease.epoch);
		owner.relayBroadcast('__smoothcell:arena#0,0', 'cell-batch', { entries: [null] }, undefined, 2, lease.epoch);
		owner.relayBroadcast('__smooth:arena', 'update', { key: 'p1', data: { x: 1 } }, undefined, 3, lease.epoch);
		await new Promise((r) => setTimeout(r, 25));

		expect(delivered).toContain('update');
		expect(errors.length).toBeGreaterThanOrEqual(2);
		expect(records).toHaveLength(1);
		expect(records[0]).toMatchObject({
			component: 'runtime.redis.smooth',
			event: 'redis.smooth.handler.failed',
			severity: 'error',
			attributes: { handler: 'onBroadcast', failures: 1 }
		});
		expect(records[0].attributes.error.message).not.toContain('__smoothcell:arena#0,0');

		// After quiet window, a throwing onCommand reports again.
		clock += 60_001;
		await owner.relayCommand('__smooth:arena', 'bad', owner.instanceId, [{ id: 1, cmd: {} }]);
		await owner.relayCommand('__smooth:arena', 'good', owner.instanceId, [{ id: 2, cmd: {} }]);
		expect(delivered).toContain('cmd:good');
		expect(records).toHaveLength(2);
		expect(records[1].attributes.handler).toBe('onCommand');
		expect(records[1].attributes.error.message).not.toContain('__smooth:arena');
	});

	it('catches throws from onSync, onSyncReply, onAck, onLeave, and onShoot and keeps listening', async () => {
		let clock = 100_000;
		setRuntimeEnv({ clock: { monotonic: () => clock } });
		const records = [];
		setOperationalEventSink((r) => records.push(r));

		const client = mockRedisClient('smooth-all:');
		const owner = createSmoothCluster(client);
		const peer = createSmoothCluster(client);
		cleanups.push(() => owner.destroy(), () => peer.destroy());

		const seen = [];
		peer.onMessage({
			onSync: () => { throw new Error('sync boom'); },
			onSyncReply: () => { throw new Error('syncReply boom'); },
			onAck: () => { throw new Error('ack boom'); },
			onLeave: () => { throw new Error('leave boom'); },
			onShoot: () => { throw new Error('shoot boom'); },
			onBroadcast: (_t, event) => seen.push(event)
		});

		const lease = await owner.acquireOwner('__smooth:room');
		expect(lease?.epoch).toBeTruthy();
		await peer.relayLeave('__smooth:room', 'warmup', peer.instanceId);

		const waitFlush = () => new Promise((r) => setTimeout(r, 15));
		owner.requestSync('__smooth:room', 'u1', owner.instanceId, 'corr-1');
		await waitFlush();
		clock += 60_001;
		owner.sendSyncReply('__smooth:room', 'corr-1', peer.instanceId, { ack: 1, states: [] }, lease.epoch);
		await waitFlush();
		clock += 60_001;
		owner.relayAck('__smooth:room', 'u1', peer.instanceId, { id: 1, state: {}, t: 1 }, lease.epoch);
		await waitFlush();
		clock += 60_001;
		owner.relayLeave('__smooth:room', 'u1', owner.instanceId);
		await waitFlush();
		clock += 60_001;
		owner.relayShoot('__smooth:room', 'u1', owner.instanceId, { cmd: {}, reach: 10 });
		await waitFlush();
		owner.relayBroadcast('__smooth:room', 'alive', {}, undefined, 1, lease.epoch);
		await waitFlush();

		expect(seen).toEqual(['alive']);
		expect(records.map((r) => r.attributes.handler)).toEqual(['onSync', 'onSyncReply', 'onAck', 'onLeave', 'onShoot']);
	});

	it('survives an offending relayed Smooth cell-batch frame in a real child process without crashing', () => {
		const out = runChild(`
			import { mockRedisClient } from ${JSON.stringify(mockRedisUrl)};
			import { createSmoothCluster } from ${JSON.stringify(smoothModuleUrl)};
			import { setOperationalEventSink } from ${JSON.stringify(diagnosticUrl)};

			const diagnostics = [];
			setOperationalEventSink((r) => diagnostics.push(r));
			const client = mockRedisClient('child-smooth:');
			const owner = createSmoothCluster(client);
			let errors = 0;
			const peer = createSmoothCluster(client, {
				async onError() { errors++; throw new Error('observer failed'); }
			});
			const delivered = [];
			peer.onMessage({
				onBroadcast: (_topic, event, data) => {
					if (event === 'broken-result') return { get then() { throw new Error('broken thenable'); } };
					if (event === 'cell-batch') {
						for (const entry of data.entries) {
							if (entry.remove) continue;
							delivered.push(entry.key);
						}
						return;
					}
					delivered.push(event);
				}
			});
			const lease = await owner.acquireOwner('__smooth:world');
			await peer.relayLeave('__smooth:world', 'warmup', peer.instanceId);
			owner.relayBroadcast('__smoothcell:world#0,0', 'cell-batch', { entries: [null] }, undefined, 1, lease.epoch);
			owner.relayBroadcast('__smoothcell:world#0,0', 'cell-batch', { entries: [null] }, undefined, 2, lease.epoch);
			owner.relayBroadcast('__smooth:world', 'broken-result', {}, undefined, 3, lease.epoch);
			owner.relayBroadcast('__smooth:world', 'update', { key: 'ok', data: { x: 2 } }, undefined, 4, lease.epoch);
			await new Promise((r) => setTimeout(r, 30));
			await owner.destroy();
			await peer.destroy();
			console.log(JSON.stringify({ delivered, events: diagnostics.map(d => d.event), errors }));
		`);
		const result = JSON.parse(out.trim().split(/\r?\n/).at(-1));
		expect(result).toEqual({
			delivered: ['update'],
			events: ['redis.smooth.handler.failed'],
			errors: 3
		});
	});

	it('survives an onError that rejects when the relay cannot subscribe', () => {
		const out = runChild(`
			import { mockRedisClient } from ${JSON.stringify(mockRedisUrl)};
			import { createCrdtCluster } from ${JSON.stringify(crdtModuleUrl)};
			import { createSmoothCluster } from ${JSON.stringify(smoothModuleUrl)};

			const client = mockRedisClient('child-refused:');
			const duplicate = client.duplicate.bind(client);
			client.duplicate = (options) => {
				const connection = duplicate(options);
				connection.subscribe = () => Promise.reject(new Error('NOPERM'));
				return connection;
			};
			const errors = [];
			const onError = (name) => async (err) => { errors.push(name + ' ' + err.message); throw new Error('observer failed'); };
			const documents = createCrdtCluster(client, { onError: onError('document') });
			const rooms = createSmoothCluster(client, { onError: onError('room') });
			documents.onMessage({});
			rooms.onMessage({});
			await documents.relayUpdate('decl', 'doc', new Uint8Array([1]));
			await rooms.relayLeave('__smooth:room', 'id', 'peer');
			await new Promise((resolve) => setTimeout(resolve, 20));
			await documents.destroy();
			await rooms.destroy();
			console.log(JSON.stringify([...new Set(errors)].sort()));
		`);
		expect(JSON.parse(out.trim().split(/\r?\n/).at(-1))).toEqual(['document NOPERM', 'room NOPERM']);
	});

	it('catches async rejecting handlers in CRDT and Smooth without unhandled rejections', async () => {
		const unhandled = [];
		const onUnhandled = (reason) => unhandled.push(reason);
		process.on('unhandledRejection', onUnhandled);
		const records = [];
		setOperationalEventSink((r) => records.push(r));
		try {
			const client = mockRedisClient('async-err:');
			const crdtA = createCrdtCluster(client);
			const crdtB = createCrdtCluster(client);
			const smoothA = createSmoothCluster(client);
			const smoothB = createSmoothCluster(client);
			cleanups.push(() => crdtA.destroy(), () => crdtB.destroy(), () => smoothA.destroy(), () => smoothB.destroy());

			crdtB.onMessage({
				onUpdate: async () => { throw new Error('async crdt boom'); }
			});
			smoothB.onMessage({
				onCommand: async () => { throw new Error('async smooth boom for user-secret-99'); }
			});
			await crdtB.relayUpdate('doc', 'doc:1', new Uint8Array([1]));
			await crdtA.relayUpdate('doc', 'doc:1', new Uint8Array([2]));
			await smoothB.relayLeave('__smooth:arena', 'warmup', smoothB.instanceId);
			await smoothA.relayCommand('__smooth:arena', 'user-secret-99', smoothA.instanceId, [{ id: 1, cmd: {} }]);
			await new Promise((r) => setTimeout(r, 30));

			expect(unhandled).toEqual([]);
			expect(records.map((r) => r.event)).toEqual(['redis.crdt.handler.failed', 'redis.smooth.handler.failed']);
			expect(records[1].attributes.error.message).not.toContain('user-secret-99');
		} finally {
			process.removeListener('unhandledRejection', onUnhandled);
		}
	});

	it('does not publish an empty sync reply or settle a round when CRDT sync handlers throw', async () => {
		const records = [];
		setOperationalEventSink((r) => records.push(r));
		const client = mockRedisClient('crdt-sync-throw:');
		const requester = createCrdtCluster(client);
		const responder = createCrdtCluster(client);
		cleanups.push(() => requester.destroy(), () => responder.destroy());

		const publishedEnvelopes = [];
		const origPublish = client.redis.publish.bind(client.redis);
		client.redis.publish = (ch, msg) => {
			try { publishedEnvelopes.push(JSON.parse(msg)); } catch {}
			return origPublish(ch, msg);
		};

		let syncRepliesReceived = 0;
		requester.onMessage({
			onSyncReply: () => {
				syncRepliesReceived++;
				throw new Error('reply merge failed');
			}
		});
		responder.onMessage({
			onSyncRequest: () => {
				throw new Error('sync request failed');
			}
		});
		await requester.relayUpdate('doc', 'doc:sync', new Uint8Array([1]));
		await responder.relayUpdate('doc', 'doc:sync', new Uint8Array([2]));
		publishedEnvelopes.length = 0;

		// Send a sync request with `a: 1` (counted resync round); throwing onSyncRequest must NOT emit an empty sync reply.
		await origPublish(client.key('crdt:events'), JSON.stringify({
			v: 2, i: requester.instanceId, k: 'sreq', d: 'doc', t: 'doc:sync', sv: Buffer.from([0]).toString('base64'), c: '1', a: 1
		}));
		await new Promise((r) => setTimeout(r, 25));
		const emptyReplies = publishedEnvelopes.filter((e) => e.k === 'srep' && e.i === responder.instanceId);
		expect(emptyReplies).toEqual([]);

		// Delivering a sync reply whose onSyncReply throws must report error and not crash.
		await origPublish(client.key('crdt:events'), JSON.stringify({
			v: 2, i: responder.instanceId, k: 'srep', d: 'doc', t: 'doc:sync', b: Buffer.from([9, 8]).toString('base64'), to: requester.instanceId, c: '1'
		}));
		await new Promise((r) => setTimeout(r, 25));
		expect(syncRepliesReceived).toBe(1);
		expect(records.some((r) => r.event === 'redis.crdt.handler.failed' && r.attributes.handler === 'onSyncRequest')).toBe(true);
		expect(records.some((r) => r.event === 'redis.crdt.handler.failed' && r.attributes.handler === 'onSyncReply')).toBe(true);
	});

	it('does not publish an empty sync reply or settle a counted resync round when async CRDT sync handlers reject', async () => {
		vi.useFakeTimers();
		const unhandled = [];
		const onUnhandled = (reason) => unhandled.push(reason);
		process.on('unhandledRejection', onUnhandled);
		const records = [];
		setOperationalEventSink((r) => records.push(r));
		try {
			const client = mockRedisClient('crdt-async-sync-reject:');
			const requester = createCrdtCluster(client, { persistLeaseMs: 300 });
			const responder = createCrdtCluster(client, { persistLeaseMs: 300 });
			cleanups.push(() => requester.destroy(), () => responder.destroy());

			const publishedEnvelopes = [];
			const origPublish = client.redis.publish.bind(client.redis);
			client.redis.publish = (ch, msg) => {
				try { publishedEnvelopes.push(JSON.parse(msg)); } catch {}
				return origPublish(ch, msg);
			};

			requester.onMessage({
				onSyncRequest: (d, t, _sv, from) => {
					requester.sendSyncReply(d, t, new Uint8Array([1]), from);
				},
				onSyncReply: async () => {
					await Promise.resolve();
					throw new Error('async reply merge failed');
				}
			});
			responder.onMessage({
				onSyncRequest: async () => {
					await Promise.resolve();
					throw new Error('async sync request failed');
				}
			});
			await requester.relayUpdate('doc', 'doc:async', new Uint8Array([1]));
			await responder.relayUpdate('doc', 'doc:async', new Uint8Array([2]));
			publishedEnvelopes.length = 0;

			// Trigger a real counted resync round by sending a sync request with `a: 1`
			// and verifying responder does not emit an empty reply when its async onSyncRequest rejects.
			await origPublish(client.key('crdt:events'), JSON.stringify({
				v: 2, i: requester.instanceId, k: 'sreq', d: 'doc', t: 'doc:async', sv: Buffer.from([0]).toString('base64'), c: '7', a: 1
			}));
			await vi.advanceTimersByTimeAsync(30);
			expect(publishedEnvelopes.filter((e) => e.k === 'srep' && e.i === responder.instanceId)).toEqual([]);

			// Force an active counted round on requester by triggering SUBSCRIBER_RESTORED
			// on requester's subscriber (which calls resyncAll), then deliver a reply that
			// rejects asynchronously and verify acquirePersist does not settle early.
			const reqSub = client._pubsubHandlers.find((h) => h.channels.has(client.key('crdt:events')));
			expect(reqSub).toBeDefined();
			reqSub.listeners.get(Symbol.for('uws.extensions.subscriber.restored'))?.();
			await vi.advanceTimersByTimeAsync(15);
			const sreq = publishedEnvelopes.find((e) => e.k === 'sreq' && e.i === requester.instanceId && e.c);
			expect(sreq).toBeDefined();
			let settledEarly = false;
			const acquire = requester.acquirePersist('doc:async').then(() => { settledEarly = true; }).catch(() => { settledEarly = true; });
			await origPublish(client.key('crdt:events'), JSON.stringify({
				v: 2, i: responder.instanceId, k: 'srep', d: 'doc', t: 'doc:async',
				b: Buffer.from([9, 8]).toString('base64'), to: requester.instanceId, c: sreq.c
			}));
			await vi.advanceTimersByTimeAsync(25);
			expect(settledEarly).toBe(false);
			await vi.advanceTimersByTimeAsync(100);
			await acquire;
			expect(unhandled).toEqual([]);
			expect(records.some((r) => r.event === 'redis.crdt.handler.failed' && r.attributes.handler === 'onSyncRequest')).toBe(true);
			expect(records.some((r) => r.event === 'redis.crdt.handler.failed' && r.attributes.handler === 'onSyncReply')).toBe(true);
		} finally {
			vi.useRealTimers();
			process.removeListener('unhandledRejection', onUnhandled);
		}
	});
});
